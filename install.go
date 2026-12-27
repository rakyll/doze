package main

import (
	"bytes"
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"slices"
	"strings"
	"time"

	"go.ate.dev/substrate/pkg/postgressetup"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/discovery/cached/memory"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/restmapper"
)

// The manifests come from Substrate; hack/sync-substrate-manifests.sh writes them.
//
//go:embed manifests
var manifests embed.FS

const (
	certNamespace     = "podcertificate-controller-system"
	workerNamespace   = "ate-workers"
	versionAnnotation = "doze.dev/substrate-version"
	// readyTimeout is generous because a first start downloads every image.
	readyTimeout = 10 * time.Minute
)

type workload struct{ namespace, kind, name string }

func (w workload) String() string { return w.name }

var (
	// namespaces are made before anything else, since not all manifests bring
	// their own.
	namespaces     = []string{certNamespace, systemNamespace, workerNamespace}
	certController = workload{certNamespace, "Deployment", "podcertificate-controller"}
	postgres       = workload{systemNamespace, "StatefulSet", "postgres"}
	workers        = workload{workerNamespace, "Deployment", "doze"}
	// workloads is in the order to check and repair: the certificate controller
	// signs what all others need.
	workloads = []workload{
		certController,
		postgres,
		{systemNamespace, "Deployment", "rustfs"},
		{systemNamespace, "Deployment", "ate-api-server"},
		{systemNamespace, "Deployment", "ate-idp-server"},
		{systemNamespace, "Deployment", "ate-controller"},
		{systemNamespace, "Deployment", "atenet-router"},
		{systemNamespace, "Deployment", "atenet-egress"},
		{systemNamespace, "Deployment", "k8s-credential-provider"},
		{systemNamespace, "DaemonSet", "atelet"},
		workers,
	}
)

func substrateVersion() string {
	b, _ := manifests.ReadFile("manifests/version.txt")
	return strings.TrimSpace(string(b))
}

// installer puts Agent Substrate on a cluster that has nothing else to do.
type installer struct {
	*kube
	dynamic dynamic.Interface
	mapper  *restmapper.DeferredDiscoveryRESTMapper
	log     io.Writer
	dryRun  []string
}

func newInstaller(k *kube, log io.Writer) (*installer, error) {
	d, err := dynamic.NewForConfig(k.config)
	if err != nil {
		return nil, err
	}
	return &installer{kube: k, dynamic: d, log: log,
		mapper: restmapper.NewDeferredDiscoveryRESTMapper(memory.NewMemCacheClient(k.client.Discovery()))}, nil
}

func (in *installer) step(format string, args ...any) {
	fmt.Fprintf(in.log, format+"\n", args...)
}

// install is safe to repeat, so it also upgrades and finishes what an earlier
// one didn't.
func (in *installer) install(ctx context.Context) error {
	in.step("Installing Agent Substrate %s. The first time, this downloads about 2 GB.", substrateVersion())
	for _, ns := range namespaces {
		if err := in.applyObject(ctx, object("v1", "Namespace", "", ns)); err != nil {
			return err
		}
	}
	if err := in.apply(ctx, "01-crds.yaml"); err != nil {
		return err
	}

	in.step("Starting the certificate controller")
	for _, name := range []string{"service-dns-ca-pool", "pod-identity-ca-pool", "postgres-ca-pool"} {
		if err := in.createCA(ctx, certNamespace, name, keyED25519); err != nil {
			return err
		}
	}
	if err := in.apply(ctx, "02-podcert-controller.yaml"); err != nil {
		return err
	}
	if err := in.wait(ctx, certController, readyTimeout); err != nil {
		return err
	}
	if err := in.waitTrust(ctx); err != nil {
		return err
	}
	if err := in.apply(ctx, "03-sandboxconfig.yaml"); err != nil {
		return err
	}

	in.step("Starting the database")
	if err := in.apply(ctx, "04-postgres.yaml"); err != nil {
		return err
	}
	if err := in.wait(ctx, postgres, readyTimeout); err != nil {
		return err
	}
	if err := in.setUpPostgres(ctx); err != nil {
		return err
	}

	in.step("Starting the control plane")
	if err := in.configure(ctx); err != nil {
		return err
	}
	// A Job can't be changed, only replaced. This one makes the snapshot bucket
	// unless it exists.
	if err := in.deleteJob(ctx, "rustfs-bucket-init"); err != nil {
		return err
	}
	for _, file := range []string{"05-ate-system.yaml", "06-credprovider.yaml", "07-atenet-egress.yaml", "08-workers.yaml"} {
		if err := in.apply(ctx, file); err != nil {
			return err
		}
	}
	for _, w := range workloads {
		if err := in.wait(ctx, w, readyTimeout); err != nil {
			return err
		}
	}
	if err := in.waitJob(ctx, "rustfs-bucket-init"); err != nil {
		return err
	}
	patch := fmt.Sprintf(`{"metadata":{"annotations":{%q:%q}}}`, versionAnnotation, substrateVersion())
	_, err := in.client.CoreV1().Namespaces().Patch(ctx, systemNamespace, types.MergePatchType, []byte(patch), metav1.PatchOptions{})
	return err
}

// installed returns the version that finished installing, or "".
func (k *kube) installed(ctx context.Context) (string, error) {
	ns, err := k.client.CoreV1().Namespaces().Get(ctx, systemNamespace, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return "", nil
	}
	return ns.GetAnnotations()[versionAnnotation], err
}

// repair brings an installed Substrate back after its machine was stopped.
// Whatever doesn't recover alone, for example because its certificates expired
// meanwhile, is restarted.
func (in *installer) repair(ctx context.Context) error {
	for _, w := range workloads {
		if in.wait(ctx, w, 45*time.Second) == nil {
			continue
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err := in.restart(ctx, w); err != nil {
			return err
		}
	}
	return nil
}

func (in *installer) restart(ctx context.Context, w workload) error {
	in.step("Restarting %s", w)
	patch := []byte(fmt.Sprintf(`{"spec":{"template":{"metadata":{"annotations":{"doze.dev/restarted-at":%q}}}}}`, time.Now().UTC().Format(time.RFC3339)))
	apps, opts := in.client.AppsV1(), metav1.PatchOptions{}
	var err error
	switch w.kind {
	case "Deployment":
		_, err = apps.Deployments(w.namespace).Patch(ctx, w.name, types.StrategicMergePatchType, patch, opts)
	case "StatefulSet":
		_, err = apps.StatefulSets(w.namespace).Patch(ctx, w.name, types.StrategicMergePatchType, patch, opts)
	case "DaemonSet":
		_, err = apps.DaemonSets(w.namespace).Patch(ctx, w.name, types.StrategicMergePatchType, patch, opts)
	}
	if err != nil {
		return fmt.Errorf("restarting %s: %w", w, err)
	}
	return in.wait(ctx, w, readyTimeout)
}

func object(apiVersion, kind, namespace, name string) *unstructured.Unstructured {
	u := &unstructured.Unstructured{}
	u.SetAPIVersion(apiVersion)
	u.SetKind(kind)
	u.SetNamespace(namespace)
	u.SetName(name)
	return u
}

// objects reads a manifest, adjusted for a cluster with one small machine.
func objects(file string) (out []*unstructured.Unstructured, err error) {
	b, err := fs.ReadFile(manifests, "manifests/"+file)
	if err != nil {
		return nil, err
	}
	docs := yaml.NewYAMLOrJSONDecoder(bytes.NewReader(b), 4096)
	for {
		var doc runtime.RawExtension
		if err := docs.Decode(&doc); err == io.EOF {
			return out, nil
		} else if err != nil {
			return nil, fmt.Errorf("%s: %w", file, err)
		}
		if raw := bytes.TrimSpace(doc.Raw); len(raw) == 0 || string(raw) == "null" {
			continue
		}
		u := &unstructured.Unstructured{}
		if err := u.UnmarshalJSON(doc.Raw); err != nil {
			return nil, fmt.Errorf("%s: %w", file, err)
		}
		if err := adjust(u); err != nil {
			return nil, fmt.Errorf("%s: %s: %w", file, u.GetName(), err)
		}
		out = append(out, u)
	}
}

func adjust(u *unstructured.Unstructured) error {
	if u.GetKind() != "Deployment" {
		return nil
	}
	switch u.GetName() {
	case "ate-api-server":
		if err := setFlag(u, "ate-api-server", "--authz-bootstrap-owners", "system:serviceaccount:"+systemNamespace+":"+clientAccount); err != nil {
			return err
		}
		return unstructured.SetNestedField(u.Object, int64(1), "spec", "replicas")
	case "ate-idp-server":
		return unstructured.SetNestedField(u.Object, int64(1), "spec", "replicas")
	case "atenet-router":
		if err := setFlag(u, "atenet-router", "--ingress-allowed-spiffe-ids", "spiffe://cluster.local/ns/"+systemNamespace+"/sa/atenet-client"); err != nil {
			return err
		}
		return probeEnvoy(u)
	case "atenet-egress":
		return probeEnvoy(u)
	}
	return nil
}

func container(u *unstructured.Unstructured, name string) (map[string]any, error) {
	list, _, err := unstructured.NestedFieldNoCopy(u.Object, "spec", "template", "spec", "containers")
	if err != nil {
		return nil, err
	}
	all, _ := list.([]any)
	for _, c := range all {
		if c, ok := c.(map[string]any); ok && c["name"] == name {
			return c, nil
		}
	}
	return nil, fmt.Errorf("has no container %s", name)
}

func setFlag(u *unstructured.Unstructured, in, flag, value string) error {
	c, err := container(u, in)
	if err != nil {
		return err
	}
	args, _ := c["args"].([]any)
	args = slices.DeleteFunc(args, func(a any) bool {
		s, _ := a.(string)
		return s == flag || strings.HasPrefix(s, flag+"=")
	})
	c["args"] = append(args, flag+"="+value)
	return nil
}

// probeEnvoy restarts an Envoy that stays drained after its neighbor restarts:
// https://github.com/agent-substrate/substrate/issues/3601.
func probeEnvoy(u *unstructured.Unstructured) error {
	c, err := container(u, "envoy")
	if err != nil {
		return err
	}
	if c["livenessProbe"] == nil {
		c["livenessProbe"] = map[string]any{
			"httpGet":             map[string]any{"path": "/ready", "port": "envoy-metrics"},
			"initialDelaySeconds": int64(30), "periodSeconds": int64(10), "failureThreshold": int64(6)}
	}
	return nil
}

func (in *installer) apply(ctx context.Context, file string) error {
	all, err := objects(file)
	if err != nil {
		return err
	}
	for _, u := range all {
		if err := in.applyObject(ctx, u); err != nil {
			return err
		}
	}
	return nil
}

func (in *installer) applyObject(ctx context.Context, u *unstructured.Unstructured) error {
	gvk := u.GroupVersionKind()
	// A new kind takes the API server a moment to serve.
	err := poll(ctx, time.Second, 30*time.Second, func() (bool, error) {
		m, err := in.mapper.RESTMapping(gvk.GroupKind(), gvk.Version)
		if meta.IsNoMatchError(err) {
			in.mapper.Reset()
			return false, err
		}
		if err != nil {
			return true, err
		}
		var r dynamic.ResourceInterface = in.dynamic.Resource(m.Resource)
		if m.Scope.Name() == meta.RESTScopeNameNamespace {
			r = in.dynamic.Resource(m.Resource).Namespace(u.GetNamespace())
		}
		_, err = r.Apply(ctx, u.GetName(), u, metav1.ApplyOptions{FieldManager: "doze", Force: true, DryRun: in.dryRun})
		return !apierrors.IsNotFound(err), err
	})
	if err != nil {
		return fmt.Errorf("applying %s %s: %w", gvk.Kind, u.GetName(), err)
	}
	return nil
}

// poll calls f until it is done, returning its last error.
func poll(ctx context.Context, every, limit time.Duration, f func() (done bool, err error)) error {
	deadline := time.Now().Add(limit)
	for {
		done, err := f()
		if done || ctx.Err() != nil {
			return errors.Join(err, ctx.Err())
		}
		if time.Now().After(deadline) {
			if err == nil {
				err = errors.New("no change")
			}
			return fmt.Errorf("gave up after %s: %w", limit, err)
		}
		sleep(ctx, every)
	}
}

// wait returns once a workload runs its latest version on ready pods. It says
// what is taking long.
func (in *installer) wait(ctx context.Context, w workload, limit time.Duration) error {
	start, said := time.Now(), ""
	err := poll(ctx, 2*time.Second, limit, func() (bool, error) {
		err := in.unready(ctx, w)
		if err == nil {
			return true, nil
		}
		if msg := err.Error(); msg != said && time.Since(start) > 20*time.Second {
			in.step("  waiting for %s: %s", w, msg)
			said = msg
		}
		return false, err
	})
	if err != nil {
		return fmt.Errorf("%s is not ready: %w", w, err)
	}
	return nil
}

// unready returns why a workload isn't ready, or nil when it is. It looks at the
// pods too, since a workload's own status can predate its machine's last stop.
func (k *kube) unready(ctx context.Context, w workload) error {
	var selector *metav1.LabelSelector
	var want, updated, available int32
	var current bool
	apps, opts := k.client.AppsV1(), metav1.GetOptions{}
	switch w.kind {
	case "Deployment":
		d, err := apps.Deployments(w.namespace).Get(ctx, w.name, opts)
		if err != nil {
			return err
		}
		selector, want, updated, available = d.Spec.Selector, *d.Spec.Replicas, d.Status.UpdatedReplicas, d.Status.AvailableReplicas
		current = d.Status.ObservedGeneration >= d.Generation && d.Status.Replicas == updated
	case "StatefulSet":
		s, err := apps.StatefulSets(w.namespace).Get(ctx, w.name, opts)
		if err != nil {
			return err
		}
		selector, want, updated, available = s.Spec.Selector, *s.Spec.Replicas, s.Status.UpdatedReplicas, s.Status.AvailableReplicas
		current = s.Status.ObservedGeneration >= s.Generation && s.Status.CurrentRevision == s.Status.UpdateRevision
	case "DaemonSet":
		d, err := apps.DaemonSets(w.namespace).Get(ctx, w.name, opts)
		if err != nil {
			return err
		}
		selector, want, updated, available = d.Spec.Selector, max(1, d.Status.DesiredNumberScheduled), d.Status.UpdatedNumberScheduled, d.Status.NumberAvailable
		current = d.Status.ObservedGeneration >= d.Generation
	}
	pods, err := k.client.CoreV1().Pods(w.namespace).List(ctx, metav1.ListOptions{LabelSelector: metav1.FormatLabelSelector(selector)})
	if err != nil {
		return err
	}
	ready := int32(0)
	var why []string
	for _, p := range pods.Items {
		if p.DeletionTimestamp != nil {
			continue
		}
		if podReady(p) {
			ready++
		} else if s := stuck(p); s != "" && !slices.Contains(why, s) {
			why = append(why, s)
		}
	}
	if current && updated >= want && available >= want && ready >= want {
		return nil
	}
	if len(why) > 0 {
		return errors.New(strings.Join(why, "; "))
	}
	return fmt.Errorf("%d of %d ready", min(ready, available, updated), want)
}

func podReady(p corev1.Pod) bool {
	return slices.ContainsFunc(p.Status.Conditions, func(c corev1.PodCondition) bool {
		return c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue
	})
}

// stuck returns the reason a pod gives for not running.
func stuck(p corev1.Pod) string {
	for _, c := range p.Status.Conditions {
		if c.Type == corev1.PodScheduled && c.Status == corev1.ConditionFalse {
			return "not scheduled: " + c.Message
		}
	}
	for _, s := range slices.Concat(p.Status.InitContainerStatuses, p.Status.ContainerStatuses) {
		if w := s.State.Waiting; w != nil && w.Reason != "" && w.Reason != "PodInitializing" {
			if w.Message != "" {
				return w.Reason + ": " + w.Message
			}
			return w.Reason
		}
	}
	return ""
}

func (in *installer) waitTrust(ctx context.Context) error {
	return poll(ctx, time.Second, 90*time.Second, func() (bool, error) {
		out, err := in.trustBundles(ctx, "")
		if err != nil {
			return false, err
		}
		for _, name := range []string{"podidentity", "servicedns", "postgres"} {
			if name += ".podcert.ate.dev:identity:primary-bundle"; !bytes.Contains(out, []byte(name)) {
				return false, fmt.Errorf("the cluster has no trust bundle %s", name)
			}
		}
		return true, nil
	})
}

func (in *installer) setUpPostgres(ctx context.Context) error {
	command := append([]string{"psql", "--no-psqlrc", "--set=ON_ERROR_STOP=1", "--username", "postgres", "--dbname", "atepg"},
		postgressetup.DefaultConfig().PSQLArgs()...)
	return poll(ctx, 2*time.Second, 30*time.Second, func() (bool, error) {
		var said bytes.Buffer
		err := in.execIn(ctx, pod{systemNamespace, "postgres-0"}, "postgres", command, strings.NewReader(postgressetup.Script()), io.Discard, &said)
		if err != nil {
			return false, fmt.Errorf("setting up the database: %w: %s", err, bytes.TrimSpace(said.Bytes()))
		}
		return true, nil
	})
}

// configure creates the keys and settings the control plane starts with. Keys
// that exist are kept: everything already signed depends on them.
func (in *installer) configure(ctx context.Context) error {
	for _, name := range []string{"actor-id-ca-pool", "egress-mitm-ca-pool"} {
		if err := in.createCA(ctx, systemNamespace, name, keyECDSAP256); err != nil {
			return err
		}
	}
	ca, err := in.client.CoreV1().Secrets(systemNamespace).Get(ctx, "actor-id-ca-pool", metav1.GetOptions{})
	if err != nil {
		return err
	}
	if err := in.createSecret(ctx, systemNamespace, "actor-id-ca-certs", corev1.SecretTypeOpaque, map[string][]byte{"ca.crt": ca.Data["tls.crt"]}); err != nil {
		return err
	}
	jwt, err := newJWTPool()
	if err != nil {
		return err
	}
	if err := in.createSecret(ctx, systemNamespace, "actor-id-jwt-pool", corev1.SecretTypeOpaque, map[string][]byte{"pool": jwt.PoolJSON, "jwks": jwt.JWKSJSON}); err != nil {
		return err
	}
	client := object("v1", "ServiceAccount", systemNamespace, "atenet-client")
	client.Object["automountServiceAccountToken"] = false
	if err := in.applyObject(ctx, client); err != nil {
		return err
	}

	auth, err := in.authentication(ctx)
	if err != nil {
		return err
	}
	dsn := func(user string) string {
		cert := "/run/postgres.podcert.ate.dev/" + user + ".pem"
		return "postgresql://" + user + "@postgres.ate-system.svc:5432/atepg?sslmode=verify-full&sslrootcert=/run/servicedns.podcert.ate.dev/trust-bundle.pem&sslcert=" + cert + "&sslkey=" + cert
	}
	for _, c := range []struct {
		kind, field, name string
		data              map[string]any
	}{
		{"ConfigMap", "data", "ate-api-config", map[string]any{"apiconfig.textproto": "logging: {\n  level: \"info\"\n}\n"}},
		{"ConfigMap", "data", "ate-api-authentication", map[string]any{"authentication.yaml": auth}},
		{"ConfigMap", "data", "k8s-credential-provider-namespace-policy", map[string]any{"namespace-policy.yaml": "policies: []\n"}},
		{"ConfigMap", "data", "ate-api-server-envvars", map[string]any{
			"ATE_API_ACTOR_JWT_ISSUER":                  "https://idp.ate-system.svc",
			"ATE_API_POSTGRES_OWNER_ROLE":               postgressetup.OwnerRole,
			"ATE_API_POSTGRES_READ_WRITE_ROLE":          postgressetup.ReadWriteRole,
			"ATE_API_SNAPSHOT_LOCATION":                 "gs://ate-snapshots/",
			"ATE_API_SNAPSHOT_TRANSFER_SERVICE_ACCOUNT": "",
		}},
		{"Secret", "stringData", "ate-api-server-secret-envvars", map[string]any{
			"ATE_API_POSTGRES_READ_WRITE_CONNECTION_STRING": dsn(postgressetup.ReadWriteUser),
			"ATE_API_POSTGRES_OWNER_CONNECTION_STRING":      dsn(postgressetup.OwnerUser),
			"ATE_API_POSTGRES_SCHEMA":                       postgressetup.Schema,
		}},
	} {
		u := object("v1", c.kind, systemNamespace, c.name)
		u.Object[c.field] = c.data
		if err := in.applyObject(ctx, u); err != nil {
			return err
		}
	}
	return nil
}

// authentication tells the control plane to accept the cluster's own tokens.
func (in *installer) authentication(ctx context.Context) (string, error) {
	out, err := in.client.CoreV1().RESTClient().Get().AbsPath("/.well-known/openid-configuration").DoRaw(ctx)
	if err != nil {
		return "", fmt.Errorf("finding the cluster's token issuer: %w", err)
	}
	var doc struct{ Issuer string }
	if err := json.Unmarshal(out, &doc); err != nil {
		return "", err
	}
	const account = "/var/run/secrets/kubernetes.io/serviceaccount/"
	b, err := json.Marshal(map[string]any{"jwtProviders": []any{map[string]any{ // JSON is YAML too
		"name": "kubernetes", "issuer": doc.Issuer, "audiences": []string{apiHost},
		"certificateAuthorityFile": account + "ca.crt", "discoveryTokenFile": account + "token"}}})
	return string(b), err
}

func (in *installer) createCA(ctx context.Context, namespace, name string, kind caKeyType) error {
	ca, err := newCAPool(kind)
	if err != nil {
		return err
	}
	return in.createSecret(ctx, namespace, name, corev1.SecretTypeTLS, map[string][]byte{"pool": ca.PoolJSON, "tls.crt": ca.CertPEM, "tls.key": ca.KeyPEM})
}

// createSecret leaves a secret that exists alone.
func (in *installer) createSecret(ctx context.Context, namespace, name string, kind corev1.SecretType, data map[string][]byte) error {
	_, err := in.client.CoreV1().Secrets(namespace).Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: name}, Type: kind, Data: data}, metav1.CreateOptions{})
	if err != nil && !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("creating secret %s: %w", name, err)
	}
	return nil
}

func (in *installer) deleteJob(ctx context.Context, name string) error {
	jobs, now := in.client.BatchV1().Jobs(systemNamespace), metav1.DeletePropagationForeground
	return poll(ctx, time.Second, time.Minute, func() (bool, error) {
		err := jobs.Delete(ctx, name, metav1.DeleteOptions{PropagationPolicy: &now})
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		return false, err
	})
}

func (in *installer) waitJob(ctx context.Context, name string) error {
	return poll(ctx, 2*time.Second, readyTimeout, func() (bool, error) {
		job, err := in.client.BatchV1().Jobs(systemNamespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return false, err
		}
		for _, c := range job.Status.Conditions {
			if c.Status == corev1.ConditionTrue && c.Type == batchv1.JobComplete {
				return true, nil
			}
			if c.Status == corev1.ConditionTrue && c.Type == batchv1.JobFailed {
				return true, fmt.Errorf("%s failed: %s", name, c.Message)
			}
		}
		return false, fmt.Errorf("%s has not finished", name)
	})
}
