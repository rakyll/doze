package substrate

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"time"

	"github.com/go-logr/logr"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/httpstream"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/tools/portforward"
	"k8s.io/client-go/tools/remotecommand"
	"k8s.io/client-go/transport/spdy"
	"k8s.io/klog/v2"

	_ "k8s.io/client-go/plugin/pkg/client/auth"

	// kubeconfigs that sign in with OIDC
	apierrors "k8s.io/apimachinery/pkg/api/errors"

	authv1 "k8s.io/api/authentication/v1"

	corev1 "k8s.io/api/core/v1"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	streaming "k8s.io/streaming/pkg/httpstream"
)

func PodReady(p corev1.Pod) bool {
	return slices.ContainsFunc(p.Status.Conditions, func(c corev1.PodCondition) bool {
		return c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue
	})
}

// Kube is the Kubernetes cluster that Agent Substrate runs on.
type Kube struct {
	Config *rest.Config
	Client kubernetes.Interface
	Name   string // the kubeconfig context
}

// NewKube reads the kubeconfig the way kubectl does. Inside a pod without one,
// it uses the pod's own service account.
func NewKube(kubeContext string) (*Kube, error) {
	klog.SetLogger(logr.Discard()) // the library logs what it also returns as errors
	loader := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(
		clientcmd.NewDefaultClientConfigLoadingRules(), &clientcmd.ConfigOverrides{CurrentContext: kubeContext})
	config, err := loader.ClientConfig()
	if clientcmd.IsEmptyConfig(err) {
		return nil, errors.New("no cluster to connect to: there is no kubeconfig, or it has no current context (set one with --context)")
	}
	if err != nil {
		return nil, fmt.Errorf("reading the kubeconfig: %w", err)
	}
	config.QPS, config.Burst = 50, 100 // logs asks about every worker at once
	client, err := kubernetes.NewForConfig(config)
	if err != nil {
		return nil, err
	}
	name := kubeContext
	if raw, err := loader.RawConfig(); err == nil && name == "" {
		name = raw.CurrentContext
	}
	if name == "" {
		name = "this cluster"
	}
	return &Kube{config, client, name}, nil
}

// token returns a short-lived token for a service account.
func (k *Kube) token(ctx context.Context, namespace, account, audience string) (string, error) {
	seconds := int64(3600)
	t, err := k.Client.CoreV1().ServiceAccounts(namespace).CreateToken(ctx, account, &authv1.TokenRequest{
		Spec: authv1.TokenRequestSpec{Audiences: []string{audience}, ExpirationSeconds: &seconds}}, metav1.CreateOptions{})
	if err != nil {
		return "", fmt.Errorf("getting a token: %w", err)
	}
	return t.Status.Token, nil
}

// TrustBundles returns a list of ClusterTrustBundles as JSON, from the newest
// version of that API the cluster has.
func (k *Kube) TrustBundles(ctx context.Context, selector string) (out []byte, err error) {
	for _, version := range []string{"v1", "v1beta1", "v1alpha1"} {
		out, err = k.Client.CoreV1().RESTClient().Get().
			AbsPath("/apis/certificates.k8s.io", version, "clustertrustbundles").Param("labelSelector", selector).DoRaw(ctx)
		if !apierrors.IsNotFound(err) {
			break
		}
	}
	if err != nil {
		return nil, fmt.Errorf("getting trust bundles: %w", err)
	}
	return out, nil
}

// container picks the container kubectl would when none is named.
func (k *Kube) container(ctx context.Context, p Pod) (string, error) {
	got, err := k.Client.CoreV1().Pods(p.Namespace).Get(ctx, p.Name, metav1.GetOptions{})
	if err != nil {
		return "", err
	}
	if name := got.Annotations["kubectl.kubernetes.io/default-container"]; name != "" {
		return name, nil
	}
	if len(got.Spec.Containers) == 0 {
		return "", errors.New("the pod has no containers")
	}
	return got.Spec.Containers[0].Name, nil
}

func (k *Kube) logs(ctx context.Context, p Pod, since time.Time, follow bool) (io.ReadCloser, error) {
	container, err := k.container(ctx, p)
	if err == nil {
		var in io.ReadCloser
		in, err = k.Client.CoreV1().Pods(p.Namespace).GetLogs(p.Name, &corev1.PodLogOptions{
			Container: container, Follow: follow, Timestamps: true, SinceTime: &metav1.Time{Time: since}}).Stream(ctx)
		if err == nil {
			return in, nil
		}
	}
	return nil, fmt.Errorf("reading the log of worker %s: %w", p.Name, err)
}

// exec runs command in a pod until it ends or ctx is canceled. A command that
// fails returns an exec.CodeExitError.
func (k *Kube) exec(ctx context.Context, p Pod, command []string, stdin io.Reader, stdout, stderr io.Writer) error {
	container, err := k.container(ctx, p)
	if err != nil {
		return err
	}
	return k.ExecIn(ctx, p, container, command, stdin, stdout, stderr)
}

func (k *Kube) ExecIn(ctx context.Context, p Pod, container string, command []string, stdin io.Reader, stdout, stderr io.Writer) error {
	url := k.Client.CoreV1().RESTClient().Post().Resource("pods").Namespace(p.Namespace).Name(p.Name).SubResource("exec").
		VersionedParams(execOptions(container, command, stdin != nil), scheme.ParameterCodec).URL()
	ws, err := remotecommand.NewWebSocketExecutor(k.Config, http.MethodGet, url.String())
	if err != nil {
		return err
	}
	old, err := remotecommand.NewSPDYExecutor(k.Config, http.MethodPost, url)
	if err != nil {
		return err
	}
	run, err := remotecommand.NewFallbackExecutor(ws, old, noWebSocket)
	if err != nil {
		return err
	}
	return run.StreamWithContext(ctx, remotecommand.StreamOptions{Stdin: stdin, Stdout: stdout, Stderr: stderr})
}

// execOptions never asks for a terminal: handing runsc exec one kills the
// sandbox, and with it the actor (seen with gVisor release-20261207.3).
func execOptions(container string, command []string, stdin bool) *corev1.PodExecOptions {
	return &corev1.PodExecOptions{Container: container, Command: command, Stdin: stdin, Stdout: true, Stderr: true, TTY: false}
}

// noWebSocket reports that a cluster or a proxy in front of it is too old for
// WebSockets, so SPDY has to do.
func noWebSocket(err error) bool {
	// The Kubernetes libraries have two copies of this error and return either.
	return httpstream.IsUpgradeFailure(err) || streaming.IsUpgradeFailure(err) || httpstream.IsHTTPSProxyError(err)
}

// forward opens a local port to a service that lives as long as life, waiting
// for it to be ready for as long as setup.
func (k *Kube) forward(life, setup context.Context, namespace, service string, port int32) (string, error) {
	p, target, err := k.backend(setup, namespace, service, port)
	if err != nil {
		return "", err
	}
	url := k.Client.CoreV1().RESTClient().Post().Resource("pods").Namespace(namespace).Name(p).SubResource("portforward").URL()
	transport, upgrader, err := spdy.RoundTripperFor(k.Config)
	if err != nil {
		return "", err
	}
	ws, err := portforward.NewSPDYOverWebsocketDialer(url, k.Config)
	if err != nil {
		return "", err
	}
	dialer := portforward.NewFallbackDialer(ws, spdy.NewDialer(upgrader, &http.Client{Transport: transport}, http.MethodPost, url), noWebSocket)
	ready := make(chan struct{})
	fw, err := portforward.NewOnAddresses(dialer, []string{"127.0.0.1"}, []string{fmt.Sprintf("0:%d", target)}, life.Done(), ready, io.Discard, io.Discard)
	if err != nil {
		return "", err
	}
	failed := make(chan error, 1)
	go func() { failed <- fw.ForwardPorts() }()
	select {
	case <-ready:
		ports, err := fw.GetPorts()
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("127.0.0.1:%d", ports[0].Local), nil
	case err := <-failed:
		return "", fmt.Errorf("port-forward to %s: %w", p, err)
	case <-setup.Done():
		return "", setup.Err()
	case <-time.After(15 * time.Second):
		return "", fmt.Errorf("port-forward to %s took too long", p)
	}
}

// backend finds a ready pod behind a service, and the port it listens on.
func (k *Kube) backend(ctx context.Context, namespace, service string, port int32) (name string, target int32, err error) {
	svc, err := k.Client.CoreV1().Services(namespace).Get(ctx, service, metav1.GetOptions{})
	if err != nil {
		return "", 0, err
	}
	i := slices.IndexFunc(svc.Spec.Ports, func(p corev1.ServicePort) bool { return p.Port == port })
	if i < 0 || len(svc.Spec.Selector) == 0 {
		return "", 0, fmt.Errorf("service %s has no pods on port %d", service, port)
	}
	pods, err := k.Client.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{LabelSelector: labels.SelectorFromSet(svc.Spec.Selector).String()})
	if err != nil {
		return "", 0, err
	}
	for _, p := range pods.Items {
		if !PodReady(p) || p.DeletionTimestamp != nil {
			continue
		}
		if target, ok := containerPort(p, svc.Spec.Ports[i]); ok {
			return p.Name, target, nil
		}
	}
	return "", 0, fmt.Errorf("service %s has no ready pods", service)
}

func containerPort(p corev1.Pod, s corev1.ServicePort) (int32, bool) {
	if s.TargetPort.Type == intstr.Int {
		if s.TargetPort.IntVal == 0 {
			return s.Port, true
		}
		return s.TargetPort.IntVal, true
	}
	for _, c := range p.Spec.Containers {
		for _, cp := range c.Ports {
			if cp.Name == s.TargetPort.StrVal {
				return cp.ContainerPort, true
			}
		}
	}
	return 0, false
}
