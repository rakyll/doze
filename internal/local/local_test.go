package local

import (
	"reflect"
	"strings"
	"testing"

	"github.com/rakyll/doze/internal/substrate"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kubefake "k8s.io/client-go/kubernetes/fake"
)

func TestLocalNamesStayOurs(t *testing.T) {
	for in, want := range map[string]string{"": "doze", "test": "doze-test", "wurp-local": "doze-wurp-local", "Bad": "", strings.Repeat("a", 41): ""} {
		if got, err := localName(in); got != want || (err != nil) != (want == "") {
			t.Errorf("%q: %q, %v", in, got, err)
		}
	}
}

func TestHost(t *testing.T) {
	for out, want := range map[string]string{
		"6.12.5-linuxkit|8321712128|[name=seccomp,profile=unconfined name=cgroupns]\n": "",
		"6.8.0|8321712128|[name=rootless]":                                             "rootless",
		"6.8.0|8321712128|rootless=true":                                               "rootless",
		"6.6.87-wsl2|8321712128|[]":                                                    "6.8 or later",
		"6.8.0|2147483648|rootless=false":                                              "2Gi of memory",
		"odd|0|[]":                                                                     "",
	} {
		h, err := parseHost("docker", out)
		if err != nil {
			t.Fatal(err)
		}
		if err := h.check(); (err == nil) != (want == "") || err != nil && !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v", out, err)
		}
	}
	if _, err := parseHost("docker", "|0|[]"); err == nil {
		t.Error("took a stopped daemon for a running one")
	}
}

func TestAwake(t *testing.T) {
	in := func(space, name string, s ateapipb.ActorState) *ateapipb.Actor {
		return &ateapipb.Actor{Metadata: &ateapipb.ResourceMetadata{Atespace: space, Name: name}, Status: &ateapipb.ActorStatus{State: s}}
	}
	const running = ateapipb.ActorState_ACTOR_STATE_RUNNING
	got := awake([]*ateapipb.Actor{in("x", "a", running), in("y", "b", running), in("x", "c", ateapipb.ActorState_ACTOR_STATE_SUSPENDED),
		in("x", "d", ateapipb.ActorState_ACTOR_STATE_CRASHED), in("x", "9ab174c5-a86d-4e14-9c30-505f361237a5", running)})
	if want := map[string][]string{"x": {"a"}, "y": {"b"}}; !reflect.DeepEqual(got, want) {
		t.Fatal(got)
	}
}

func TestManifests(t *testing.T) {
	entries, err := manifests.ReadDir("manifests")
	if err != nil {
		t.Fatal(err)
	}
	found := map[workload]bool{}
	made := map[string]bool{"": true, "default": true, "kube-system": true}
	for _, ns := range namespaces {
		made[ns] = true
	}
	for _, e := range entries {
		if !strings.HasSuffix(e.Name(), ".yaml") {
			continue
		}
		all, err := objects(e.Name())
		if err != nil {
			t.Fatal(err)
		}
		for _, u := range all {
			if u.GetKind() == "Namespace" {
				made[u.GetName()] = true
			}
			if !made[u.GetNamespace()] {
				t.Errorf("%s: nothing makes namespace %s before %s %s", e.Name(), u.GetNamespace(), u.GetKind(), u.GetName())
			}
			found[workload{u.GetNamespace(), u.GetKind(), u.GetName()}] = true
			if u.GetName() == "ate-api-server" && u.GetKind() == "Deployment" {
				c, _ := container(u, "ate-api-server")
				n := 0
				for _, a := range c["args"].([]any) {
					if strings.HasPrefix(a.(string), "--authz-bootstrap-owners=") {
						n++
					}
				}
				if n != 1 {
					t.Errorf("%d bootstrap owners flags", n)
				}
			}
		}
	}
	for _, w := range workloads {
		if w == workers {
			w.kind = "WorkerPool" // which makes the Deployment
		}
		if !found[w] {
			t.Errorf("no manifest has %+v", w)
		}
	}
}

func TestUnready(t *testing.T) {
	one := int32(1)
	labels := map[string]string{"app": "x"}
	d := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: "n", Name: "x"},
		Spec:   appsv1.DeploymentSpec{Replicas: &one, Selector: &metav1.LabelSelector{MatchLabels: labels}},
		Status: appsv1.DeploymentStatus{Replicas: 1, UpdatedReplicas: 1, AvailableReplicas: 1}}
	p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "n", Name: "x-1", Labels: labels},
		Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff"}}}}}}
	w := workload{"n", "Deployment", "x"}
	// The deployment still says available, as after its machine was stopped.
	k := &substrate.Kube{Client: kubefake.NewClientset(d, p)}
	if err := unready(t.Context(), k, w); err == nil || err.Error() != "ImagePullBackOff" {
		t.Error(err)
	}
	p.Status = corev1.PodStatus{Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}}
	k = &substrate.Kube{Client: kubefake.NewClientset(d, p)}
	if err := unready(t.Context(), k, w); err != nil {
		t.Error(err)
	}
}

func TestKeys(t *testing.T) {
	jwt, err := newJWTPool()
	if err != nil || !strings.Contains(string(jwt.JWKSJSON), `"kty":"EC"`) {
		t.Error(err, string(jwt.JWKSJSON))
	}
	for _, kind := range []caKeyType{keyED25519, keyECDSAP256} {
		if ca, err := newCAPool(kind); err != nil || !strings.Contains(string(ca.KeyPEM), "PRIVATE KEY") {
			t.Error(err)
		}
	}
}
