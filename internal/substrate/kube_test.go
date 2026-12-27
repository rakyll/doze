package substrate

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

// Clusters and proxies that refuse WebSockets must still get a SPDY attempt.
func TestStreamsFallBackToSPDY(t *testing.T) {
	var mu sync.Mutex
	spdy := map[string]bool{}
	cluster := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		pod := `{"kind":"Pod","apiVersion":"v1","metadata":{"name":"p","labels":{"app":"api"}},"spec":{"containers":[{"name":"c"}]},"status":{"conditions":[{"type":"Ready","status":"True"}]}}`
		switch path := strings.TrimPrefix(r.URL.Path, "/api/v1/namespaces/ns/"); path {
		case "pods/p":
			io.WriteString(w, pod)
		case "pods":
			io.WriteString(w, `{"kind":"PodList","apiVersion":"v1","items":[`+pod+`]}`)
		case "services/api":
			io.WriteString(w, `{"kind":"Service","apiVersion":"v1","spec":{"selector":{"app":"api"},"ports":[{"port":443}]}}`)
		default:
			if strings.EqualFold(r.Header.Get("Upgrade"), "SPDY/3.1") {
				mu.Lock()
				spdy[path] = true
				mu.Unlock()
			}
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer cluster.Close()
	config := &rest.Config{Host: cluster.URL}
	k := &Kube{Config: config, Client: kubernetes.NewForConfigOrDie(config)}
	if err := k.exec(t.Context(), Pod{"ns", "p"}, []string{"true"}, nil, io.Discard, io.Discard); err == nil {
		t.Error("exec succeeded")
	}
	if _, err := k.forward(t.Context(), t.Context(), "ns", "api", 443); err == nil {
		t.Error("forward succeeded")
	}
	if !spdy["pods/p/exec"] || !spdy["pods/p/portforward"] {
		t.Errorf("SPDY attempts: %v", spdy)
	}
}

func TestContainerPort(t *testing.T) {
	p := corev1.Pod{Spec: corev1.PodSpec{Containers: []corev1.Container{{Ports: []corev1.ContainerPort{{Name: "grpc", ContainerPort: 8443}}}}}}
	for _, tc := range []struct {
		target intstr.IntOrString
		want   int32
	}{{intstr.FromInt32(0), 443}, {intstr.FromInt32(9000), 9000}, {intstr.FromString("grpc"), 8443}, {intstr.FromString("other"), 0}} {
		if got, _ := containerPort(p, corev1.ServicePort{Port: 443, TargetPort: tc.target}); got != tc.want {
			t.Errorf("%v: %d", tc.target, got)
		}
	}
}

func TestExecNeverAsksForATerminal(t *testing.T) {
	if execOptions("c", []string{"sh"}, true).TTY {
		t.Fatal("a terminal would crash the actor")
	}
	for _, a := range inActor("u", "main", []string{"T=1"}, []string{"sh"}) {
		if a == "-t" || strings.HasPrefix(a, "-tty") || strings.HasPrefix(a, "--tty") {
			t.Fatalf("%q would crash the actor", a)
		}
	}
}
