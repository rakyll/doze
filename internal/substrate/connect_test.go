package substrate

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
)

func TestEndpoint(t *testing.T) {
	for in, want := range map[string]string{
		"substrate.example.com":          "substrate.example.com:443",
		"10.0.0.1:8443":                  "10.0.0.1:8443",
		"[::1]:8443":                     "[::1]:8443",
		"https://substrate.example.com/": "substrate.example.com:443",
		"http://substrate.example.com":   "",
		"substrate.example.com/v1":       "",
		"host:port":                      "",
		":443":                           "",
	} {
		got, err := endpoint(in)
		if got != want || (err != nil) != (want == "") {
			t.Errorf("endpoint(%q) = %q, %v; want %q", in, got, err, want)
		}
	}
}

type fakeControl struct {
	ateapipb.UnimplementedControlServer
	auth []string
}

func (f *fakeControl) ListActors(ctx context.Context, _ *ateapipb.ListActorsRequest) (*ateapipb.ListActorsResponse, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	f.auth = md.Get("authorization")
	return &ateapipb.ListActorsResponse{}, nil
}

// certificate returns a self-signed certificate for the control API.
func certificate(t *testing.T) (tls.Certificate, string) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), DNSNames: []string{ApiHost}, NotBefore: time.Now().Add(-time.Hour),
		NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key},
		string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
}

func TestConnectDirectly(t *testing.T) {
	cert, trusted := certificate(t)
	_, other := certificate(t)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	control := &fakeControl{}
	srv := grpc.NewServer(grpc.Creds(credentials.NewServerTLSFromCert(&cert)))
	ateapipb.RegisterControlServer(srv, control)
	go srv.Serve(lis)
	defer srv.Stop()

	call := func(bundle string) error {
		// A cluster that signs doze in, but has nothing to port-forward to.
		list, _ := json.Marshal(map[string]any{"items": []any{map[string]any{
			"spec": map[string]string{"signerName": trustSigner, "trustBundle": bundle}}}})
		cluster := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch r.Method + " " + r.URL.Path {
			case "POST /api/v1/namespaces/ate-system/serviceaccounts/ate-client/token":
				io.WriteString(w, `{"kind":"TokenRequest","apiVersion":"authentication.k8s.io/v1","status":{"token":"secret"}}`)
			case "GET /apis/certificates.k8s.io/v1beta1/clustertrustbundles":
				w.Write(list)
			case "GET /apis/certificates.k8s.io/v1/clustertrustbundles": // an older cluster
				w.WriteHeader(http.StatusNotFound)
			default:
				t.Errorf("unexpected %s %s", r.Method, r.URL)
				w.WriteHeader(http.StatusForbidden)
			}
		}))
		defer cluster.Close()
		kubeconfig := filepath.Join(t.TempDir(), "config")
		if err := os.WriteFile(kubeconfig, []byte(`{"kind":"Config","apiVersion":"v1","current-context":"c",
"contexts":[{"name":"c","context":{"cluster":"k","user":"u"}}],"users":[{"name":"u","user":{}}],
"clusters":[{"name":"k","cluster":{"server":"`+cluster.URL+`"}}]}`), 0o600); err != nil {
			t.Fatal(err)
		}
		t.Setenv("KUBECONFIG", kubeconfig)
		t.Setenv("PATH", "") // no kubectl
		k, err := NewKube("")
		if err != nil || k.Name != "c" {
			t.Fatal(k, err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		conn, err := Connect(ctx, k, lis.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		_, err = ateapipb.NewControlClient(conn).ListActors(ctx, &ateapipb.ListActorsRequest{})
		return err
	}
	if err := call(other); err == nil || control.auth != nil {
		t.Errorf("a server the cluster doesn't vouch for: err = %v, token sent = %v", err, control.auth)
	}
	if err := call(trusted); err != nil {
		t.Fatal(err)
	}
	if len(control.auth) != 1 || control.auth[0] != "Bearer secret" {
		t.Errorf("authorization = %q", control.auth)
	}
}
