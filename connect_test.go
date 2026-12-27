package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"math/big"
	"net"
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
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), DNSNames: []string{apiHost}, NotBefore: time.Now().Add(-time.Hour),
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
		// A kubectl that signs in but refuses to port-forward.
		dir := t.TempDir()
		list, _ := json.Marshal(map[string]any{"items": []any{map[string]any{
			"spec": map[string]string{"signerName": trustSigner, "trustBundle": bundle}}}})
		script := "#!/bin/sh\ncase $1 in\ncreate) echo secret ;;\nget) /bin/cat <<'EOF'\n" + string(list) + "\nEOF\n;;\n*) echo unexpected $1 >&2; exit 1 ;;\nesac\n"
		if err := os.WriteFile(filepath.Join(dir, "kubectl"), []byte(script), 0o755); err != nil {
			t.Fatal(err)
		}
		t.Setenv("PATH", dir)
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		conn, err := connect(ctx, "", lis.Addr().String())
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
