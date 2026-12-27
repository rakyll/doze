package substrate

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strings"

	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

// Where Agent Substrate installs its control API, and who we call it as.
const (
	systemNamespace = "ate-system"
	apiHost         = "api.ate-system.svc"
	clientAccount   = "ate-client"
	trustSigner     = "servicedns.podcert.ate.dev/identity"
)

// retryPolicy makes gRPC retry calls the server never handled or asked to repeat.
const retryPolicy = `{"methodConfig":[{"name":[{}],"retryPolicy":{"maxAttempts":5,"initialBackoff":"0.2s",
"maxBackoff":"3s","backoffMultiplier":2,"retryableStatusCodes":["UNAVAILABLE","ABORTED"]}}]}`

// endpoint turns the value of SUBSTRATE_ENDPOINT into a host:port. The port defaults
// to 443, and an https:// in front is allowed.
func endpoint(s string) (string, error) {
	raw := s
	if !strings.Contains(raw, "://") {
		raw = "https://" + raw
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || strings.Trim(u.Path, "/") != "" || u.RawQuery != "" || u.Fragment != "" {
		return "", fmt.Errorf("SUBSTRATE_ENDPOINT %q must be a host and port, such as substrate.example.com:443", s)
	}
	port := u.Port()
	if port == "" {
		port = "443"
	}
	return net.JoinHostPort(u.Hostname(), port), nil
}

// Connect reaches the control API at api, or through a port-forward if api is
// empty. Either way Kubernetes provides a short-lived token for who we are and
// the cluster's own trust bundle for who the API is, so the token is never sent
// to anything but that cluster. The forward ends when ctx is canceled.
func Connect(ctx context.Context, k *Kube, api string) (*grpc.ClientConn, error) {
	var (
		token string
		roots *x509.CertPool
		addr  string
	)
	g, setup := errgroup.WithContext(ctx)
	g.Go(func() (err error) {
		token, err = k.token(setup, systemNamespace, clientAccount, apiHost)
		return
	})
	g.Go(func() error {
		out, err := k.trustBundles(setup, "podcert.ate.dev/canarying=live")
		if err != nil {
			return err
		}
		roots, err = trustPool(out)
		return err
	})
	g.Go(func() (err error) {
		if api != "" {
			addr, err = endpoint(api)
		} else {
			addr, err = k.forward(ctx, setup, systemNamespace, "api", 443)
		}
		return
	})
	if err := g.Wait(); err != nil {
		return nil, fmt.Errorf("connecting to Agent Substrate: %w", err)
	}
	return grpc.NewClient(addr,
		grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots, ServerName: apiHost})),
		grpc.WithAuthority(apiHost),
		grpc.WithPerRPCCredentials(bearer(token)),
		grpc.WithDefaultServiceConfig(retryPolicy))
}

type bearer string

func (b bearer) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return map[string]string{"authorization": "Bearer " + string(b)}, nil
}

func (bearer) RequireTransportSecurity() bool { return true }

func trustPool(bundles []byte) (*x509.CertPool, error) {
	var list struct {
		Items []struct {
			Spec struct{ SignerName, TrustBundle string }
		}
	}
	if err := json.Unmarshal(bundles, &list); err != nil {
		return nil, err
	}
	pool, found := x509.NewCertPool(), false
	for _, b := range list.Items {
		if b.Spec.SignerName == trustSigner {
			found = pool.AppendCertsFromPEM([]byte(b.Spec.TrustBundle)) || found
		}
	}
	if !found {
		return nil, errors.New("the cluster has no trust bundle for the control API; is Agent Substrate installed?")
	}
	return pool, nil
}
