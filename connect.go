package main

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os/exec"
	"regexp"
	"strings"
	"time"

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

func kubectl(ctx context.Context, kubeContext string, args ...string) *exec.Cmd {
	if kubeContext != "" {
		args = append([]string{"--context", kubeContext}, args...)
	}
	return exec.CommandContext(ctx, "kubectl", args...)
}

func kubectlOutput(ctx context.Context, kubeContext string, args ...string) ([]byte, error) {
	out, err := kubectl(ctx, kubeContext, args...).Output()
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		return nil, fmt.Errorf("kubectl %s: %s", args[0], strings.TrimSpace(string(exit.Stderr)))
	}
	return out, err
}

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

// connect reaches the control API at api, or through a kubectl port-forward if
// api is empty. Either way kubectl provides a short-lived token for who we are
// and the cluster's own trust bundle for who the API is, so the token is never
// sent to anything but that cluster. The forward ends when ctx is canceled.
func connect(ctx context.Context, kubeContext, api string) (*grpc.ClientConn, error) {
	if _, err := exec.LookPath("kubectl"); err != nil {
		return nil, errors.New("doze needs kubectl on your PATH")
	}
	var (
		token []byte
		roots *x509.CertPool
		addr  string
	)
	g, setup := errgroup.WithContext(ctx)
	g.Go(func() (err error) {
		token, err = kubectlOutput(setup, kubeContext, "create", "token", clientAccount, "-n", systemNamespace, "--audience="+apiHost, "--duration=1h")
		return
	})
	g.Go(func() error {
		out, err := kubectlOutput(setup, kubeContext, "get", "clustertrustbundles.certificates.k8s.io", "-l", "podcert.ate.dev/canarying=live", "-o", "json")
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
			addr, err = forward(ctx, setup, kubeContext)
		}
		return
	})
	if err := g.Wait(); err != nil {
		return nil, fmt.Errorf("connecting to Agent Substrate: %w", err)
	}
	return grpc.NewClient(addr,
		grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots, ServerName: apiHost})),
		grpc.WithAuthority(apiHost),
		grpc.WithPerRPCCredentials(bearer(strings.TrimSpace(string(token)))),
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

var forwarding = regexp.MustCompile(`Forwarding from (127\.0\.0\.1:\d+)`)

// forward opens a port-forward that lives as long as life, waiting for it to be
// ready for as long as setup.
func forward(life, setup context.Context, kubeContext string) (string, error) {
	cmd := kubectl(life, kubeContext, "port-forward", "-n", systemNamespace, "--address", "127.0.0.1", "svc/api", ":443")
	var stderr strings.Builder
	cmd.Stderr = &stderr
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return "", err
	}
	if err := cmd.Start(); err != nil {
		return "", err
	}
	addr, failed := make(chan string, 1), make(chan error, 1)
	go func() {
		lines := bufio.NewScanner(stdout)
		for lines.Scan() { // keep reading, so kubectl never blocks on a full pipe
			if m := forwarding.FindStringSubmatch(lines.Text()); m != nil {
				select {
				case addr <- m[1]:
				default:
				}
			}
		}
		cmd.Wait()
		failed <- fmt.Errorf("kubectl port-forward: %s", strings.TrimSpace(stderr.String()))
	}()
	select {
	case a := <-addr:
		return a, nil
	case err := <-failed:
		return "", err
	case <-setup.Done():
		return "", setup.Err()
	case <-time.After(15 * time.Second):
		return "", errors.New("kubectl port-forward took too long")
	}
}
