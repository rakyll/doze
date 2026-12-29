package provider

import (
	"fmt"
	"net/netip"
	"os"
	"regexp"
	"slices"
	"strings"

	"sigs.k8s.io/yaml"
)

// Network is what an actor can connect to: nothing, unless a host is allowed.
type Network struct {
	// Hosts can be reached with TLS on port 443. Names may start with "*.".
	Hosts []string
	// Any lifts all the limits that the provider lets doze lift. Hosts is empty.
	Any bool
}

const maxHosts = 256 // the most that Agent Substrate has in a rule

var hostname = regexp.MustCompile(`^(\*\.)?([a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?\.)+[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$`)

// ReadNetwork reads a network policy from a YAML file.
func ReadNetwork(file string) (Network, error) {
	b, err := os.ReadFile(file)
	if err != nil {
		return Network{}, err
	}
	n, err := parseNetwork(b)
	if err != nil {
		return Network{}, fmt.Errorf("%s: %w", file, err)
	}
	return n, nil
}

// parseNetwork refuses what it doesn't know, rather than leaving out a limit
// that somebody counts on.
func parseNetwork(b []byte) (n Network, err error) {
	var file struct {
		Egress struct {
			Allow []string `json:"allow"`
		} `json:"egress"`
	}
	if err := yaml.UnmarshalStrict(b, &file); err != nil {
		return n, err
	}
	for _, h := range file.Egress.Allow {
		h = strings.ToLower(h)
		_, notIP := netip.ParseAddr(h)
		switch {
		case h == "*":
			n.Any = true
		case len(h) > 253 || !hostname.MatchString(h) || notIP == nil:
			return Network{}, fmt.Errorf("egress.allow: %q must be a host name, such as github.com or *.github.com, without a scheme, port or path; IP addresses aren't supported", h)
		}
		n.Hosts = append(n.Hosts, h)
	}
	slices.Sort(n.Hosts)
	n.Hosts = slices.Compact(n.Hosts)
	switch {
	case n.Any && len(n.Hosts) > 1:
		return Network{}, fmt.Errorf(`egress.allow: "*" allows every host, so it must be the only one`)
	case n.Any:
		n.Hosts = nil
	case len(n.Hosts) > maxHosts:
		return Network{}, fmt.Errorf("egress.allow has %d hosts, and can have at most %d", len(n.Hosts), maxHosts)
	}
	return n, nil
}
