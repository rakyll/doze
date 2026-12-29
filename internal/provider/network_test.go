package provider

import (
	"fmt"
	"strings"
	"testing"
)

func TestParseNetwork(t *testing.T) {
	var many strings.Builder
	for i := range maxHosts + 1 {
		fmt.Fprintf(&many, "h%d.example.com,", i)
	}
	for in, want := range map[string]string{
		"":                       "{[] false}",
		"egress:":                "{[] false}",
		"egress: {allow: []}":    "{[] false}",
		"egress: {allow: ['*']}": "{[] true}",
		"egress: {allow: [GitHub.com, '*.npmjs.org', github.com]}": "{[*.npmjs.org github.com] false}",
		"egress: {allow: ['*', github.com]}":                       "must be the only one",
		"egress: {allow: [https://github.com]}":                    "must be a host name",
		"egress: {allow: ['github.com:443']}":                      "must be a host name",
		"egress: {allow: [github.com/x]}":                          "must be a host name",
		"egress: {allow: ['a.*.com']}":                             "must be a host name",
		"egress: {allow: ['']}":                                    "must be a host name",
		"egress: {allow: [1.2.3.4]}":                               "IP addresses aren't supported",
		"egress: {allow: [10.0.0.0/8]}":                            "IP addresses aren't supported",
		"egress: {allow: [" + many.String() + "]}":                 "at most 256",
		"egress: {deny: [github.com]}":                             "unknown field",
		"ingress: {}":                                              "unknown field",
		"egress: {allow: github.com}":                              "cannot unmarshal",
	} {
		n, err := parseNetwork([]byte(in))
		got := fmt.Sprint(n)
		if err != nil {
			got = err.Error()
		}
		if got != want && (err == nil || !strings.Contains(got, want)) {
			t.Errorf("%.60s: %s", in, got)
		}
	}
}
