package main

import (
	"os"
	"strings"
	"testing"

	"github.com/rakyll/doze/internal/provider"
)

func TestProviderChoice(t *testing.T) {
	for _, v := range []string{"E2B_API_KEY", "TENSORLAKE_API_KEY", "VERCEL_TOKEN"} {
		t.Setenv(v, "")
	}
	for name, want := range map[string]string{"e2b": "E2B_API_KEY", "tensorlake": "TENSORLAKE_API_KEY", "vercel": "VERCEL_PROJECT_ID",
		"other": "must be substrate, e2b, modal, tensorlake or vercel"} {
		t.Setenv("DOZE_PROVIDER", name)
		if err := run(t.Context(), []string{"ls"}); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v", name, err)
		}
	}
	t.Setenv("E2B_API_KEY", "key")
	t.Setenv("DOZE_PROVIDER", "e2b")
	if err := run(t.Context(), []string{"ls", "--context", "x"}); err == nil || !strings.Contains(err.Error(), "--context is for") {
		t.Error(err)
	}
}

func TestAtespaceInNames(t *testing.T) {
	t.Setenv("DOZE_PROVIDER", "other") // so that good arguments get no further
	for line, want := range map[string]string{
		"ls":                               "",
		"ls team/":                         "ls takes no arguments",
		"ls -a team":                       "unknown shorthand",
		"capacity":                         "",
		"capacity --cpu 2 --memory 4Gi":    "",
		"capacity --cpu lots":              "not a CPU amount",
		"capacity x":                       "capacity takes no arguments",
		"tag":                              "",
		"tag team/":                        "tag takes",
		"tag team":                         "tag takes",
		"tag team/a team/v1":               "",
		"tag team/a v1":                    "different atespaces",
		"tag delete team/":                 "has no name",
		"exec team/a -- ls /x":             "",
		"exec team/ -- ls":                 "has no name",
		"exec a/b/c -- ls":                 "must look like",
		"pause team/a team/b-*":            "",
		"pause a default/b":                "",
		"pause a team/b":                   "different atespaces",
		"delete team/":                     "has no name",
		"cp x team/a:/y":                   "",
		"create nginx --name team/a":       "",
		"create nginx --name team/":        "",
		"create nginx --name team/A":       "actor name",
		"create --from team/v1":            "",
		"create --from team/v1 --name a":   "must be in its tag's atespace",
		"create --from v1 --name team/a":   "must be in its tag's atespace",
		"create --from team/ --name team/": "has no name",
	} {
		if want == "" {
			want = "DOZE_PROVIDER"
		}
		if err := run(t.Context(), strings.Fields(line)); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v", line, err)
		}
	}
}

func TestNetworkFlag(t *testing.T) {
	t.Setenv("DOZE_PROVIDER", "other") // so that good arguments get no further
	dir := t.TempDir()
	for name, content := range map[string]string{"good": "egress: {allow: [github.com]}", "bad": "egress: {deny: [github.com]}"} {
		if err := os.WriteFile(dir+"/"+name, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for line, want := range map[string]string{
		"create nginx --network " + dir + "/good":     "DOZE_PROVIDER",
		"create --from v1 --network " + dir + "/good": "DOZE_PROVIDER",
		"create nginx --network " + dir + "/bad":      "unknown field",
		"create nginx --network " + dir + "/none":     "no such file",
		"create nginx --network=":                     "no such file",
	} {
		if err := run(t.Context(), strings.Fields(line)); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v", line, err)
		}
	}
}

func TestSplitSpec(t *testing.T) {
	for _, tc := range []struct{ name, from, want string }{
		{"", "", "default||"},
		{"team/a", "", "team|a|"},
		{"team/", "", "team||"},
		{"", "team/v1", "team||v1"},
		{"team/a", "team/v1", "team|a|v1"},
	} {
		s := provider.Spec{Name: tc.name, From: tc.from}
		if a, err := splitSpec(&s); err != nil || a+"|"+s.Name+"|"+s.From != tc.want {
			t.Errorf("%+v: %s %+v %v", tc, a, s, err)
		}
	}
}
