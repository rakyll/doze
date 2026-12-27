package cli

import (
	"reflect"
	"strings"
	"testing"
)

func TestParseEnv(t *testing.T) {
	t.Setenv("FROM_HERE", "a=b")
	got, err := ParseEnv([]string{"A=1", "EMPTY=", "FROM_HERE"})
	if want := []string{"A=1", "EMPTY=", "FROM_HERE=a=b"}; err != nil || !reflect.DeepEqual(got, want) {
		t.Fatal(got, err)
	}
	for _, bad := range []string{"", "=x", "DOZE_TEST_NOT_SET"} {
		if _, err := ParseEnv([]string{bad}); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
}

func TestExecFlagsAfterTheName(t *testing.T) {
	for line, want := range map[string]string{
		"dev -- ls -l":                  "dev|ls -l|",
		"dev ls -l":                     "dev|ls -l|",
		"dev git log -- file":           "dev|git log -- file|",
		"--env A=1 dev -- env":          "dev|env|A=1",
		"dev --env A=1 -e B=2 -- env x": "dev|env x|A=1 B=2",
		"--env A=1 dev -e B=2":          "dev||A=1 B=2",
		"dev -- -odd":                   "dev|-odd|",
	} {
		var env []string
		fs := NewFlags("exec")
		fs.StringArrayVarP(&env, "env", "e", nil, "")
		rest, err := ParseExec(fs, strings.Fields(line))
		if err != nil {
			t.Errorf("%s: %v", line, err)
			continue
		}
		if got := rest[0] + "|" + strings.Join(rest[1:], " ") + "|" + strings.Join(env, " "); got != want {
			t.Errorf("%s: got %s, want %s", line, got, want)
		}
	}
}
