package provider

import (
	"strings"
	"testing"
)

func TestNames(t *testing.T) {
	for _, tc := range []struct {
		s    Spec
		want string
	}{
		{Spec{Image: "golang:1.27", Count: 2}, "golang-1 golang-3"},
		{Spec{Image: "localhost:5001/me/My_App@sha256:ab", Count: 1}, "my-app-1"},
		{Spec{Image: "x", Name: "web", Count: 1}, "web"},
		{Spec{Image: "x", Name: "web", Count: 2}, "web-1 web-2"},
	} {
		if got := strings.Join(tc.s.Names(map[string]bool{"golang-2": true}), " "); got != tc.want {
			t.Errorf("%+v: %s", tc.s, got)
		}
	}
}

func TestValidate(t *testing.T) {
	ok := Spec{Image: "x", CPU: "500m", Memory: "512Mi", Keep: "files", Count: 1}
	if err := ok.Validate(); err != nil {
		t.Fatal(err)
	}
	for _, f := range []func(*Spec){func(s *Spec) { s.CPU = "lots" }, func(s *Spec) { s.Memory = "0" }, func(s *Spec) { s.Count = 0 }, func(s *Spec) { s.Keep = "all" }, func(s *Spec) { s.Name = "Bad_Name" }} {
		s := ok
		f(&s)
		if s.Validate() == nil {
			t.Errorf("accepted %+v", s)
		}
	}
}

func TestOnlyShell(t *testing.T) {
	for argv, want := range map[string]bool{"/bin/sh": true, "docker-entrypoint.sh node": true, "bash": true, "": false,
		"/docker-entrypoint.sh nginx -g daemon off;": false, "python app.py": false} {
		if OnlyShell(strings.Fields(argv)) != want {
			t.Errorf("%q", argv)
		}
	}
}
