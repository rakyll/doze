package provider

import (
	"strings"
	"testing"
)

func TestActorName(t *testing.T) {
	for _, tc := range []struct {
		s    Spec
		want string
	}{
		{Spec{Image: "golang:1.27"}, "golang-2"},
		{Spec{Image: "localhost:5001/me/My_App@sha256:ab"}, "my-app-1"},
		{Spec{Image: "x", Name: "web"}, "web"},
	} {
		if got := tc.s.ActorName(map[string]bool{"golang-1": true, "golang-3": true}); got != tc.want {
			t.Errorf("%+v: %s", tc.s, got)
		}
	}
}

func TestValidate(t *testing.T) {
	ok := Spec{Image: "x", CPU: "500m", Memory: "512Mi", Keep: "rootfs"}
	if err := ok.Validate(); err != nil {
		t.Fatal(err)
	}
	for _, f := range []func(*Spec){func(s *Spec) { s.CPU = "lots" }, func(s *Spec) { s.Memory = "0" }, func(s *Spec) { s.Keep = "all" }, func(s *Spec) { s.Name = "Bad_Name" }} {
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

func TestFit(t *testing.T) {
	double := func(cpu, mem int64) (int64, int64) { return cpu * 2, mem }
	same := func(cpu, mem int64) (int64, int64) { return cpu, mem }
	for _, tc := range []struct {
		asked, keeps string
		size         func(cpu, mem int64) (int64, int64)
		says         string
	}{
		{"rootfs", "memory", same, ""},
		{"memory", "memory", same, ""},
		{"rootfs", "rootfs", same, ""},
		{"workspace", "rootfs", same, "P doesn't support --keep workspace, only rootfs"},
		{"rootfs", "memory", double, "P has no size with 500m CPU and 1Gi of memory, so the actor gets 1 CPU and 1Gi.\n"},
		{"memory", "rootfs", same, "P doesn't support --keep memory, only rootfs"},
	} {
		var log strings.Builder
		if _, _, err := (Spec{CPU: "500m", Memory: "1Gi", Keep: tc.asked}).Fit(&log, "P", tc.keeps, tc.size); err != nil {
			log.WriteString(err.Error())
		}
		if log.String() != tc.says {
			t.Errorf("%+v: %s", tc, &log)
		}
	}
}
