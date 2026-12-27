package main

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"strings"
	"sync"
	"testing"

	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
)

const (
	running   = ateapipb.ActorState_ACTOR_STATE_RUNNING
	suspended = ateapipb.ActorState_ACTOR_STATE_SUSPENDED
	crashed   = ateapipb.ActorState_ACTOR_STATE_CRASHED
)

type fake struct {
	mu     sync.Mutex
	actors map[string]ateapipb.ActorState
	pods   []string
	exited bool // programs have exited, unnoticed
	tags   []*ateapipb.Tag
	from   map[string]string // the tag each actor was created from
	own    map[string]bool   // actors with a snapshot of their own
	env    map[string][]string
	stuck  string // an actor that can't be resumed
}

func (f *fake) set(name string, s ateapipb.ActorState) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.actors[name] = s
	return nil
}
func (f *fake) EnsureTemplate(context.Context, createSpec) (string, bool, error) {
	return "tmpl", false, nil
}
func (f *fake) Templates(context.Context) ([]*ateapipb.ActorTemplate, error) {
	return []*ateapipb.ActorTemplate{{Metadata: &ateapipb.ResourceMetadata{Name: "tagged", Uid: "tmpl-uid"},
		Resources: &ateapipb.ResourceRequirements{Limits: &ateapipb.Resources{CpuMillicores: 2000, MemoryBytes: 1 << 30}}}}, nil
}
func (f *fake) Workers(context.Context) (out []*ateapipb.Worker, _ error) {
	for _, p := range append([]string{"w"}, f.pods...)[min(1, len(f.pods)):] {
		out = append(out, &ateapipb.Worker{WorkerPod: p, Status: &ateapipb.WorkerStatus{Capacity: &ateapipb.WorkerResources{CpuMillicores: 4000, MemoryBytes: 8 << 30}}})
	}
	return out, nil
}
func actor(name string, s ateapipb.ActorState) *ateapipb.Actor {
	return &ateapipb.Actor{Metadata: &ateapipb.ResourceMetadata{Name: name, Uid: "uid-" + name}, Status: &ateapipb.ActorStatus{State: s}}
}
func (f *fake) actor(name string) *ateapipb.Actor {
	a := actor(name, f.actors[name])
	if tag := f.from[name]; tag != "" {
		a.SourceTag = &ateapipb.ObjectRef{Name: tag}
		a.Status.Snapshots = []*ateapipb.Snapshot{{Owner: ateapipb.SnapshotOwner_SNAPSHOT_OWNER_TAG, DurableSnapshot: completed}}
	}
	if f.own[name] {
		a.Status.Snapshots = []*ateapipb.Snapshot{{Owner: ateapipb.SnapshotOwner_SNAPSHOT_OWNER_ACTOR, DurableSnapshot: completed}}
	}
	return a
}
func (f *fake) Actors(context.Context) (out []*ateapipb.Actor, _ error) {
	for n := range f.actors {
		out = append(out, f.actor(n))
	}
	return out, nil
}
func (f *fake) Get(_ context.Context, name string) (*ateapipb.Actor, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.actor(name), nil
}
func (f *fake) Create(_ context.Context, name, tmpl, tag string) error {
	if tag != "" && tmpl != "tagged" {
		return errors.New("wrong template for the tag")
	}
	f.set(name, suspended)
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.from == nil {
		f.from = map[string]string{}
	}
	f.from[name] = tag
	return nil
}
func (f *fake) Resume(_ context.Context, name string) error {
	if name == f.stuck {
		return errors.New("no free worker")
	}
	return f.set(name, running)
}
func (f *fake) Suspend(_ context.Context, name string) error {
	if f.exited {
		f.set(name, crashed)
		return errors.New("checkpoint failed")
	}
	return f.set(name, suspended)
}
func (f *fake) Revert(_ context.Context, name string) error { return f.set(name, suspended) }
func (f *fake) Delete(_ context.Context, name string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.actors, name)
	return nil
}

func setup(actors map[string]ateapipb.ActorState) (*commands, *fake, *bytes.Buffer) {
	f, out := &fake{actors: actors}, &bytes.Buffer{}
	return &commands{api: f, atespace: "t", out: out, errOut: out}, f, out
}

func TestNames(t *testing.T) {
	for _, tc := range []struct {
		s    createSpec
		want string
	}{
		{createSpec{image: "golang:1.27", count: 2}, "golang-1 golang-3"},
		{createSpec{image: "localhost:5001/me/My_App@sha256:ab", count: 1}, "my-app-1"},
		{createSpec{image: "x", name: "web", count: 1}, "web"},
		{createSpec{image: "x", name: "web", count: 2}, "web-1 web-2"},
	} {
		if got := strings.Join(tc.s.names(map[string]bool{"golang-2": true}), " "); got != tc.want {
			t.Errorf("%+v: %s", tc.s, got)
		}
	}
}

func TestValidate(t *testing.T) {
	ok := createSpec{image: "x", cpu: "500m", memory: "512Mi", keep: "files", count: 1}
	if err := ok.validate(); err != nil {
		t.Fatal(err)
	}
	for _, f := range []func(*createSpec){func(s *createSpec) { s.cpu = "lots" }, func(s *createSpec) { s.memory = "0" }, func(s *createSpec) { s.count = 0 }, func(s *createSpec) { s.keep = "all" }, func(s *createSpec) { s.name = "Bad_Name" }} {
		s := ok
		f(&s)
		if s.validate() == nil {
			t.Errorf("accepted %+v", s)
		}
	}
}

func TestCreateDoesNotStart(t *testing.T) {
	c, f, out := setup(map[string]ateapipb.ActorState{})
	if err := c.create(t.Context(), createSpec{image: "x", cpu: "1", memory: "1Gi", count: 2}); err != nil {
		t.Fatal(err, out)
	}
	if want := map[string]ateapipb.ActorState{"x-1": suspended, "x-2": suspended}; !reflect.DeepEqual(f.actors, want) {
		t.Fatal(f.actors)
	}
}

func TestCreateResume(t *testing.T) {
	c, f, out := setup(map[string]ateapipb.ActorState{"old": suspended})
	f.stuck = "x-2"
	err := c.create(t.Context(), createSpec{image: "x", cpu: "1", memory: "1Gi", count: 2, resume: true})
	if err == nil || !strings.Contains(out.String(), "x-2  was created, but could not be resumed: no free worker") {
		t.Fatal(err, out)
	}
	if want := map[string]ateapipb.ActorState{"old": suspended, "x-1": running, "x-2": suspended}; !reflect.DeepEqual(f.actors, want) {
		t.Fatal(f.actors)
	}
}

func TestExecResumes(t *testing.T) {
	c, f, out := setup(map[string]ateapipb.ActorState{"a": suspended, "b": running, "c": crashed, "d": suspended, "e": ateapipb.ActorState_ACTOR_STATE_RESUMING})
	f.stuck = "d"
	for name, want := range map[string]string{"a": "", "b": "", "c": "--revert", "d": "no free worker", "e": ""} {
		out.Reset()
		was := f.actors[name]
		a, err := c.started(t.Context(), name)
		if want != "" {
			if err == nil || !strings.Contains(err.Error(), want) || f.actors[name] != was {
				t.Errorf("%s: %v, now %s", name, err, f.actors[name])
			}
		} else if err != nil || a.GetStatus().GetState() != running || (out.Len() > 0) != (was != running) {
			t.Errorf("%s: %v, %v, said %q", name, a, err, out)
		}
	}
}

func TestUnknownNameChangesNothing(t *testing.T) {
	c, f, _ := setup(map[string]ateapipb.ActorState{"a": running})
	if c.delete(t.Context(), []string{"a", "typo"}, true, nil) == nil || len(f.actors) != 1 {
		t.Fatal("deleted despite a name that matches nothing")
	}
}

func TestDeletePatternAsks(t *testing.T) {
	c, f, _ := setup(map[string]ateapipb.ActorState{"web-1": running, "web-2": suspended, "db": running})
	answer := false
	ask := func(string) (bool, error) { return answer, nil }
	if c.delete(t.Context(), []string{"web-*"}, false, ask) == nil || len(f.actors) != 3 {
		t.Fatal("deleted after no")
	}
	answer = true
	if err := c.delete(t.Context(), []string{"web-*"}, false, ask); err != nil {
		t.Fatal(err)
	}
	if want := map[string]ateapipb.ActorState{"db": running}; !reflect.DeepEqual(f.actors, want) {
		t.Fatal(f.actors)
	}
}

func TestResumeCrashedNeedsRevert(t *testing.T) {
	c, f, out := setup(map[string]ateapipb.ActorState{"a": crashed})
	if c.resume(t.Context(), []string{"a"}, false, nil) == nil || f.actors["a"] != crashed || !strings.Contains(out.String(), "--revert") {
		t.Fatal(out)
	}
	if err := c.resume(t.Context(), []string{"a"}, true, nil); err != nil || f.actors["a"] != running {
		t.Fatal(err)
	}
}

func TestTooLargeCreatesNothing(t *testing.T) {
	c, f, _ := setup(map[string]ateapipb.ActorState{})
	err := c.create(t.Context(), createSpec{image: "x", cpu: "64", memory: "1Gi", count: 1})
	if err == nil || !strings.Contains(err.Error(), "largest has 4 CPU and 8Gi") || len(f.actors) != 0 {
		t.Fatal(err)
	}
}

func TestWarmUpActorsAreLeftAlone(t *testing.T) {
	c, f, _ := setup(map[string]ateapipb.ActorState{"9ab174c5-a86d-4e14-9c30-505f361237a5": suspended, "a": running})
	if err := c.delete(t.Context(), []string{"*"}, true, nil); err != nil || len(f.actors) != 1 {
		t.Fatal(err, f.actors)
	}
}

func TestSuspendExplainsExitedPrograms(t *testing.T) {
	c, f, out := setup(map[string]ateapipb.ActorState{"a": running})
	f.exited = true
	if c.suspend(t.Context(), []string{"a"}) == nil || !strings.Contains(out.String(), "already exited") {
		t.Fatal(out)
	}
}

func TestOnlyShell(t *testing.T) {
	for argv, want := range map[string]bool{"/bin/sh": true, "docker-entrypoint.sh node": true, "bash": true, "": false,
		"/docker-entrypoint.sh nginx -g daemon off;": false, "python app.py": false} {
		if onlyShell(strings.Fields(argv)) != want {
			t.Errorf("%q", argv)
		}
	}
}

func TestTemplatesAreSharedOnlyWhenEqual(t *testing.T) {
	base := createSpec{cpu: "1", memory: "1Gi", keep: "memory"}
	same, other := base, base
	same.cpu, same.name = "1000m", "ignored"
	other.command = []string{"sleep", "1"}
	id := func(s createSpec) string { return template("t", "img", s).GetMetadata().GetName() }
	if id(base) != id(same) || id(base) == id(other) {
		t.Fatal(id(base), id(same), id(other))
	}
}
