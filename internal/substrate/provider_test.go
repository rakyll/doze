package substrate

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rakyll/doze/internal/cli"
	"github.com/rakyll/doze/internal/provider"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	running   = ateapipb.ActorState_ACTOR_STATE_RUNNING
	suspended = ateapipb.ActorState_ACTOR_STATE_SUSPENDED
	crashed   = ateapipb.ActorState_ACTOR_STATE_CRASHED
)

type fake struct {
	mu        sync.Mutex
	actors    map[string]ateapipb.ActorState
	exited    bool // programs have exited, unnoticed
	tags      []*ateapipb.Tag
	from      map[string]string // the tag each actor was created from
	own       map[string]bool   // actors with a snapshot of their own
	stuck     string            // an actor that can't be resumed
	reverts   int
	rescued   bool
	elsewhere bool               // another atespace has an actor
	workers   []*ateapipb.Worker // instead of one that is empty
	allowed   map[string]provider.Network
	noPolicy  bool // policies can't be made
}

func (f *fake) set(name string, s ateapipb.ActorState) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.actors[name] = s
	return nil
}

func (f *fake) EnsureTemplate(context.Context, provider.Spec) (string, bool, error) {
	return "tmpl", false, nil
}

func (f *fake) Templates(context.Context, string) ([]*ateapipb.ActorTemplate, error) {
	return []*ateapipb.ActorTemplate{{Metadata: &ateapipb.ResourceMetadata{Name: "tagged", Uid: "tmpl-uid"},
		Resources: &ateapipb.ResourceRequirements{Limits: &ateapipb.Resources{CpuMillicores: 2000, MemoryBytes: 1 << 30}}}}, nil
}

func (f *fake) Workers(context.Context) ([]*ateapipb.Worker, error) {
	if f.workers != nil {
		return f.workers, nil
	}
	return []*ateapipb.Worker{{WorkerPod: "w", Status: &ateapipb.WorkerStatus{Capacity: &ateapipb.WorkerResources{CpuMillicores: 4000, MemoryBytes: 8 << 30}}}}, nil
}

func ateActor(name string, s ateapipb.ActorState) *ateapipb.Actor {
	return &ateapipb.Actor{Metadata: &ateapipb.ResourceMetadata{Atespace: "t", Name: name, Uid: "uid-" + name}, Status: &ateapipb.ActorStatus{State: s}}
}

func (f *fake) actor(name string) *ateapipb.Actor {
	a := ateActor(name, f.actors[name])
	if tag := f.from[name]; tag != "" {
		a.SourceTag = &ateapipb.ObjectRef{Name: tag}
		a.Status.Snapshots = []*ateapipb.Snapshot{{Owner: ateapipb.SnapshotOwner_SNAPSHOT_OWNER_TAG, DurableSnapshot: completed}}
	}
	if f.own[name] {
		a.Status.Snapshots = []*ateapipb.Snapshot{{Owner: ateapipb.SnapshotOwner_SNAPSHOT_OWNER_ACTOR, DurableSnapshot: completed}}
	}
	return a
}

func (f *fake) Actors(_ context.Context, atespace string) (out []*ateapipb.Actor, _ error) {
	for n := range f.actors {
		out = append(out, f.actor(n))
	}
	if atespace == "" && f.elsewhere {
		a := ateActor("dev", running)
		a.Metadata.Atespace = "u"
		out = append(out, a)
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

func (f *fake) Allow(_ context.Context, name string, n provider.Network) error {
	if f.noPolicy {
		return errors.New("policy refused")
	}
	if f.actors[name] != suspended {
		return errors.New("too late: the actor may have run without its policy")
	}
	f.allowed[name] = n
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

func (f *fake) Revert(_ context.Context, a *ateapipb.Actor) error {
	name := a.GetMetadata().GetName()
	f.reverts++
	if f.rescued { // by another doze, since a was read
		f.set(name, running)
		return status.Error(codes.Aborted, "version mismatch")
	}
	return f.set(name, suspended)
}

func (f *fake) Delete(_ context.Context, name string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.actors, name)
	return nil
}

func setup(actors map[string]ateapipb.ActorState) (*cli.Commands, *fake, *bytes.Buffer) {
	f, out := &fake{actors: actors, allowed: map[string]provider.Network{}}, &bytes.Buffer{}
	return &cli.Commands{Provider: &Provider{api: f, atespace: "t"}, Atespace: "t", Out: out, ErrOut: out}, f, out
}

func TestCreateDoesNotStart(t *testing.T) {
	c, f, out := setup(map[string]ateapipb.ActorState{})
	for range 2 {
		if err := c.Create(t.Context(), provider.Spec{Image: "x", CPU: "1", Memory: "1Gi"}); err != nil {
			t.Fatal(err, out)
		}
	}
	if want := map[string]ateapipb.ActorState{"x-1": suspended, "x-2": suspended}; !reflect.DeepEqual(f.actors, want) {
		t.Fatal(f.actors)
	}
}

func TestCapacity(t *testing.T) {
	worker := func(change func(*ateapipb.WorkerStatus)) *ateapipb.Worker {
		s := &ateapipb.WorkerStatus{
			State:           ateapipb.WorkerState_WORKER_STATE_ACTIVE,
			RegisteredEpoch: 1,
			SandboxClasses:  []*ateapipb.WorkerSandboxClass{{SandboxClass: "gvisor", DefaultRuntime: &ateapipb.WorkerSandboxRuntime{}}},
			Capacity:        &ateapipb.WorkerResources{CpuMillicores: 4000, MemoryBytes: 8 << 30, Actors: 10},
			Allocated:       &ateapipb.WorkerResources{CpuMillicores: 2000, MemoryBytes: 4 << 30, Actors: 2},
		}
		change(s)
		return &ateapipb.Worker{Status: s}
	}
	overhead := func(fixed, perGiB int64) func(*ateapipb.WorkerStatus) {
		return func(s *ateapipb.WorkerStatus) {
			s.SandboxClasses[0].DefaultRuntime.ActorOverhead = &ateapipb.RuntimeOverhead{MemoryBytes: fixed, MemoryBytesPerGib: perGiB}
		}
	}
	asIs := worker(func(*ateapipb.WorkerStatus) {})
	draining := worker(func(s *ateapipb.WorkerStatus) { s.State = ateapipb.WorkerState_WORKER_STATE_DRAINING })
	for name, tc := range map[string]struct {
		cpu, mem string
		workers  []*ateapipb.Worker
		want     bool
	}{
		"exact fit":         {"2", "4Gi", []*ateapipb.Worker{asIs}, true},
		"no workers":        {"1", "1Gi", []*ateapipb.Worker{}, false},
		"too little CPU":    {"2100m", "1Gi", []*ateapipb.Worker{asIs}, false},
		"too little memory": {"1", "5Gi", []*ateapipb.Worker{asIs}, false},
		"only across two":   {"3", "1Gi", []*ateapipb.Worker{asIs, asIs}, false},
		"second worker":     {"1", "1Gi", []*ateapipb.Worker{draining, asIs}, true},
		"draining":          {"1", "1Gi", []*ateapipb.Worker{draining}, false},
		"not registered":    {"1", "1Gi", []*ateapipb.Worker{worker(func(s *ateapipb.WorkerStatus) { s.RegisteredEpoch = 0 })}, false},
		"no runtime yet":    {"1", "1Gi", []*ateapipb.Worker{worker(func(s *ateapipb.WorkerStatus) { s.SandboxClasses = nil })}, false},
		"no actor slots":    {"1", "1Gi", []*ateapipb.Worker{worker(func(s *ateapipb.WorkerStatus) { s.Allocated.Actors = 10 })}, false},
		"nothing allocated": {"4", "8Gi", []*ateapipb.Worker{worker(func(s *ateapipb.WorkerStatus) { s.Allocated = nil })}, true},
		"fixed overhead":    {"1", "4Gi", []*ateapipb.Worker{worker(overhead(1, 0))}, false},
		"overhead fits":     {"1", "3584Mi", []*ateapipb.Worker{worker(overhead(64<<20, 128<<20))}, true},
		"overhead per GiB":  {"1", "3584Mi", []*ateapipb.Worker{worker(overhead(64<<20, 128<<20+1))}, false},
	} {
		c, f, out := setup(nil)
		f.workers = tc.workers
		err := c.Capacity(t.Context(), provider.Spec{CPU: tc.cpu, Memory: tc.mem})
		if tc.want && (err != nil || !strings.HasPrefix(out.String(), "available")) ||
			!tc.want && (err != provider.ExitCode(1) || !strings.HasPrefix(out.String(), "full")) {
			t.Errorf("%s: %v, %s", name, err, out)
		}
	}
}

func TestNetwork(t *testing.T) {
	c, f, out := setup(map[string]ateapipb.ActorState{})
	create := func(name string, n provider.Network) error {
		return c.Create(t.Context(), provider.Spec{Image: "x", Name: name, CPU: "1", Memory: "1Gi", Resume: true, Network: n})
	}
	some := provider.Network{Hosts: []string{"*.b.com", "a.com"}}
	for name, n := range map[string]provider.Network{"none": {}, "some": some, "all": {Any: true}} {
		if err := create(name, n); err != nil {
			t.Fatal(err, out)
		}
	}
	if want := map[string]provider.Network{"some": some, "all": {Any: true}}; !reflect.DeepEqual(f.allowed, want) {
		t.Fatal(f.allowed)
	}
	f.noPolicy = true
	if err := create("left", some); err == nil || !strings.Contains(out.String(), "policy refused") || len(f.actors) != 3 {
		t.Fatal("kept an actor without its policy", err, f.actors)
	}
	rules := egressRules(some)
	if r := rules[0].GetTlsPassthrough(); len(rules) != 1 || !reflect.DeepEqual(r.GetHostnames(), some.Hosts) || !reflect.DeepEqual(r.GetPorts().GetNumbers(), []int32{443}) {
		t.Fatal(rules)
	}
	if rules := egressRules(provider.Network{Any: true}); len(rules) != 2 || rules[1].GetHttp().GetHostnames()[0] != "*" {
		t.Fatal(rules)
	}
}

func TestCreateResume(t *testing.T) {
	c, f, out := setup(map[string]ateapipb.ActorState{"old": suspended})
	f.stuck = "x-2"
	s := provider.Spec{Image: "x", CPU: "1", Memory: "1Gi", Resume: true}
	if err := c.Create(t.Context(), s); err != nil {
		t.Fatal(err, out)
	}
	err := c.Create(t.Context(), s)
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
	for name, want := range map[string]string{"a": "", "b": "", "c": "", "d": "no free worker", "e": ""} {
		out.Reset()
		was := f.actors[name]
		a, err := c.Started(t.Context(), name)
		if want != "" {
			if err == nil || !strings.Contains(err.Error(), want) || f.actors[name] != was {
				t.Errorf("%s: %v, now %s", name, err, f.actors[name])
			}
		} else if err != nil || a.State != provider.StateRunning || (out.Len() > 0) != (was != running) {
			t.Errorf("%s: %v, %v, said %q", name, a, err, out)
		}
	}
}

func TestUnknownNameChangesNothing(t *testing.T) {
	c, f, _ := setup(map[string]ateapipb.ActorState{"a": running})
	if c.Delete(t.Context(), []string{"a", "typo"}, true, nil) == nil || len(f.actors) != 1 {
		t.Fatal("deleted despite a name that matches nothing")
	}
}

func TestDeletePatternAsks(t *testing.T) {
	c, f, _ := setup(map[string]ateapipb.ActorState{"web-1": running, "web-2": suspended, "db": running})
	answer := false
	ask := func(string) (bool, error) { return answer, nil }
	if c.Delete(t.Context(), []string{"web-*"}, false, ask) == nil || len(f.actors) != 3 {
		t.Fatal("deleted after no")
	}
	answer = true
	if err := c.Delete(t.Context(), []string{"web-*"}, false, ask); err != nil {
		t.Fatal(err)
	}
	if want := map[string]ateapipb.ActorState{"db": running}; !reflect.DeepEqual(f.actors, want) {
		t.Fatal(f.actors)
	}
}

func TestTooLargeCreatesNothing(t *testing.T) {
	c, f, _ := setup(map[string]ateapipb.ActorState{})
	err := c.Create(t.Context(), provider.Spec{Image: "x", CPU: "64", Memory: "1Gi"})
	if err == nil || !strings.Contains(err.Error(), "largest has 4 CPU and 8Gi") || len(f.actors) != 0 {
		t.Fatal(err)
	}
}

func TestWarmUpActorsAreLeftAlone(t *testing.T) {
	c, f, _ := setup(map[string]ateapipb.ActorState{"9ab174c5-a86d-4e14-9c30-505f361237a5": suspended, "a": running})
	if err := c.Delete(t.Context(), []string{"*"}, true, nil); err != nil || len(f.actors) != 1 {
		t.Fatal(err, f.actors)
	}
}

func TestPauseExplainsExitedPrograms(t *testing.T) {
	c, f, out := setup(map[string]ateapipb.ActorState{"a": running})
	f.exited = true
	if c.Pause(t.Context(), []string{"a"}) == nil || !strings.Contains(out.String(), "already exited") {
		t.Fatal(out)
	}
}

func TestTemplatesAreSharedOnlyWhenEqual(t *testing.T) {
	base := provider.Spec{CPU: "1", Memory: "1Gi", Keep: "memory"}
	same, other := base, base
	same.CPU, same.Name = "1000m", "ignored"
	other.Command = []string{"sleep", "1"}
	id := func(s provider.Spec) string { return template("t", "img", s).GetMetadata().GetName() }
	if id(base) != id(same) || id(base) == id(other) {
		t.Fatal(id(base), id(same), id(other))
	}
}

func TestResumeRevertsOnlyCrashedActors(t *testing.T) {
	for _, tc := range []struct {
		was     ateapipb.ActorState
		rescued bool
		reverts int
	}{{crashed, false, 1}, {crashed, true, 1}, {suspended, false, 0}, {running, false, 0}} {
		c, f, out := setup(map[string]ateapipb.ActorState{"a": tc.was})
		f.rescued = tc.rescued
		a, err := c.Started(t.Context(), "a")
		if err != nil || a.State != provider.StateRunning || f.reverts != tc.reverts || strings.Contains(out.String(), "losing later changes") != (tc.was == crashed) {
			t.Errorf("%+v: %v, %d reverts, said %q", tc, err, f.reverts, out)
		}
	}
	// Someone else is reverting it, so this waits.
	c, f, _ := setup(map[string]ateapipb.ActorState{"a": ateapipb.ActorState_ACTOR_STATE_REVERTING})
	time.AfterFunc(50*time.Millisecond, func() { f.set("a", suspended) })
	if a, err := c.Started(t.Context(), "a"); err != nil || a.State != provider.StateRunning || f.reverts != 0 {
		t.Error(a, err, f.reverts)
	}
}

func TestLsHasEveryAtespace(t *testing.T) {
	c, f, out := setup(map[string]ateapipb.ActorState{"dev": suspended})
	f.elsewhere = true
	if err := c.Ls(t.Context()); err != nil || !strings.Contains(out.String(), "t/dev  paused") || !strings.Contains(out.String(), "u/dev  running") {
		t.Fatal(err, out)
	}
	if err := c.Delete(t.Context(), []string{"*"}, true, nil); err != nil || strings.Contains(out.String(), "u/dev  deleted") {
		t.Fatal(err, out)
	}
}
