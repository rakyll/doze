package main

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"regexp"
	"slices"
	"strings"
	"time"

	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/client-go/util/exec"
)

// api is what doze needs from Substrate's control API, within one atespace.
type api interface {
	Actors(ctx context.Context) ([]*ateapipb.Actor, error)
	Templates(ctx context.Context) ([]*ateapipb.ActorTemplate, error)
	Workers(ctx context.Context) ([]*ateapipb.Worker, error)
	// EnsureTemplate returns the name of a template for spec. idle reports that
	// the image has nothing to run, so the template just sleeps.
	EnsureTemplate(ctx context.Context, spec createSpec) (name string, idle bool, err error)
	Get(ctx context.Context, name string) (*ateapipb.Actor, error)
	// Create starts from the snapshot in tag, unless that is empty.
	Create(ctx context.Context, name, template, tag string) error
	Resume(ctx context.Context, name string) error
	Suspend(ctx context.Context, name string) error
	Revert(ctx context.Context, name string) error
	Delete(ctx context.Context, name string) error
	// SetEnv makes a suspended actor start over with env added.
	SetEnv(ctx context.Context, a *ateapipb.Actor, env []string) error
	Tags(ctx context.Context) ([]*ateapipb.Tag, error)
	CreateTag(ctx context.Context, actor, tag string) error
	DeleteTag(ctx context.Context, tag string) error
}

// substrateProvider runs actors on Agent Substrate. Commands and logs go through
// Kubernetes, to the worker pods.
type substrateProvider struct {
	api      api
	atespace string
	kube     *kube
	podLogs  podLogs
}

var _ interface {
	provider
	logger
	reverter
	envSetter
	tagger
} = (*substrateProvider)(nil)

func newSubstrateProvider(control ateapipb.ControlClient, atespace string, k *kube) *substrateProvider {
	return &substrateProvider{api: &substrate{control: control, atespace: atespace}, atespace: atespace, kube: k, podLogs: k.logs}
}

func (p *substrateProvider) Name() string { return "Agent Substrate" }

var uuid = regexp.MustCompile(`^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$`)

// actors leaves out the ones Substrate briefly runs itself, named with a UUID,
// to warm up each new template.
func (p *substrateProvider) actors(ctx context.Context) ([]*ateapipb.Actor, error) {
	actors, err := p.api.Actors(ctx)
	return slices.DeleteFunc(actors, func(a *ateapipb.Actor) bool { return uuid.MatchString(a.GetMetadata().GetName()) }), err
}

func fromSubstrate(a *ateapipb.Actor) actor {
	return actor{
		name:    a.GetMetadata().GetName(),
		state:   actorState(strings.ToLower(strings.TrimPrefix(a.GetStatus().GetState().String(), "ACTOR_STATE_"))),
		crash:   a.GetStatus().GetCrash().GetMessage(),
		created: a.GetMetadata().GetCreateTime().AsTime(),
		native:  a,
	}
}

func (p *substrateProvider) List(ctx context.Context) ([]actor, error) {
	actors, err := p.actors(ctx)
	if err != nil || len(actors) == 0 {
		return nil, err
	}
	tmpls, err := p.api.Templates(ctx)
	if err != nil {
		return nil, err
	}
	byName := map[string]*ateapipb.ActorTemplate{}
	for _, t := range tmpls {
		byName[t.GetMetadata().GetName()] = t
	}
	var out []actor
	for _, from := range actors {
		a := fromSubstrate(from)
		if t := byName[from.GetActorTemplate().GetName()]; t != nil {
			if cs := t.GetContainers(); len(cs) > 0 {
				a.image, _, _ = strings.Cut(cs[0].GetImage(), "@")
			}
			lim := t.GetResources().GetLimits()
			a.cpuMilli, a.memBytes = lim.GetCpuMillicores(), lim.GetMemoryBytes()
		}
		out = append(out, a)
	}
	return out, nil
}

func (p *substrateProvider) Get(ctx context.Context, name string) (actor, error) {
	a, err := p.api.Get(ctx, name)
	if status.Code(err) == codes.NotFound {
		return actor{}, errNotFound
	}
	if err != nil {
		return actor{}, err
	}
	return fromSubstrate(a), nil
}

func (p *substrateProvider) Prepare(ctx context.Context, s createSpec) (create func(context.Context, string) error, idle bool, err error) {
	cpu, mem := s.limits()
	tmpl := ""
	if s.from != "" {
		t, err := p.fromTag(ctx, s.from)
		if err != nil {
			return nil, false, err
		}
		lim := t.GetResources().GetLimits()
		tmpl, cpu, mem = t.GetMetadata().GetName(), lim.GetCpuMillicores(), lim.GetMemoryBytes()
	}
	if err := p.checkFits(ctx, cpu, mem); err != nil {
		return nil, false, err
	}
	if s.from == "" {
		if tmpl, idle, err = p.api.EnsureTemplate(ctx, s); err != nil {
			return nil, false, err
		}
	}
	return func(ctx context.Context, name string) error { return p.api.Create(ctx, name, tmpl, s.from) }, idle, nil
}

// checkFits fails when no worker could ever hold the actor, even an empty one.
func (p *substrateProvider) checkFits(ctx context.Context, cpu, mem int64) error {
	workers, err := p.api.Workers(ctx)
	if err != nil {
		return err
	}
	var most *ateapipb.Worker
	for _, w := range workers {
		have := w.GetStatus().GetCapacity()
		if have.GetCpuMillicores() == 0 || have.GetMemoryBytes() == 0 {
			return nil // capacity not reported: let the scheduler decide
		}
		if have.GetCpuMillicores() >= cpu && have.GetMemoryBytes() >= mem {
			return nil
		}
		if most == nil || have.GetCpuMillicores() > most.GetStatus().GetCapacity().GetCpuMillicores() {
			most = w
		}
	}
	if most == nil {
		return errors.New("the cluster has no workers")
	}
	have := most.GetStatus().GetCapacity()
	return fmt.Errorf("no worker can hold %s CPU and %s; the largest has %s CPU and %s", formatCPU(cpu), formatMemory(mem),
		formatCPU(have.GetCpuMillicores()), formatMemory(have.GetMemoryBytes()))
}

func (p *substrateProvider) Resume(ctx context.Context, name string) error {
	return p.api.Resume(ctx, name)
}
func (p *substrateProvider) Suspend(ctx context.Context, name string) error {
	return p.api.Suspend(ctx, name)
}
func (p *substrateProvider) Delete(ctx context.Context, name string) error {
	return p.api.Delete(ctx, name)
}

func (p *substrateProvider) Revert(ctx context.Context, a actor) (changed bool, err error) {
	// A suspended actor only has something to lose while its snapshot is
	// still on its node, not yet uploaded. doze never suspends that way.
	if a.state == stateSuspended &&
		!slices.ContainsFunc(a.native.(*ateapipb.Actor).GetStatus().GetSnapshots(), func(s *ateapipb.Snapshot) bool { return !saved(s) }) {
		return false, nil
	}
	return true, p.api.Revert(ctx, a.name)
}

func (p *substrateProvider) SetEnv(ctx context.Context, name string, env []string) error {
	a, err := p.api.Get(ctx, name) // again, for its latest version
	if err != nil {
		return err
	}
	if losesState(a) {
		return errors.New("has saved state, and --env would restart its program and lose everything outside /workspace; use doze exec --env instead, or set it on a new actor's first resume")
	}
	return p.api.SetEnv(ctx, a, env)
}

// losesState reports whether an actor has saved state that restarting its
// program would lose. An actor that was never suspended has nothing but the
// snapshot Substrate warms up for its template, and volumes survive restarts.
func losesState(a *ateapipb.Actor) bool {
	return slices.ContainsFunc(a.GetStatus().GetSnapshots(), func(s *ateapipb.Snapshot) bool {
		own := s.GetOwner() == ateapipb.SnapshotOwner_SNAPSHOT_OWNER_ACTOR || a.GetSourceTag() != nil
		return own && s.GetFidelity() != ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES
	})
}

func saved(s *ateapipb.Snapshot) bool {
	return s.GetDurableSnapshot().GetState() == ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED
}

// ownTags returns the tags people made. Substrate also tags the snapshot it
// warms up for each template; those come from its own actors and are left out.
func (p *substrateProvider) ownTags(ctx context.Context) ([]*ateapipb.Tag, error) {
	all, err := p.api.Tags(ctx)
	return slices.DeleteFunc(slices.Clone(all), func(t *ateapipb.Tag) bool { return uuid.MatchString(t.GetSourceActor().GetName()) }), err
}

func (p *substrateProvider) Tags(ctx context.Context) (out []tag, err error) {
	all, err := p.ownTags(ctx)
	for _, t := range all {
		out = append(out, tag{name: t.GetMetadata().GetName(), from: t.GetSourceActor().GetName(),
			ready: saved(t.GetStatus().GetSnapshot()), created: t.GetMetadata().GetCreateTime().AsTime()})
	}
	return out, err
}

func (p *substrateProvider) CreateTag(ctx context.Context, actor, tag string) error {
	return p.api.CreateTag(ctx, actor, tag)
}

// DeleteTag refuses to delete a tag that holds the only snapshot of an actor,
// which is so until an actor created from it has run and been suspended.
func (p *substrateProvider) DeleteTag(ctx context.Context, name string) error {
	actors, err := p.actors(ctx)
	if err != nil {
		return err
	}
	var users []string
	for _, a := range actors {
		own := slices.ContainsFunc(a.GetStatus().GetSnapshots(), func(s *ateapipb.Snapshot) bool {
			return s.GetOwner() == ateapipb.SnapshotOwner_SNAPSHOT_OWNER_ACTOR && saved(s)
		})
		if a.GetSourceTag().GetName() == name && !own {
			users = append(users, a.GetMetadata().GetName())
		}
	}
	if len(users) > 0 {
		slices.Sort(users)
		return fmt.Errorf("is the only snapshot of %s; delete them, or resume and then suspend them, first", strings.Join(users, ", "))
	}
	return p.api.DeleteTag(ctx, name)
}

// fromTag returns the template a tag was taken under, which is the only one its
// actors can use.
func (p *substrateProvider) fromTag(ctx context.Context, name string) (*ateapipb.ActorTemplate, error) {
	tags, err := p.ownTags(ctx)
	if err != nil {
		return nil, err
	}
	i := slices.IndexFunc(tags, func(t *ateapipb.Tag) bool { return t.GetMetadata().GetName() == name })
	if i < 0 {
		return nil, fmt.Errorf("no tag named %q in %s", name, p.atespace)
	}
	tmpls, err := p.api.Templates(ctx)
	if err != nil {
		return nil, err
	}
	for _, tmpl := range tmpls {
		if tmpl.GetMetadata().GetUid() == tags[i].GetStatus().GetActorTemplateUid() {
			return tmpl, nil
		}
	}
	return nil, fmt.Errorf("the template that tag %s was made with is gone", name)
}

func workerPod(a *ateapipb.Actor) (pod, bool) {
	w := a.GetStatus().GetWorkerAssignment()
	return pod{w.GetWorkerNamespace(), w.GetWorkerPod()}, a.GetStatus().GetState() == ateapipb.ActorState_ACTOR_STATE_RUNNING && w.GetWorkerPod() != ""
}

// inActor returns the command for a worker pod that runs command in an actor.
// The worker runs actors with gVisor's runsc, which can add a process to one, so
// nothing has to be installed in the image.
func inActor(uid, container string, env, command []string) []string {
	dir := "/var/lib/ate/actors/" + uid
	args := []string{dir + "/sandbox-assets/gvisor/runsc", "-root", dir + "/runsc-state", "exec"}
	for _, e := range env {
		args = append(args, "-env", e)
	}
	return append(append(args, container), command...)
}

// signalScript signals every process that carries a tag in its environment,
// which includes children. Process IDs reported by runsc can't be used: they
// don't match the ones inside the container.
const signalScript = `for p in /proc/[0-9]*; do grep -q "$1" $p/environ 2>/dev/null && kill -$2 ${p#/proc/}; done; true`

func (p *substrateProvider) Exec(ctx context.Context, to actor, env, command []string, stdin io.Reader, out, errOut io.Writer) (*process, error) {
	a := to.native.(*ateapipb.Actor)
	worker, ok := workerPod(a)
	if !ok {
		return nil, fmt.Errorf("%s has no worker, so nothing can run in it now", to.name)
	}
	if class := a.GetStatus().GetWorkerAssignment().GetSandboxRuntime().GetSandboxClass(); class != "" && class != "gvisor" {
		return nil, fmt.Errorf("exec only works on gVisor workers, and %s runs on %s", to.name, class)
	}
	tmpls, err := p.api.Templates(ctx)
	if err != nil {
		return nil, err
	}
	container := "main"
	for _, t := range tmpls {
		if t.GetMetadata().GetName() == a.GetActorTemplate().GetName() && len(t.GetContainers()) > 0 {
			container = cmp.Or(t.GetContainers()[0].GetName(), container)
		}
	}
	uid, mark := a.GetMetadata().GetUid(), "DOZE_EXEC="+rand.Text()
	done := make(chan error, 1)
	go func() {
		err := p.kube.exec(ctx, worker, inActor(uid, container, append(slices.Clone(env), mark), command), stdin, out, errOut)
		var exit exec.CodeExitError
		if errors.As(err, &exit) {
			err = exitCode(exit.Code)
		}
		done <- err
	}()
	return &process{done: done, signal: func(sig string) error {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		var said bytes.Buffer
		err := p.kube.exec(ctx, worker, inActor(uid, container, nil, []string{"sh", "-c", signalScript, "sh", mark, sig}), nil, &said, &said)
		if err != nil && said.Len() > 0 {
			err = fmt.Errorf("%w: %s", err, bytes.TrimSpace(said.Bytes()))
		}
		return err
	}}, nil
}
