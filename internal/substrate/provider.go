// Package substrate runs actors on Agent Substrate.
package substrate

import (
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

	"github.com/rakyll/doze/internal/provider"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/client-go/util/exec"
)

// api is what doze needs from Substrate's control API, within one atespace.
// Only the lists take another, or "" for all.
type api interface {
	Actors(ctx context.Context, atespace string) ([]*ateapipb.Actor, error)
	Templates(ctx context.Context, atespace string) ([]*ateapipb.ActorTemplate, error)
	Workers(ctx context.Context) ([]*ateapipb.Worker, error)
	// EnsureTemplate returns the name of a template for spec. idle reports that
	// the image has nothing to run, so the template just sleeps.
	EnsureTemplate(ctx context.Context, spec provider.Spec) (name string, idle bool, err error)
	Get(ctx context.Context, name string) (*ateapipb.Actor, error)
	// Create starts from the snapshot in tag, unless that is empty.
	Create(ctx context.Context, name, template, tag string) error
	// Allow lets an actor without an egress policy connect to what n has.
	Allow(ctx context.Context, name string, n provider.Network) error
	Resume(ctx context.Context, name string) error
	Suspend(ctx context.Context, name string) error
	// Revert takes a back to its last durable snapshot, suspended. It fails with
	// Aborted if the actor has changed since a was read.
	Revert(ctx context.Context, a *ateapipb.Actor) error
	Delete(ctx context.Context, name string) error
	Tags(ctx context.Context, atespace string) ([]*ateapipb.Tag, error)
	CreateTag(ctx context.Context, actor, tag string) error
	DeleteTag(ctx context.Context, tag string) error
}

// Provider runs actors on Agent Substrate. Commands go through
// Kubernetes, to the worker pods.
type Provider struct {
	api      api
	atespace string
	kube     *Kube
}

var _ interface {
	provider.Provider
	provider.Tagger
	provider.Capacitor
} = (*Provider)(nil)

func New(control ateapipb.ControlClient, atespace string, k *Kube) *Provider {
	return &Provider{api: &controlAPI{control: control, atespace: atespace}, atespace: atespace, kube: k}
}

func (p *Provider) Name() string { return "Agent Substrate" }

var Uuid = regexp.MustCompile(`^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$`)

// actors leaves out the ones Substrate briefly runs itself, named with a UUID,
// to warm up each new template.
func (p *Provider) actors(ctx context.Context, atespace string) ([]*ateapipb.Actor, error) {
	actors, err := p.api.Actors(ctx, atespace)
	return slices.DeleteFunc(actors, func(a *ateapipb.Actor) bool { return Uuid.MatchString(a.GetMetadata().GetName()) }), err
}

func fromSubstrate(a *ateapipb.Actor) provider.Actor {
	state := strings.ToLower(strings.TrimPrefix(a.GetStatus().GetState().String(), "ACTOR_STATE_"))
	switch a.GetStatus().GetState() {
	case ateapipb.ActorState_ACTOR_STATE_SUSPENDED:
		state = string(provider.StatePaused)
	case ateapipb.ActorState_ACTOR_STATE_SUSPENDING:
		state = "pausing"
	case ateapipb.ActorState_ACTOR_STATE_REVERTING: // which Resume does first
		state = string(provider.StateResuming)
	}
	return provider.Actor{
		Atespace: a.GetMetadata().GetAtespace(),
		Name:     a.GetMetadata().GetName(),
		State:    provider.ActorState(state),
		Crash:    a.GetStatus().GetCrash().GetMessage(),
		Created:  a.GetMetadata().GetCreateTime().AsTime(),
		Native:   a,
	}
}

func (p *Provider) List(ctx context.Context) ([]provider.Actor, error) {
	return p.list(ctx, p.atespace)
}

func (p *Provider) ListAll(ctx context.Context) ([]provider.Actor, error) { return p.list(ctx, "") }

func (p *Provider) list(ctx context.Context, atespace string) ([]provider.Actor, error) {
	actors, err := p.actors(ctx, atespace)
	if err != nil || len(actors) == 0 {
		return nil, err
	}
	tmpls, err := p.api.Templates(ctx, atespace)
	if err != nil {
		return nil, err
	}
	type key struct{ atespace, name string }
	byName := map[key]*ateapipb.ActorTemplate{}
	for _, t := range tmpls {
		byName[key{t.GetMetadata().GetAtespace(), t.GetMetadata().GetName()}] = t
	}
	var out []provider.Actor
	for _, from := range actors {
		a := fromSubstrate(from)
		if t := byName[key{from.GetActorTemplate().GetAtespace(), from.GetActorTemplate().GetName()}]; t != nil {
			if cs := t.GetContainers(); len(cs) > 0 {
				a.Image, _, _ = strings.Cut(cs[0].GetImage(), "@")
			}
			lim := t.GetResources().GetLimits()
			a.CPUMilli, a.MemBytes = lim.GetCpuMillicores(), lim.GetMemoryBytes()
		}
		out = append(out, a)
	}
	return out, nil
}

func (p *Provider) Get(ctx context.Context, name string) (provider.Actor, error) {
	a, err := p.api.Get(ctx, name)
	if status.Code(err) == codes.NotFound {
		return provider.Actor{}, provider.ErrNotFound
	}
	if err != nil {
		return provider.Actor{}, err
	}
	return fromSubstrate(a), nil
}

func (p *Provider) Prepare(ctx context.Context, s provider.Spec) (create func(context.Context, string) error, idle bool, err error) {
	cpu, mem := s.Limits()
	tmpl := ""
	if s.From != "" {
		t, err := p.fromTag(ctx, s.From)
		if err != nil {
			return nil, false, err
		}
		lim := t.GetResources().GetLimits()
		tmpl, cpu, mem = t.GetMetadata().GetName(), lim.GetCpuMillicores(), lim.GetMemoryBytes()
	}
	if err := p.checkFits(ctx, cpu, mem); err != nil {
		return nil, false, err
	}
	if s.From == "" {
		if tmpl, idle, err = p.api.EnsureTemplate(ctx, s); err != nil {
			return nil, false, err
		}
	}
	return func(ctx context.Context, name string) error {
		if err := p.api.Create(ctx, name, tmpl, s.From); err != nil {
			return err
		}
		if !s.Network.Any && len(s.Network.Hosts) == 0 {
			return nil // without a policy, Substrate blocks everything
		}
		err := p.api.Allow(ctx, name, s.Network)
		if err == nil {
			return nil
		}
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 20*time.Second)
		defer cancel()
		return errors.Join(fmt.Errorf("could not set the network policy: %w", err), p.api.Delete(ctx, name))
	}, idle, nil
}

// checkFits fails when no worker could ever hold the actor, even an empty one.
func (p *Provider) checkFits(ctx context.Context, cpu, mem int64) error {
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
	return fmt.Errorf("no worker can hold %s CPU and %s; the largest has %s CPU and %s", provider.FormatCPU(cpu), provider.FormatMemory(mem),
		provider.FormatCPU(have.GetCpuMillicores()), provider.FormatMemory(have.GetMemoryBytes()))
}

// HasCapacity applies the rules of Substrate's scheduler for an actor without a
// snapshot. The templates doze makes can use any worker.
func (p *Provider) HasCapacity(ctx context.Context, cpu, mem int64) (bool, error) {
	workers, err := p.api.Workers(ctx)
	return slices.ContainsFunc(workers, func(w *ateapipb.Worker) bool { return hasRoom(w.GetStatus(), cpu, mem) }), err
}

func hasRoom(w *ateapipb.WorkerStatus, cpu, mem int64) bool {
	if w.GetState() != ateapipb.WorkerState_WORKER_STATE_ACTIVE || w.GetRegisteredEpoch() == 0 || len(w.GetSandboxClasses()) == 0 {
		return false // it takes no actors now
	}
	have, used := w.GetCapacity(), w.GetAllocated()
	freeMem := have.GetMemoryBytes() - used.GetMemoryBytes()
	if used.GetActors() >= have.GetActors() || cpu > have.GetCpuMillicores()-used.GetCpuMillicores() || mem > freeMem {
		return false
	}
	// The runtime takes memory too, some of it for each GiB of the actor's.
	o := w.GetSandboxClasses()[0].GetDefaultRuntime().GetActorOverhead()
	perGiB := o.GetMemoryBytesPerGib()
	overhead := o.GetMemoryBytes() + (mem>>30)*perGiB + (mem%(1<<30))*perGiB>>30
	return overhead <= freeMem-mem
}

func (p *Provider) Resume(ctx context.Context, name string) error {
	for {
		a, err := p.api.Get(ctx, name)
		if err != nil {
			return err
		}
		switch a.GetStatus().GetState() {
		case ateapipb.ActorState_ACTOR_STATE_CRASHED:
			// Running actors can be reverted too, so this must not touch one that
			// another doze has brought back meanwhile.
			if err := p.api.Revert(ctx, a); err != nil && status.Code(err) != codes.Aborted {
				return err
			}
		case ateapipb.ActorState_ACTOR_STATE_REVERTING:
			if provider.Sleep(ctx, 200*time.Millisecond); ctx.Err() != nil {
				return ctx.Err()
			}
		default:
			return p.api.Resume(ctx, name)
		}
	}
}

func (p *Provider) Pause(ctx context.Context, name string) error {
	return p.api.Suspend(ctx, name)
}

func (p *Provider) Delete(ctx context.Context, name string) error {
	return p.api.Delete(ctx, name)
}

func saved(s *ateapipb.Snapshot) bool {
	return s.GetDurableSnapshot().GetState() == ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED
}

// ownTags returns the tags people made. Substrate also tags the snapshot it
// warms up for each template; those come from its own actors and are left out.
func (p *Provider) ownTags(ctx context.Context, atespace string) ([]*ateapipb.Tag, error) {
	all, err := p.api.Tags(ctx, atespace)
	return slices.DeleteFunc(slices.Clone(all), func(t *ateapipb.Tag) bool { return Uuid.MatchString(t.GetSourceActor().GetName()) }), err
}

func (p *Provider) Tags(ctx context.Context) ([]provider.Tag, error) { return p.tags(ctx, p.atespace) }

func (p *Provider) AllTags(ctx context.Context) ([]provider.Tag, error) { return p.tags(ctx, "") }

func (p *Provider) tags(ctx context.Context, atespace string) (out []provider.Tag, err error) {
	all, err := p.ownTags(ctx, atespace)
	for _, t := range all {
		out = append(out, provider.Tag{Atespace: t.GetMetadata().GetAtespace(), Name: t.GetMetadata().GetName(), From: t.GetSourceActor().GetName(),
			Ready: saved(t.GetStatus().GetSnapshot()), Created: t.GetMetadata().GetCreateTime().AsTime()})
	}
	return out, err
}

func (p *Provider) CreateTag(ctx context.Context, actor, tag string) error {
	return p.api.CreateTag(ctx, actor, tag)
}

// DeleteTag refuses to delete a tag that holds the only snapshot of an actor,
// which is so until an actor created from it has run and been paused.
func (p *Provider) DeleteTag(ctx context.Context, name string) error {
	actors, err := p.actors(ctx, p.atespace)
	if err != nil {
		return err
	}
	var users []string
	for _, a := range actors {
		own := slices.ContainsFunc(a.GetStatus().GetSnapshots(), func(s *ateapipb.Snapshot) bool {
			return s.GetOwner() == ateapipb.SnapshotOwner_SNAPSHOT_OWNER_ACTOR && saved(s)
		})
		if a.GetSourceTag().GetName() == name && !own {
			users = append(users, provider.FullName(p.atespace, a.GetMetadata().GetName()))
		}
	}
	if len(users) > 0 {
		slices.Sort(users)
		return fmt.Errorf("is the only snapshot of %s; delete them, or wake them with doze exec and pause them again, first", strings.Join(users, ", "))
	}
	return p.api.DeleteTag(ctx, name)
}

// fromTag returns the template a tag was taken under, which is the only one its
// actors can use.
func (p *Provider) fromTag(ctx context.Context, name string) (*ateapipb.ActorTemplate, error) {
	tags, err := p.ownTags(ctx, p.atespace)
	if err != nil {
		return nil, err
	}
	i := slices.IndexFunc(tags, func(t *ateapipb.Tag) bool { return t.GetMetadata().GetName() == name })
	if i < 0 {
		return nil, fmt.Errorf("no tag named %q in %s", name, p.atespace)
	}
	tmpls, err := p.api.Templates(ctx, p.atespace)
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

type Pod struct{ Namespace, Name string }

func workerPod(a *ateapipb.Actor) (Pod, bool) {
	w := a.GetStatus().GetWorkerAssignment()
	return Pod{w.GetWorkerNamespace(), w.GetWorkerPod()}, a.GetStatus().GetState() == ateapipb.ActorState_ACTOR_STATE_RUNNING && w.GetWorkerPod() != ""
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

func (p *Provider) Exec(ctx context.Context, to provider.Actor, env, command []string, stdin io.Reader, out, errOut io.Writer) (*provider.Process, error) {
	a := to.Native.(*ateapipb.Actor)
	worker, ok := workerPod(a)
	if !ok {
		return nil, fmt.Errorf("%s has no worker, so nothing can run in it now", to.Name)
	}
	if class := a.GetStatus().GetWorkerAssignment().GetSandboxRuntime().GetSandboxClass(); class != "" && class != "gvisor" {
		return nil, fmt.Errorf("exec only works on gVisor workers, and %s runs on %s", to.Name, class)
	}
	tmpls, err := p.api.Templates(ctx, p.atespace)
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
			err = provider.ExitCode(exit.Code)
		}
		done <- err
	}()
	return &provider.Process{Done: done, Signal: provider.Signaler(mark, func(ctx context.Context, command []string, out io.Writer) error {
		return p.kube.exec(ctx, worker, inActor(uid, container, nil, command), nil, out, out)
	})}, nil
}
