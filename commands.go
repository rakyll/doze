package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"path"
	"regexp"
	"slices"
	"strings"
	"sync"
	"text/tabwriter"
	"time"

	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/api/resource"
)

// api is what the commands need from Substrate, within one atespace.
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

type commands struct {
	api         api
	atespace    string
	out, errOut io.Writer
	podLogs     podLogs
}

type createSpec struct {
	image, name, cpu, memory, keep string
	command                        []string
	count                          int
	from                           string // a tag, instead of an image
	resume                         bool   // start right after creating
}

var keeps = map[string]ateapipb.SnapshotFidelity{
	"memory":  ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
	"files":   ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS,
	"volumes": ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES,
}

func (s createSpec) limits() (cpuMilli, memBytes int64) {
	cpu, _ := resource.ParseQuantity(s.cpu)
	mem, _ := resource.ParseQuantity(s.memory)
	return cpu.MilliValue(), mem.Value()
}

func formatCPU(milli int64) string {
	return resource.NewMilliQuantity(milli, resource.DecimalSI).String()
}
func formatMemory(b int64) string {
	if b >= 1<<30 && b%(1<<30) != 0 {
		return fmt.Sprintf("%.1fGi", float64(b)/(1<<30))
	}
	return resource.NewQuantity(b, resource.BinarySI).String()
}

var label = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$`)

func validName(kind, s string) error {
	if !label.MatchString(s) {
		return fmt.Errorf("%s name %q must be 1 to 63 lowercase letters, digits or dashes", kind, s)
	}
	return nil
}

func (s createSpec) validate() error {
	cpu, mem := s.limits() // zero when they don't parse
	switch {
	case s.count < 1:
		return errors.New("-n must be at least 1")
	case cpu <= 0:
		return fmt.Errorf("--cpu %q is not a CPU amount; try 500m or 2", s.cpu)
	case mem <= 0:
		return fmt.Errorf("--memory %q is not a memory amount; try 512Mi or 4Gi", s.memory)
	case keeps[s.keep] == 0:
		return fmt.Errorf("--keep %q must be memory, files or volumes", s.keep)
	case s.name != "":
		return validName("actor", s.name)
	}
	return nil
}

var notNameChar = regexp.MustCompile(`[^a-z0-9]+`)

// names picks actor names. An explicit name is used as is for one actor;
// otherwise actors get the lowest free numbers: golang-1, golang-2.
func (s createSpec) names(taken map[string]bool) []string {
	base := s.name
	if base == "" {
		ref, _, _ := strings.Cut(cmp.Or(s.from, s.image), "@")
		ref, _, _ = strings.Cut(path.Base(ref), ":")
		base = strings.Trim(notNameChar.ReplaceAllString(strings.ToLower(ref), "-"), "-")
		base = strings.TrimRight(base[:min(len(base), 50)], "-")
		if base == "" {
			base = "actor"
		}
	} else if s.count == 1 {
		return []string{base}
	}
	var out []string
	for i := 1; len(out) < s.count; i++ {
		if n := fmt.Sprintf("%s-%d", base, i); !taken[n] {
			out = append(out, n)
		}
	}
	return out
}

// reason drops the "rpc error: code = ..." wrapping from an API error.
func reason(err error) string {
	if s, ok := status.FromError(err); ok && errors.Unwrap(err) == nil {
		return s.Message()
	}
	return err.Error()
}

// each runs fn for every name, a few at a time, and prints one line for each.
func (c *commands) each(ctx context.Context, names []string, fn func(ctx context.Context, name string) (string, error)) error {
	var mu sync.Mutex
	var g errgroup.Group
	g.SetLimit(8)
	failed := 0
	for _, name := range names {
		g.Go(func() error {
			ctx, cancel := context.WithTimeout(ctx, 3*time.Minute)
			defer cancel()
			msg, err := fn(ctx, name)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				failed++
				fmt.Fprintf(c.errOut, "%s  %s\n", name, reason(err))
			} else {
				fmt.Fprintf(c.out, "%s  %s\n", name, msg)
			}
			return nil
		})
	}
	g.Wait()
	if failed > 0 {
		return fmt.Errorf("%d of %d failed", failed, len(names))
	}
	return nil
}

var uuid = regexp.MustCompile(`^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$`)

// list returns the actors people started. Substrate briefly runs one of its own,
// named with a UUID, to warm up each new template; those are left out.
func (c *commands) list(ctx context.Context) ([]*ateapipb.Actor, error) {
	actors, err := c.api.Actors(ctx)
	return slices.DeleteFunc(actors, func(a *ateapipb.Actor) bool { return uuid.MatchString(a.GetMetadata().GetName()) }), err
}

// checkFits fails when no worker could ever hold the actor, even an empty one.
func (c *commands) checkFits(ctx context.Context, cpu, mem int64) error {
	workers, err := c.api.Workers(ctx)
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

// create leaves actors suspended unless s.resume is set.
func (c *commands) create(ctx context.Context, s createSpec) error {
	cpu, mem := s.limits()
	tmpl := ""
	if s.from != "" {
		t, err := c.fromTag(ctx, s.from)
		if err != nil {
			return err
		}
		lim := t.GetResources().GetLimits()
		tmpl, cpu, mem = t.GetMetadata().GetName(), lim.GetCpuMillicores(), lim.GetMemoryBytes()
	}
	if err := c.checkFits(ctx, cpu, mem); err != nil {
		return err
	}
	actors, err := c.list(ctx)
	if err != nil {
		return err
	}
	taken := map[string]bool{}
	for _, a := range actors {
		taken[a.GetMetadata().GetName()] = true
	}
	names := s.names(taken)
	if err := validName("actor", names[len(names)-1]); err != nil {
		return err
	}
	idle := false
	if s.from == "" {
		if tmpl, idle, err = c.api.EnsureTemplate(ctx, s); err != nil {
			return err
		}
	}
	if idle {
		fmt.Fprintf(c.errOut, "%s only starts a shell, so its actors will sit idle when resumed. Get in with doze exec, or run something with: doze create %s -- <command>\n", s.image, s.image)
	}
	return c.each(ctx, names, func(ctx context.Context, name string) (string, error) {
		if err := c.api.Create(ctx, name, tmpl, s.from); err != nil || !s.resume {
			return "created", err
		}
		if err := c.api.Resume(ctx, name); err != nil {
			return "", fmt.Errorf("was created, but could not be resumed: %s", reason(err))
		}
		return "running", nil
	})
}

func (c *commands) ls(ctx context.Context) error {
	actors, err := c.list(ctx)
	if err != nil {
		return err
	}
	if len(actors) == 0 {
		fmt.Fprintf(c.errOut, "No actors in %s.\n", c.atespace)
		return nil
	}
	tmpls, err := c.api.Templates(ctx)
	if err != nil {
		return err
	}
	byName := map[string]*ateapipb.ActorTemplate{}
	for _, t := range tmpls {
		byName[t.GetMetadata().GetName()] = t
	}
	slices.SortFunc(actors, func(a, b *ateapipb.Actor) int {
		return strings.Compare(a.GetMetadata().GetName(), b.GetMetadata().GetName())
	})
	w := tabwriter.NewWriter(c.out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "NAME\tSTATE\tIMAGE\tCPU\tMEMORY\tAGE")
	for _, a := range actors {
		image, cpu, mem := "-", "-", "-"
		if t := byName[a.GetActorTemplate().GetName()]; t != nil {
			if cs := t.GetContainers(); len(cs) > 0 {
				image, _, _ = strings.Cut(cs[0].GetImage(), "@")
			}
			lim := t.GetResources().GetLimits()
			cpu, mem = formatCPU(lim.GetCpuMillicores()), formatMemory(lim.GetMemoryBytes())
		}
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%s\n", a.GetMetadata().GetName(), state(a), image, cpu, mem, age(time.Since(a.GetMetadata().GetCreateTime().AsTime())))
	}
	return w.Flush()
}

func state(a *ateapipb.Actor) string {
	return strings.ToLower(strings.TrimPrefix(a.GetStatus().GetState().String(), "ACTOR_STATE_"))
}

func age(d time.Duration) string {
	switch {
	case d < time.Minute:
		return fmt.Sprintf("%ds", max(0, int(d.Seconds())))
	case d < time.Hour:
		return fmt.Sprintf("%dm", int(d.Minutes()))
	case d < 48*time.Hour:
		return fmt.Sprintf("%dh", int(d.Hours()))
	}
	return fmt.Sprintf("%dd", int(d.Hours()/24))
}

// find resolves names and patterns against live actors. It fails before
// anything is changed if one of them matches nothing.
func (c *commands) find(ctx context.Context, args []string) (names []string, byName map[string]*ateapipb.Actor, pattern bool, err error) {
	actors, err := c.list(ctx)
	if err != nil {
		return nil, nil, false, err
	}
	byName = map[string]*ateapipb.Actor{}
	for _, a := range actors {
		byName[a.GetMetadata().GetName()] = a
	}
	for _, arg := range args {
		pattern = pattern || strings.ContainsAny(arg, "*?[")
		found := false
		for name := range byName {
			ok, err := path.Match(arg, name)
			if err != nil {
				return nil, nil, false, fmt.Errorf("bad pattern %q", arg)
			}
			if ok {
				found = true
				names = append(names, name)
			}
		}
		if !found {
			return nil, nil, false, fmt.Errorf("no actor matches %q in %s", arg, c.atespace)
		}
	}
	slices.Sort(names)
	return slices.Compact(names), byName, pattern, nil
}

func (c *commands) suspend(ctx context.Context, args []string) error {
	names, actors, _, err := c.find(ctx, args)
	if err != nil {
		return err
	}
	return c.each(ctx, names, func(ctx context.Context, name string) (string, error) {
		switch actors[name].GetStatus().GetState() {
		case ateapipb.ActorState_ACTOR_STATE_SUSPENDED:
			return "already suspended", nil
		case ateapipb.ActorState_ACTOR_STATE_CRASHED:
			return "", errors.New("has crashed, so there is nothing to suspend")
		}
		err := c.api.Suspend(ctx, name)
		if err != nil {
			// Substrate still calls an actor running after its program has exited,
			// then crashes it when there is no process left to save.
			if a, gerr := c.api.Get(ctx, name); gerr == nil && a.GetStatus().GetState() == ateapipb.ActorState_ACTOR_STATE_CRASHED {
				err = fmt.Errorf("could not be saved and has now crashed, most likely because its program had already exited (%s)", reason(err))
			}
		}
		return "suspended", err
	})
}

func (c *commands) resume(ctx context.Context, args []string, revert bool, env []string) error {
	names, actors, _, err := c.find(ctx, args)
	if err != nil {
		return err
	}
	return c.each(ctx, names, func(ctx context.Context, name string) (string, error) {
		st := actors[name].GetStatus()
		switch st.GetState() {
		case ateapipb.ActorState_ACTOR_STATE_RUNNING:
			if len(env) > 0 {
				return "", errors.New("is already running, so --env can't change it; use doze exec --env")
			}
			return "already running", nil
		case ateapipb.ActorState_ACTOR_STATE_CRASHED:
			if !revert {
				return "", fmt.Errorf("has crashed (%s); --revert rolls it back to its last snapshot, losing later changes", st.GetCrash().GetMessage())
			}
			if err := c.api.Revert(ctx, name); err != nil {
				return "", err
			}
		}
		if len(env) > 0 {
			if err := c.setEnv(ctx, name, env); err != nil {
				return "", err
			}
		}
		return "running", c.api.Resume(ctx, name)
	})
}

func (c *commands) delete(ctx context.Context, args []string, yes bool, confirm func(string) (bool, error)) error {
	names, _, pattern, err := c.find(ctx, args)
	if err != nil {
		return err
	}
	if pattern && !yes {
		ok, err := confirm(fmt.Sprintf("Delete %d in %s (%s)", len(names), c.atespace, strings.Join(names, ", ")))
		if err != nil {
			return err
		}
		if !ok {
			return errors.New("nothing deleted")
		}
	}
	return c.each(ctx, names, func(ctx context.Context, name string) (string, error) {
		return "deleted", c.api.Delete(ctx, name)
	})
}
