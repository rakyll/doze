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

	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/api/resource"
)

type commands struct {
	provider    provider
	atespace    string
	out, errOut io.Writer
}

type createSpec struct {
	image, name, cpu, memory, keep string
	command                        []string
	count                          int
	from                           string // a tag, instead of an image
	resume                         bool   // start right after creating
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
	case !slices.Contains([]string{"memory", "files", "volumes"}, s.keep):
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

// create leaves actors suspended unless s.resume is set.
func (c *commands) create(ctx context.Context, s createSpec) error {
	actors, err := c.provider.List(ctx)
	if err != nil {
		return err
	}
	taken := map[string]bool{}
	for _, a := range actors {
		taken[a.name] = true
	}
	names := s.names(taken)
	if err := validName("actor", names[len(names)-1]); err != nil {
		return err
	}
	create, idle, err := c.provider.Prepare(ctx, s)
	if err != nil {
		return err
	}
	if idle {
		fmt.Fprintf(c.errOut, "%s only starts a shell, so its actors will sit idle when resumed. Get in with doze exec, or run something with: doze create %s -- <command>\n", s.image, s.image)
	}
	return c.each(ctx, names, func(ctx context.Context, name string) (string, error) {
		if err := create(ctx, name); err != nil || !s.resume {
			return "created", err
		}
		if err := c.provider.Resume(ctx, name); err != nil {
			return "", fmt.Errorf("was created, but could not be resumed: %s", reason(err))
		}
		return "running", nil
	})
}

func (c *commands) ls(ctx context.Context) error {
	actors, err := c.provider.List(ctx)
	if err != nil {
		return err
	}
	if len(actors) == 0 {
		fmt.Fprintf(c.errOut, "No actors in %s.\n", c.atespace)
		return nil
	}
	slices.SortFunc(actors, func(a, b actor) int { return strings.Compare(a.name, b.name) })
	w := tabwriter.NewWriter(c.out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "NAME\tSTATE\tIMAGE\tCPU\tMEMORY\tAGE")
	for _, a := range actors {
		cpu, mem := "-", "-"
		if a.cpuMilli > 0 {
			cpu = formatCPU(a.cpuMilli)
		}
		if a.memBytes > 0 {
			mem = formatMemory(a.memBytes)
		}
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%s\n", a.name, a.state, cmp.Or(a.image, "-"), cpu, mem, age(time.Since(a.created)))
	}
	return w.Flush()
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
func (c *commands) find(ctx context.Context, args []string) (names []string, byName map[string]actor, pattern bool, err error) {
	actors, err := c.provider.List(ctx)
	if err != nil {
		return nil, nil, false, err
	}
	byName = map[string]actor{}
	for _, a := range actors {
		byName[a.name] = a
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
		switch actors[name].state {
		case stateSuspended:
			return "already suspended", nil
		case stateCrashed:
			return "", errors.New("has crashed, so there is nothing to suspend")
		}
		err := c.provider.Suspend(ctx, name)
		if err != nil {
			// Substrate still calls an actor running after its program has exited,
			// then crashes it when there is no process left to save.
			if a, gerr := c.provider.Get(ctx, name); gerr == nil && a.state == stateCrashed {
				err = fmt.Errorf("could not be saved and has now crashed, most likely because its program had already exited (%s)", reason(err))
			}
		}
		return "suspended", err
	})
}

func (c *commands) resume(ctx context.Context, args []string, env []string) error {
	var setter envSetter
	if len(env) > 0 {
		var err error
		if setter, err = as[envSetter](c.provider, "resume --env"); err != nil {
			return err
		}
	}
	names, actors, _, err := c.find(ctx, args)
	if err != nil {
		return err
	}
	return c.each(ctx, names, func(ctx context.Context, name string) (string, error) {
		switch actors[name].state {
		case stateRunning:
			if len(env) > 0 {
				return "", errors.New("is already running, so --env can't change it; use doze exec --env")
			}
			return "already running", nil
		case stateCrashed:
			return "", fmt.Errorf("has crashed (%s); doze revert %s rolls it back to its last snapshot, losing later changes", actors[name].crash, name)
		}
		if len(env) > 0 {
			if err := setter.SetEnv(ctx, name, env); err != nil {
				return "", err
			}
		}
		return "running", c.provider.Resume(ctx, name)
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
		return "deleted", c.provider.Delete(ctx, name)
	})
}

func (c *commands) one(ctx context.Context, name string) (actor, error) {
	a, err := c.provider.Get(ctx, name)
	if errors.Is(err, errNotFound) {
		return a, fmt.Errorf("no actor named %q in %s", name, c.atespace)
	}
	return a, err
}

func (c *commands) logs(ctx context.Context, name string, follow bool, tail int) error {
	l, err := as[logger](c.provider, "logs")
	if err != nil {
		return err
	}
	a, err := c.one(ctx, name)
	if err != nil {
		return err
	}
	return l.Logs(ctx, a, follow, tail, c.out, c.errOut)
}
