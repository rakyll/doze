// Package cli has doze's commands, which work with any provider.
package cli

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"path"
	"slices"
	"strings"
	"sync"
	"text/tabwriter"
	"time"

	"github.com/rakyll/doze/internal/provider"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc/status"
)

type Commands struct {
	Provider    provider.Provider
	Atespace    string
	Out, ErrOut io.Writer
}

// full is how to write a name in a command, with its atespace if needed.
func (c *Commands) full(name string) string { return provider.FullName(c.Atespace, name) }

// reason drops the "rpc error: code = ..." wrapping from an API error.
func reason(err error) string {
	if s, ok := status.FromError(err); ok && errors.Unwrap(err) == nil {
		return s.Message()
	}
	return err.Error()
}

// each runs fn for every name, a few at a time, and prints one line for each.
func (c *Commands) each(ctx context.Context, names []string, fn func(ctx context.Context, name string) (string, error)) error {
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
				fmt.Fprintf(c.ErrOut, "%s  %s\n", c.full(name), reason(err))
			} else {
				fmt.Fprintf(c.Out, "%s  %s\n", c.full(name), msg)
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

// Create leaves the actor paused unless s.resume is set.
func (c *Commands) Create(ctx context.Context, s provider.Spec) error {
	actors, err := c.Provider.List(ctx)
	if err != nil {
		return err
	}
	taken := map[string]bool{}
	for _, a := range actors {
		taken[a.Name] = true
	}
	name := s.ActorName(taken)
	if err := provider.ValidName("actor", name); err != nil {
		return err
	}
	create, idle, err := c.Provider.Prepare(ctx, s)
	if err != nil {
		return err
	}
	if idle {
		fmt.Fprintf(c.ErrOut, "%s only starts a shell, so the actor will sit idle when resumed. Get in with doze exec, or run something with: doze create %s -- <command>\n", s.Image, s.Image)
	}
	return c.each(ctx, []string{name}, func(ctx context.Context, name string) (string, error) {
		if err := create(ctx, name); err != nil || !s.Resume {
			return "created", err
		}
		if err := c.Provider.Resume(ctx, name); err != nil {
			return "", fmt.Errorf("was created, but could not be resumed: %s", reason(err))
		}
		return "running", nil
	})
}

// Ls lists the actors in every atespace.
func (c *Commands) Ls(ctx context.Context) error {
	actors, err := c.Provider.ListAll(ctx)
	if err != nil {
		return err
	}
	if len(actors) == 0 {
		fmt.Fprintln(c.ErrOut, "No actors.")
		return nil
	}
	slices.SortFunc(actors, func(a, b provider.Actor) int { return compareNames(a.Atespace, a.Name, b.Atespace, b.Name) })
	w := tabwriter.NewWriter(c.Out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "NAME\tSTATE\tIMAGE\tCPU\tMEMORY\tAGE")
	for _, a := range actors {
		cpu, mem := "-", "-"
		if a.CPUMilli > 0 {
			cpu = provider.FormatCPU(a.CPUMilli)
		}
		if a.MemBytes > 0 {
			mem = provider.FormatMemory(a.MemBytes)
		}
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%s\n", provider.FullName(a.Atespace, a.Name), a.State, cmp.Or(a.Image, "-"), cpu, mem, age(time.Since(a.Created)))
	}
	return w.Flush()
}

// Capacity says whether a new actor of the size in s could start now, and fails
// with exit code 1 if not.
func (c *Commands) Capacity(ctx context.Context, s provider.Spec) error {
	p, err := provider.As[provider.Capacitor](c.Provider, "capacity")
	if err != nil {
		return err
	}
	cpu, mem := s.Limits()
	ok, err := p.HasCapacity(ctx, cpu, mem)
	if err != nil {
		return err
	}
	size := fmt.Sprintf("%s CPU and %s of memory", provider.FormatCPU(cpu), provider.FormatMemory(mem))
	if !ok {
		fmt.Fprintf(c.Out, "full: no room now for an actor with %s\n", size)
		return provider.ExitCode(1)
	}
	fmt.Fprintf(c.Out, "available: there is room for an actor with %s\n", size)
	return nil
}

// compareNames sorts by atespace, with the default one first, and then by name.
func compareNames(aSpace, a, bSpace, b string) int {
	if aSpace != bSpace {
		switch provider.DefaultAtespace {
		case aSpace:
			return -1
		case bSpace:
			return 1
		}
	}
	return cmp.Or(strings.Compare(aSpace, bSpace), strings.Compare(a, b))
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
func (c *Commands) find(ctx context.Context, args []string) (names []string, byName map[string]provider.Actor, pattern bool, err error) {
	actors, err := c.Provider.List(ctx)
	if err != nil {
		return nil, nil, false, err
	}
	byName = map[string]provider.Actor{}
	for _, a := range actors {
		byName[a.Name] = a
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
			return nil, nil, false, fmt.Errorf("no actor matches %q in %s", arg, c.Atespace)
		}
	}
	slices.Sort(names)
	return slices.Compact(names), byName, pattern, nil
}

func (c *Commands) Pause(ctx context.Context, args []string) error {
	names, actors, _, err := c.find(ctx, args)
	if err != nil {
		return err
	}
	return c.each(ctx, names, func(ctx context.Context, name string) (string, error) {
		switch actors[name].State {
		case provider.StatePaused:
			return "already paused", nil
		case provider.StateCrashed:
			return "", errors.New("has crashed, so there is nothing to pause; doze exec wakes it up from its last snapshot")
		}
		err := c.Provider.Pause(ctx, name)
		if err != nil {
			// Substrate still calls an actor running after its program has exited,
			// then crashes it when there is no process left to save.
			if a, gerr := c.Provider.Get(ctx, name); gerr == nil && a.State == provider.StateCrashed {
				err = fmt.Errorf("could not be saved and has now crashed, most likely because its program had already exited (%s)", reason(err))
			}
		}
		return "paused", err
	})
}

func (c *Commands) Delete(ctx context.Context, args []string, yes bool, confirm func(string) (bool, error)) error {
	names, _, pattern, err := c.find(ctx, args)
	if err != nil {
		return err
	}
	if pattern && !yes {
		ok, err := confirm(fmt.Sprintf("Delete %d in %s (%s)", len(names), c.Atespace, strings.Join(names, ", ")))
		if err != nil {
			return err
		}
		if !ok {
			return errors.New("nothing deleted")
		}
	}
	return c.each(ctx, names, func(ctx context.Context, name string) (string, error) {
		return "deleted", c.Provider.Delete(ctx, name)
	})
}

func (c *Commands) One(ctx context.Context, name string) (provider.Actor, error) {
	a, err := c.Provider.Get(ctx, name)
	if errors.Is(err, provider.ErrNotFound) {
		return a, fmt.Errorf("no actor named %q in %s", name, c.Atespace)
	}
	return a, err
}
