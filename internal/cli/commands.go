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
				fmt.Fprintf(c.ErrOut, "%s  %s\n", name, reason(err))
			} else {
				fmt.Fprintf(c.Out, "%s  %s\n", name, msg)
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

// Create leaves actors suspended unless s.resume is set.
func (c *Commands) Create(ctx context.Context, s provider.Spec) error {
	actors, err := c.Provider.List(ctx)
	if err != nil {
		return err
	}
	taken := map[string]bool{}
	for _, a := range actors {
		taken[a.Name] = true
	}
	names := s.Names(taken)
	if err := provider.ValidName("actor", names[len(names)-1]); err != nil {
		return err
	}
	create, idle, err := c.Provider.Prepare(ctx, s)
	if err != nil {
		return err
	}
	if idle {
		fmt.Fprintf(c.ErrOut, "%s only starts a shell, so its actors will sit idle when resumed. Get in with doze exec, or run something with: doze create %s -- <command>\n", s.Image, s.Image)
	}
	return c.each(ctx, names, func(ctx context.Context, name string) (string, error) {
		if err := create(ctx, name); err != nil || !s.Resume {
			return "created", err
		}
		if err := c.Provider.Resume(ctx, name); err != nil {
			return "", fmt.Errorf("was created, but could not be resumed: %s", reason(err))
		}
		return "running", nil
	})
}

func (c *Commands) Ls(ctx context.Context) error {
	actors, err := c.Provider.List(ctx)
	if err != nil {
		return err
	}
	if len(actors) == 0 {
		fmt.Fprintf(c.ErrOut, "No actors in %s.\n", c.Atespace)
		return nil
	}
	slices.SortFunc(actors, func(a, b provider.Actor) int { return strings.Compare(a.Name, b.Name) })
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
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%s\n", a.Name, a.State, cmp.Or(a.Image, "-"), cpu, mem, age(time.Since(a.Created)))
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

func (c *Commands) Suspend(ctx context.Context, args []string) error {
	names, actors, _, err := c.find(ctx, args)
	if err != nil {
		return err
	}
	return c.each(ctx, names, func(ctx context.Context, name string) (string, error) {
		switch actors[name].State {
		case provider.StateSuspended:
			return "already suspended", nil
		case provider.StateCrashed:
			return "", errors.New("has crashed, so there is nothing to suspend")
		}
		err := c.Provider.Suspend(ctx, name)
		if err != nil {
			// Substrate still calls an actor running after its program has exited,
			// then crashes it when there is no process left to save.
			if a, gerr := c.Provider.Get(ctx, name); gerr == nil && a.State == provider.StateCrashed {
				err = fmt.Errorf("could not be saved and has now crashed, most likely because its program had already exited (%s)", reason(err))
			}
		}
		return "suspended", err
	})
}

func (c *Commands) Resume(ctx context.Context, args []string, env []string) error {
	var setter provider.EnvSetter
	if len(env) > 0 {
		var err error
		if setter, err = provider.As[provider.EnvSetter](c.Provider, "resume --env"); err != nil {
			return err
		}
	}
	names, actors, _, err := c.find(ctx, args)
	if err != nil {
		return err
	}
	return c.each(ctx, names, func(ctx context.Context, name string) (string, error) {
		switch actors[name].State {
		case provider.StateRunning:
			if len(env) > 0 {
				return "", errors.New("is already running, so --env can't change it; use doze exec --env")
			}
			return "already running", nil
		case provider.StateCrashed:
			return "", fmt.Errorf("has crashed (%s); doze revert %s rolls it back to its last snapshot, losing later changes", actors[name].Crash, name)
		}
		if len(env) > 0 {
			if err := setter.SetEnv(ctx, name, env); err != nil {
				return "", err
			}
		}
		return "running", c.Provider.Resume(ctx, name)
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

func (c *Commands) Logs(ctx context.Context, name string, follow bool, tail int) error {
	l, err := provider.As[provider.Logger](c.Provider, "logs")
	if err != nil {
		return err
	}
	a, err := c.One(ctx, name)
	if err != nil {
		return err
	}
	return l.Logs(ctx, a, follow, tail, c.Out, c.ErrOut)
}
