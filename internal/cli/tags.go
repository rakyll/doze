package cli

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/rakyll/doze/internal/provider"
)

func (c *Commands) Tag(ctx context.Context, name, tag string) error {
	if err := provider.ValidName("tag", tag); err != nil {
		return err
	}
	t, err := provider.As[provider.Tagger](c.Provider, "tags")
	if err != nil {
		return err
	}
	a, err := c.One(ctx, name)
	if err != nil {
		return err
	}
	switch a.State {
	case provider.StateSuspended:
	case provider.StateCrashed:
		return fmt.Errorf("%s has crashed; doze revert %s rolls it back to its last snapshot, which can be tagged", name, name)
	default:
		return fmt.Errorf("%s is %s; run doze suspend %s first", name, a.State, name)
	}
	if err := t.CreateTag(ctx, name, tag); err != nil {
		return errors.New(reason(err))
	}
	fmt.Fprintf(c.Out, "%s  tagged; start from it with: doze create --from %s\n", tag, tag)
	return nil
}

func (c *Commands) ListTags(ctx context.Context) error {
	t, err := provider.As[provider.Tagger](c.Provider, "tags")
	if err != nil {
		return err
	}
	tags, err := t.Tags(ctx)
	if err != nil {
		return err
	}
	if len(tags) == 0 {
		fmt.Fprintf(c.ErrOut, "No tags in %s.\n", c.Atespace)
		return nil
	}
	slices.SortFunc(tags, func(a, b provider.Tag) int { return strings.Compare(a.Name, b.Name) })
	w := tabwriter.NewWriter(c.Out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "TAG\tSTATE\tFROM\tAGE")
	for _, t := range tags {
		st := "ready"
		if !t.Ready {
			st = "incomplete"
		}
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\n", t.Name, st, t.From, age(time.Since(t.Created)))
	}
	return w.Flush()
}

func (c *Commands) DeleteTags(ctx context.Context, names []string) error {
	t, err := provider.As[provider.Tagger](c.Provider, "tags")
	if err != nil {
		return err
	}
	tags, err := t.Tags(ctx)
	if err != nil {
		return err
	}
	for _, name := range names {
		if !slices.ContainsFunc(tags, func(t provider.Tag) bool { return t.Name == name }) {
			return fmt.Errorf("no tag named %q in %s", name, c.Atespace)
		}
	}
	slices.Sort(names)
	return c.each(ctx, slices.Compact(names), func(ctx context.Context, name string) (string, error) {
		return "deleted", t.DeleteTag(ctx, name)
	})
}

// Revert leaves actors suspended at their last snapshot.
func (c *Commands) Revert(ctx context.Context, args []string, yes bool, confirm func(string) (bool, error)) error {
	r, err := provider.As[provider.Reverter](c.Provider, "revert")
	if err != nil {
		return err
	}
	names, actors, pattern, err := c.find(ctx, args)
	if err != nil {
		return err
	}
	if pattern && !yes {
		ok, err := confirm(fmt.Sprintf("Revert %d in %s, losing changes since their last snapshots (%s)", len(names), c.Atespace, strings.Join(names, ", ")))
		if err != nil {
			return err
		}
		if !ok {
			return errors.New("nothing reverted")
		}
	}
	return c.each(ctx, names, func(ctx context.Context, name string) (string, error) {
		changed, err := r.Revert(ctx, actors[name])
		if err == nil && !changed {
			return "already at its last snapshot", nil
		}
		return "reverted and suspended", err
	})
}
