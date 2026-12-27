package main

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"text/tabwriter"
	"time"
)

func (c *commands) tag(ctx context.Context, name, tag string) error {
	if err := validName("tag", tag); err != nil {
		return err
	}
	t, err := as[tagger](c.provider, "tags")
	if err != nil {
		return err
	}
	a, err := c.one(ctx, name)
	if err != nil {
		return err
	}
	switch a.state {
	case stateSuspended:
	case stateCrashed:
		return fmt.Errorf("%s has crashed; doze revert %s rolls it back to its last snapshot, which can be tagged", name, name)
	default:
		return fmt.Errorf("%s is %s; run doze suspend %s first", name, a.state, name)
	}
	if err := t.CreateTag(ctx, name, tag); err != nil {
		return errors.New(reason(err))
	}
	fmt.Fprintf(c.out, "%s  tagged; start from it with: doze create --from %s\n", tag, tag)
	return nil
}

func (c *commands) listTags(ctx context.Context) error {
	t, err := as[tagger](c.provider, "tags")
	if err != nil {
		return err
	}
	tags, err := t.Tags(ctx)
	if err != nil {
		return err
	}
	if len(tags) == 0 {
		fmt.Fprintf(c.errOut, "No tags in %s.\n", c.atespace)
		return nil
	}
	slices.SortFunc(tags, func(a, b tag) int { return strings.Compare(a.name, b.name) })
	w := tabwriter.NewWriter(c.out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "TAG\tSTATE\tFROM\tAGE")
	for _, t := range tags {
		st := "ready"
		if !t.ready {
			st = "incomplete"
		}
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\n", t.name, st, t.from, age(time.Since(t.created)))
	}
	return w.Flush()
}

func (c *commands) deleteTags(ctx context.Context, names []string) error {
	t, err := as[tagger](c.provider, "tags")
	if err != nil {
		return err
	}
	tags, err := t.Tags(ctx)
	if err != nil {
		return err
	}
	for _, name := range names {
		if !slices.ContainsFunc(tags, func(t tag) bool { return t.name == name }) {
			return fmt.Errorf("no tag named %q in %s", name, c.atespace)
		}
	}
	slices.Sort(names)
	return c.each(ctx, slices.Compact(names), func(ctx context.Context, name string) (string, error) {
		return "deleted", t.DeleteTag(ctx, name)
	})
}

// revert leaves actors suspended at their last snapshot.
func (c *commands) revert(ctx context.Context, args []string, yes bool, confirm func(string) (bool, error)) error {
	r, err := as[reverter](c.provider, "revert")
	if err != nil {
		return err
	}
	names, actors, pattern, err := c.find(ctx, args)
	if err != nil {
		return err
	}
	if pattern && !yes {
		ok, err := confirm(fmt.Sprintf("Revert %d in %s, losing changes since their last snapshots (%s)", len(names), c.atespace, strings.Join(names, ", ")))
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
