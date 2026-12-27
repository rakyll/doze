package cli

import (
	"context"
	"errors"
	"fmt"
	"slices"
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
	case provider.StatePaused:
	case provider.StateCrashed:
		return fmt.Errorf("%s has crashed; wake it up from its last snapshot with doze exec, then run doze pause %s", c.full(name), c.full(name))
	default:
		return fmt.Errorf("%s is %s; run doze pause %s first", c.full(name), a.State, c.full(name))
	}
	if err := t.CreateTag(ctx, name, tag); err != nil {
		return errors.New(reason(err))
	}
	fmt.Fprintf(c.Out, "%s  tagged; start from it with: doze create --from %s\n", c.full(tag), c.full(tag))
	return nil
}

// ListTags lists the tags in every atespace.
func (c *Commands) ListTags(ctx context.Context) error {
	t, err := provider.As[provider.Tagger](c.Provider, "tags")
	if err != nil {
		return err
	}
	tags, err := t.AllTags(ctx)
	if err != nil {
		return err
	}
	if len(tags) == 0 {
		fmt.Fprintln(c.ErrOut, "No tags.")
		return nil
	}
	slices.SortFunc(tags, func(a, b provider.Tag) int { return compareNames(a.Atespace, a.Name, b.Atespace, b.Name) })
	w := tabwriter.NewWriter(c.Out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "TAG\tSTATE\tFROM\tAGE")
	for _, t := range tags {
		st := "ready"
		if !t.Ready {
			st = "incomplete"
		}
		from := t.From
		if from != "" {
			from = provider.FullName(t.Atespace, from)
		}
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\n", provider.FullName(t.Atespace, t.Name), st, from, age(time.Since(t.Created)))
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
