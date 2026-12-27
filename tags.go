package main

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"text/tabwriter"
	"time"

	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
)

// tags returns the tags people made, by name. Substrate also tags the snapshot
// it warms up for each template; those come from its own actors and are left out.
func (c *commands) tags(ctx context.Context) (map[string]*ateapipb.Tag, error) {
	all, err := c.api.Tags(ctx)
	if err != nil {
		return nil, err
	}
	byName := map[string]*ateapipb.Tag{}
	for _, t := range all {
		if !uuid.MatchString(t.GetSourceActor().GetName()) {
			byName[t.GetMetadata().GetName()] = t
		}
	}
	return byName, nil
}

func saved(s *ateapipb.Snapshot) bool {
	return s.GetDurableSnapshot().GetState() == ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED
}

func (c *commands) tag(ctx context.Context, name, tag string) error {
	if err := validName("tag", tag); err != nil {
		return err
	}
	a, err := c.one(ctx, name)
	if err != nil {
		return err
	}
	switch a.GetStatus().GetState() {
	case ateapipb.ActorState_ACTOR_STATE_SUSPENDED:
	case ateapipb.ActorState_ACTOR_STATE_CRASHED:
		return fmt.Errorf("%s has crashed; doze revert %s rolls it back to its last snapshot, which can be tagged", name, name)
	default:
		return fmt.Errorf("%s is %s; run doze suspend %s first", name, state(a), name)
	}
	if err := c.api.CreateTag(ctx, name, tag); err != nil {
		return errors.New(reason(err))
	}
	fmt.Fprintf(c.out, "%s  tagged; start from it with: doze create --from %s\n", tag, tag)
	return nil
}

func (c *commands) listTags(ctx context.Context) error {
	tags, err := c.tags(ctx)
	if err != nil {
		return err
	}
	if len(tags) == 0 {
		fmt.Fprintf(c.errOut, "No tags in %s.\n", c.atespace)
		return nil
	}
	names := make([]string, 0, len(tags))
	for name := range tags {
		names = append(names, name)
	}
	slices.Sort(names)
	w := tabwriter.NewWriter(c.out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "TAG\tSTATE\tFROM\tAGE")
	for _, name := range names {
		t, st := tags[name], "ready"
		if !saved(t.GetStatus().GetSnapshot()) {
			st = "incomplete"
		}
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\n", name, st, t.GetSourceActor().GetName(), age(time.Since(t.GetMetadata().GetCreateTime().AsTime())))
	}
	return w.Flush()
}

// deleteTags refuses to delete a tag that holds the only snapshot of an actor,
// which is so until an actor created from it has run and been suspended.
func (c *commands) deleteTags(ctx context.Context, names []string) error {
	tags, err := c.tags(ctx)
	if err != nil {
		return err
	}
	for _, name := range names {
		if tags[name] == nil {
			return fmt.Errorf("no tag named %q in %s", name, c.atespace)
		}
	}
	actors, err := c.list(ctx)
	if err != nil {
		return err
	}
	needs := map[string][]string{}
	for _, a := range actors {
		own := slices.ContainsFunc(a.GetStatus().GetSnapshots(), func(s *ateapipb.Snapshot) bool {
			return s.GetOwner() == ateapipb.SnapshotOwner_SNAPSHOT_OWNER_ACTOR && saved(s)
		})
		if from := a.GetSourceTag(); from != nil && !own {
			needs[from.GetName()] = append(needs[from.GetName()], a.GetMetadata().GetName())
		}
	}
	slices.Sort(names)
	return c.each(ctx, slices.Compact(names), func(ctx context.Context, name string) (string, error) {
		if users := needs[name]; len(users) > 0 {
			slices.Sort(users)
			return "", fmt.Errorf("is the only snapshot of %s; delete them, or resume and then suspend them, first", strings.Join(users, ", "))
		}
		return "deleted", c.api.DeleteTag(ctx, name)
	})
}

// fromTag returns the template a tag was taken under, which is the only one its
// actors can use.
func (c *commands) fromTag(ctx context.Context, name string) (*ateapipb.ActorTemplate, error) {
	tags, err := c.tags(ctx)
	if err != nil {
		return nil, err
	}
	t := tags[name]
	if t == nil {
		return nil, fmt.Errorf("no tag named %q in %s", name, c.atespace)
	}
	tmpls, err := c.api.Templates(ctx)
	if err != nil {
		return nil, err
	}
	for _, tmpl := range tmpls {
		if tmpl.GetMetadata().GetUid() == t.GetStatus().GetActorTemplateUid() {
			return tmpl, nil
		}
	}
	return nil, fmt.Errorf("the template that tag %s was made with is gone", name)
}

// revert leaves actors suspended at their last snapshot.
func (c *commands) revert(ctx context.Context, args []string, yes bool, confirm func(string) (bool, error)) error {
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
		st := actors[name].GetStatus()
		// A suspended actor only has something to lose while its snapshot is
		// still on its node, not yet uploaded. doze never suspends that way.
		if st.GetState() == ateapipb.ActorState_ACTOR_STATE_SUSPENDED &&
			!slices.ContainsFunc(st.GetSnapshots(), func(s *ateapipb.Snapshot) bool { return !saved(s) }) {
			return "already at its last snapshot", nil
		}
		return "reverted and suspended", c.api.Revert(ctx, name)
	})
}
