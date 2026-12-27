package main

import (
	"context"
	"reflect"
	"slices"
	"strings"
	"testing"

	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
)

var completed = &ateapipb.SnapshotStorage{State: ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED}

func (f *fake) Tags(context.Context) ([]*ateapipb.Tag, error) { return f.tags, nil }
func (f *fake) CreateTag(_ context.Context, actor, tag string) error {
	f.tags = append(f.tags, &ateapipb.Tag{Metadata: &ateapipb.ResourceMetadata{Name: tag}, SourceActor: &ateapipb.ObjectRef{Name: actor},
		Status: &ateapipb.TagStatus{ActorTemplateUid: "tmpl-uid", Snapshot: &ateapipb.Snapshot{DurableSnapshot: completed}}})
	return nil
}
func (f *fake) DeleteTag(_ context.Context, tag string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.tags = slices.DeleteFunc(f.tags, func(t *ateapipb.Tag) bool { return t.GetMetadata().GetName() == tag })
	return nil
}

func TestTagNeedsASuspendedActor(t *testing.T) {
	c, f, _ := setup(map[string]ateapipb.ActorState{"up": running, "down": crashed, "dev": suspended})
	if err := c.tag(t.Context(), "up", "v1"); err == nil || !strings.Contains(err.Error(), "doze suspend up") {
		t.Error(err)
	}
	if err := c.tag(t.Context(), "down", "v1"); err == nil || !strings.Contains(err.Error(), "doze revert down") {
		t.Error(err)
	}
	if err := c.tag(t.Context(), "dev", "v1"); err != nil || len(f.tags) != 1 {
		t.Error(err, f.tags)
	}
}

func TestCreateFromTag(t *testing.T) {
	c, f, out := setup(map[string]ateapipb.ActorState{"dev": suspended})
	f.CreateTag(t.Context(), "dev", "v1")
	if err := c.create(t.Context(), createSpec{from: "v1", count: 2}); err != nil {
		t.Fatal(err, out)
	}
	if want := map[string]string{"v1-1": "v1", "v1-2": "v1"}; !reflect.DeepEqual(f.from, want) || f.actors["v1-1"] != suspended {
		t.Fatal(f.from, f.actors)
	}
	if err := c.create(t.Context(), createSpec{from: "typo", count: 1}); err == nil || !strings.Contains(err.Error(), "no tag") {
		t.Fatal(err)
	}
}

func TestDeleteTagKeepsTheOnlySnapshot(t *testing.T) {
	c, f, out := setup(map[string]ateapipb.ActorState{"copy": running})
	f.CreateTag(t.Context(), "dev", "v1")
	f.from = map[string]string{"copy": "v1"}
	if c.deleteTags(t.Context(), []string{"v1"}) == nil || len(f.tags) != 1 || !strings.Contains(out.String(), "only snapshot of copy") {
		t.Fatal(out)
	}
	f.own = map[string]bool{"copy": true}
	if err := c.deleteTags(t.Context(), []string{"v1"}); err != nil || len(f.tags) != 0 {
		t.Fatal(err, f.tags)
	}
}

func TestSubstrateTagsAreLeftAlone(t *testing.T) {
	c, f, out := setup(map[string]ateapipb.ActorState{})
	f.CreateTag(t.Context(), "9ab174c5-a86d-4e14-9c30-505f361237a5", "golden")
	if err := c.listTags(t.Context()); err != nil || !strings.Contains(out.String(), "No tags") {
		t.Error(err, out)
	}
	if c.deleteTags(t.Context(), []string{"golden"}) == nil || len(f.tags) != 1 {
		t.Error("deleted a template's own tag")
	}
}

func TestRevert(t *testing.T) {
	c, f, out := setup(map[string]ateapipb.ActorState{"web-1": running, "web-2": crashed, "db": suspended})
	no := func(string) (bool, error) { return false, nil }
	if c.revert(t.Context(), []string{"web-*"}, false, no) == nil || f.actors["web-1"] != running {
		t.Fatal("reverted after no")
	}
	if err := c.revert(t.Context(), []string{"web-*", "db"}, true, nil); err != nil {
		t.Fatal(err)
	}
	if f.actors["web-1"] != suspended || f.actors["web-2"] != suspended || !strings.Contains(out.String(), "db  already at its last snapshot") {
		t.Fatal(f.actors, out)
	}
}
