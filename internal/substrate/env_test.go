package substrate

import (
	"context"
	"reflect"
	"strings"
	"testing"

	"github.com/rakyll/doze/internal/provider"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
)

func (f *fake) SetEnv(_ context.Context, a *ateapipb.Actor, env []string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.env == nil {
		f.env = map[string][]string{}
	}
	f.env[a.GetMetadata().GetName()] = env
	return nil
}

func TestResumeEnvNeverLosesState(t *testing.T) {
	c, f, out := setup(map[string]ateapipb.ActorState{"new": suspended, "used": suspended, "up": running, "copy": suspended})
	f.own = map[string]bool{"used": true}
	f.from = map[string]string{"copy": "v1"}
	if c.Resume(t.Context(), []string{"*"}, []string{"A=1"}) == nil {
		t.Fatal("no error")
	}
	if want := map[string][]string{"new": {"A=1"}}; !reflect.DeepEqual(f.env, want) || f.actors["new"] != running || f.actors["used"] != suspended || f.actors["copy"] != suspended {
		t.Fatal(f.env, f.actors)
	}
	if !strings.Contains(out.String(), "used  has saved state") || !strings.Contains(out.String(), "up  is already running") {
		t.Fatal(out)
	}
}

func TestLosesState(t *testing.T) {
	snap := func(o ateapipb.SnapshotOwner, f ateapipb.SnapshotFidelity) *ateapipb.Actor {
		return &ateapipb.Actor{Status: &ateapipb.ActorStatus{Snapshots: []*ateapipb.Snapshot{{Owner: o, Fidelity: f}}}}
	}
	mine, tags := ateapipb.SnapshotOwner_SNAPSHOT_OWNER_ACTOR, ateapipb.SnapshotOwner_SNAPSHOT_OWNER_TAG
	fromTag := snap(tags, keeps["files"])
	fromTag.SourceTag = &ateapipb.ObjectRef{Name: "v1"}
	for i, tc := range []struct {
		a    *ateapipb.Actor
		want bool
	}{{&ateapipb.Actor{}, false}, {snap(tags, keeps["memory"]), false}, {snap(mine, keeps["memory"]), true}, {snap(mine, keeps["files"]), true}, {snap(mine, keeps["volumes"]), false}, {fromTag, true}} {
		if losesState(tc.a) != tc.want {
			t.Errorf("case %d", i)
		}
	}
}

func TestWithEnv(t *testing.T) {
	base := template("t", "img", provider.Spec{CPU: "1", Memory: "1Gi", Keep: "memory"})
	base.Metadata.Uid = "server-set"
	a := withEnv(withEnv(base, []string{"B=2", "A=0"}), []string{"A=1=1"})
	b := withEnv(base, []string{"A=1=1", "B=2"})
	if a.GetMetadata().GetName() != b.GetMetadata().GetName() || a.GetMetadata().GetName() == base.GetMetadata().GetName() || a.GetMetadata().GetUid() != "" {
		t.Error(a.GetMetadata(), b.GetMetadata())
	}
	if env := a.GetContainers()[0].GetEnv(); len(env) != 2 || env[0].GetValue() != "1=1" || len(base.GetContainers()[0].GetEnv()) != 0 {
		t.Error(env)
	}
}
