package cli

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/rakyll/doze/internal/provider"
)

// basic is a provider with nothing optional.
type basic map[string]provider.ActorState

func (b basic) Name() string { return "Basic" }

func (b basic) List(context.Context) (out []provider.Actor, _ error) {
	for name, st := range b {
		out = append(out, provider.Actor{Name: name, State: st})
	}
	return out, nil
}

func (b basic) ListAll(ctx context.Context) ([]provider.Actor, error) {
	all, err := b.List(ctx)
	for i := range all {
		all[i].Atespace = "t"
	}
	return append(all, provider.Actor{Atespace: "default", Name: "z"}, provider.Actor{Atespace: "b", Name: "c"}), err
}

func (b basic) Get(_ context.Context, name string) (provider.Actor, error) {
	if b[name] == "" {
		return provider.Actor{}, provider.ErrNotFound
	}
	return provider.Actor{Name: name, State: b[name]}, nil
}

func (b basic) Prepare(context.Context, provider.Spec) (func(context.Context, string) error, bool, error) {
	return b.Pause, false, nil
}

func (b basic) Resume(_ context.Context, name string) error {
	b[name] = provider.StateRunning
	return nil
}

func (b basic) Pause(_ context.Context, name string) error {
	b[name] = provider.StatePaused
	return nil
}

func (b basic) Delete(_ context.Context, name string) error { delete(b, name); return nil }

func (b basic) Exec(_ context.Context, a provider.Actor, _, command []string, _ io.Reader, out, _ io.Writer) (*provider.Process, error) {
	done := make(chan error, 1)
	io.WriteString(out, a.Name+" ran "+strings.Join(command, " "))
	done <- provider.ExitCode(3)
	return &provider.Process{Done: done}, nil
}

func TestProviderWithoutExtras(t *testing.T) {
	b, out := basic{}, &bytes.Buffer{}
	c := &Commands{Provider: b, Atespace: "t", Out: out, ErrOut: out}
	ctx := t.Context()
	if err := c.Create(ctx, provider.Spec{Image: "x", Name: "a"}); err != nil || b["a"] != provider.StatePaused {
		t.Fatal(err, b)
	}
	var code provider.ExitCode
	if err := c.Exec(ctx, "a", nil, []string{"ls", "-l"}); !errors.As(err, &code) || code != 3 || b["a"] != provider.StateRunning || !strings.Contains(out.String(), "a ran ls -l") {
		t.Fatal(err, b, out)
	}
	if err := c.Ls(ctx); err != nil || !strings.Contains(out.String(), "running") {
		t.Fatal(err, out)
	}
	var names []string
	for _, line := range strings.Split(strings.TrimSpace(out.String()[strings.Index(out.String(), "NAME"):]), "\n")[1:] {
		names = append(names, strings.Fields(line)[0])
	}
	if got := strings.Join(names, " "); got != "z b/c t/a" {
		t.Fatal(got)
	}
	if err := c.Pause(ctx, []string{"a"}); err != nil || b["a"] != provider.StatePaused {
		t.Fatal(err, b)
	}
	for what, err := range map[string]error{
		"tags":     c.Tag(ctx, "a", "v1"),
		"capacity": c.Capacity(ctx, provider.Spec{CPU: "1", Memory: "1Gi"}),
	} {
		if err == nil || err.Error() != "Basic doesn't support "+what {
			t.Errorf("%s: %v", what, err)
		}
	}
	if b["a"] != provider.StatePaused {
		t.Error("changed by something unsupported")
	}
	if err := c.Exec(ctx, "typo", nil, nil); err == nil || !strings.Contains(err.Error(), "no actor named") {
		t.Error(err)
	}
}
