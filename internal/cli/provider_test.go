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

func (b basic) Get(_ context.Context, name string) (provider.Actor, error) {
	if b[name] == "" {
		return provider.Actor{}, provider.ErrNotFound
	}
	return provider.Actor{Name: name, State: b[name]}, nil
}

func (b basic) Prepare(context.Context, provider.Spec) (func(context.Context, string) error, bool, error) {
	return b.Suspend, false, nil
}

func (b basic) Resume(_ context.Context, name string) error {
	b[name] = provider.StateRunning
	return nil
}

func (b basic) Suspend(_ context.Context, name string) error {
	b[name] = provider.StateSuspended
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
	if err := c.Create(ctx, provider.Spec{Image: "x", Name: "a", Count: 1}); err != nil || b["a"] != provider.StateSuspended {
		t.Fatal(err, b)
	}
	var code provider.ExitCode
	if err := c.Exec(ctx, "a", nil, []string{"ls", "-l"}); !errors.As(err, &code) || code != 3 || b["a"] != provider.StateRunning || !strings.Contains(out.String(), "a ran ls -l") {
		t.Fatal(err, b, out)
	}
	if err := c.Ls(ctx); err != nil || !strings.Contains(out.String(), "running") {
		t.Fatal(err, out)
	}
	if err := c.Suspend(ctx, []string{"a"}); err != nil || b["a"] != provider.StateSuspended {
		t.Fatal(err, b)
	}
	for what, err := range map[string]error{
		"tags":         c.Tag(ctx, "a", "v1"),
		"logs":         c.Logs(ctx, "a", false, -1),
		"revert":       c.Revert(ctx, []string{"a"}, true, nil),
		"resume --env": c.Resume(ctx, []string{"a"}, []string{"A=1"}),
	} {
		if err == nil || err.Error() != "Basic doesn't support "+what {
			t.Errorf("%s: %v", what, err)
		}
	}
	if b["a"] != provider.StateSuspended {
		t.Error("changed by something unsupported")
	}
	if err := c.Exec(ctx, "typo", nil, nil); err == nil || !strings.Contains(err.Error(), "no actor named") {
		t.Error(err)
	}
}
