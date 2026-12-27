package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"testing"
)

// basic is a provider with nothing optional.
type basic map[string]actorState

func (b basic) Name() string { return "Basic" }
func (b basic) List(context.Context) (out []actor, _ error) {
	for name, st := range b {
		out = append(out, actor{name: name, state: st})
	}
	return out, nil
}
func (b basic) Get(_ context.Context, name string) (actor, error) {
	if b[name] == "" {
		return actor{}, errNotFound
	}
	return actor{name: name, state: b[name]}, nil
}
func (b basic) Prepare(context.Context, createSpec) (func(context.Context, string) error, bool, error) {
	return b.Suspend, false, nil
}
func (b basic) Resume(_ context.Context, name string) error  { b[name] = stateRunning; return nil }
func (b basic) Suspend(_ context.Context, name string) error { b[name] = stateSuspended; return nil }
func (b basic) Delete(_ context.Context, name string) error  { delete(b, name); return nil }
func (b basic) Exec(_ context.Context, a actor, _, command []string, _ io.Reader, out, _ io.Writer) (*process, error) {
	done := make(chan error, 1)
	io.WriteString(out, a.name+" ran "+strings.Join(command, " "))
	done <- exitCode(3)
	return &process{done: done}, nil
}

func TestProviderWithoutExtras(t *testing.T) {
	b, out := basic{}, &bytes.Buffer{}
	c := &commands{provider: b, atespace: "t", out: out, errOut: out}
	ctx := t.Context()
	if err := c.create(ctx, createSpec{image: "x", name: "a", count: 1}); err != nil || b["a"] != stateSuspended {
		t.Fatal(err, b)
	}
	var code exitCode
	if err := c.exec(ctx, "a", nil, []string{"ls", "-l"}); !errors.As(err, &code) || code != 3 || b["a"] != stateRunning || !strings.Contains(out.String(), "a ran ls -l") {
		t.Fatal(err, b, out)
	}
	if err := c.ls(ctx); err != nil || !strings.Contains(out.String(), "running") {
		t.Fatal(err, out)
	}
	if err := c.suspend(ctx, []string{"a"}); err != nil || b["a"] != stateSuspended {
		t.Fatal(err, b)
	}
	for what, err := range map[string]error{
		"tags":         c.tag(ctx, "a", "v1"),
		"logs":         c.logs(ctx, "a", false, -1),
		"revert":       c.revert(ctx, []string{"a"}, true, nil),
		"resume --env": c.resume(ctx, []string{"a"}, []string{"A=1"}),
	} {
		if err == nil || err.Error() != "Basic doesn't support "+what {
			t.Errorf("%s: %v", what, err)
		}
	}
	if b["a"] != stateSuspended {
		t.Error("changed by something unsupported")
	}
	if err := c.exec(ctx, "typo", nil, nil); err == nil || !strings.Contains(err.Error(), "no actor named") {
		t.Error(err)
	}
}
