package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"
)

// provider runs actors somewhere. It must be able to suspend one on request,
// with its memory and running processes, and resume it later. What only some
// providers can do is in the interfaces below it.
type provider interface {
	// Name is what messages call the provider.
	Name() string
	// List returns the actors people made, not any the provider runs for itself.
	List(ctx context.Context) ([]actor, error)
	// Get returns errNotFound when there is no such actor.
	Get(ctx context.Context, name string) (actor, error)
	// Prepare does what all actors made from spec share, and fails if none could
	// ever run. create then makes one of them, suspended. idle reports that the
	// image has nothing to run, so its actors just sleep.
	Prepare(ctx context.Context, spec createSpec) (create func(ctx context.Context, name string) error, idle bool, err error)
	// Resume returns once the actor runs. It joins a resume already under way.
	Resume(ctx context.Context, name string) error
	// Suspend returns once the actor's state is safe.
	Suspend(ctx context.Context, name string) error
	// Delete returns once the actor is gone.
	Delete(ctx context.Context, name string) error
	// Exec starts a command in a running actor. Canceling ctx disconnects.
	Exec(ctx context.Context, a actor, env, command []string, stdin io.Reader, out, errOut io.Writer) (*process, error)
}

type logger interface {
	Logs(ctx context.Context, a actor, follow bool, tail int, out, errOut io.Writer) error
}

type reverter interface {
	// Revert leaves an actor suspended at its last snapshot. changed is false
	// when it already was.
	Revert(ctx context.Context, a actor) (changed bool, err error)
}

type envSetter interface {
	// SetEnv changes the variables a suspended actor's program starts with. It
	// fails if that would lose saved state.
	SetEnv(ctx context.Context, name string, env []string) error
}

type tagger interface {
	Tags(ctx context.Context) ([]tag, error)
	// CreateTag saves a suspended actor.
	CreateTag(ctx context.Context, actor, tag string) error
	// DeleteTag fails if that would lose an actor's only snapshot.
	DeleteTag(ctx context.Context, tag string) error
}

var errNotFound = errors.New("not found")

// as returns p as one of the optional interfaces. what describes it to people.
func as[T any](p provider, what string) (T, error) {
	t, ok := p.(T)
	if !ok {
		return t, fmt.Errorf("%s doesn't support %s", p.Name(), what)
	}
	return t, nil
}

type actorState string

// Providers may have more states, which are only shown to people.
const (
	stateRunning   actorState = "running"
	stateResuming  actorState = "resuming"
	stateSuspended actorState = "suspended"
	stateCrashed   actorState = "crashed"
)

type actor struct {
	name     string
	state    actorState
	crash    string // why it crashed
	image    string // "" when not known, as are zero limits
	cpuMilli int64
	memBytes int64
	created  time.Time
	native   any // the provider's own record
}

type tag struct {
	name, from string
	ready      bool
	created    time.Time
}

// process is a command running in an actor.
type process struct {
	done <-chan error // gets an exitCode if the command failed
	// signal reaches the command and its children. sig is a name, such as INT.
	signal func(sig string) error
}
