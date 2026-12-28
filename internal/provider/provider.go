// Package provider defines what doze needs from a sandbox provider, and has what
// their implementations share.
package provider

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"time"
)

// ExitCode is returned by a remote command that failed; doze exits with it.
type ExitCode int

func (e ExitCode) Error() string { return "exit code " + strconv.Itoa(int(e)) }

// Provider runs actors somewhere. It must be able to pause one on request,
// with its memory and running processes, and resume it later. What only some
// providers can do is in the interfaces below it.
type Provider interface {
	// Name is what messages call the provider.
	Name() string
	// List returns the actors people made, not any the provider runs for itself.
	List(ctx context.Context) ([]Actor, error)
	// ListAll is List for every atespace. All other methods stay in one.
	ListAll(ctx context.Context) ([]Actor, error)
	// Get returns errNotFound when there is no such actor.
	Get(ctx context.Context, name string) (Actor, error)
	// Prepare does what all actors made from spec share, and fails if none could
	// ever run. create then makes one of them, paused. idle reports that the
	// image has nothing to run, so its actors just sleep.
	Prepare(ctx context.Context, spec Spec) (create func(ctx context.Context, name string) error, idle bool, err error)
	// Resume returns once the actor runs. It joins a resume already under way,
	// and brings a crashed actor back from its last snapshot.
	Resume(ctx context.Context, name string) error
	// Pause returns once the actor's state is safe.
	Pause(ctx context.Context, name string) error
	// Delete returns once the actor is gone.
	Delete(ctx context.Context, name string) error
	// Exec starts a command in a running actor. Canceling ctx disconnects.
	Exec(ctx context.Context, a Actor, env, command []string, stdin io.Reader, out, errOut io.Writer) (*Process, error)
}

type Tagger interface {
	Tags(ctx context.Context) ([]Tag, error)
	// AllTags is Tags for every atespace.
	AllTags(ctx context.Context) ([]Tag, error)
	// CreateTag saves a paused actor.
	CreateTag(ctx context.Context, actor, tag string) error
	// DeleteTag fails if that would lose an actor's only snapshot.
	DeleteTag(ctx context.Context, tag string) error
}

type Capacitor interface {
	// HasCapacity reports whether a new actor of this size could start now.
	HasCapacity(ctx context.Context, cpuMilli, memBytes int64) (bool, error)
}

var ErrNotFound = errors.New("not found")

// As returns p as one of the optional interfaces. what describes it to people.
func As[T any](p Provider, what string) (T, error) {
	t, ok := p.(T)
	if !ok {
		return t, fmt.Errorf("%s doesn't support %s", p.Name(), what)
	}
	return t, nil
}

type ActorState string

// Providers may have more states, which are only shown to people.
const (
	StateRunning  ActorState = "running"
	StateResuming ActorState = "resuming"
	StatePaused   ActorState = "paused"
	StateCrashed  ActorState = "crashed"
)

type Actor struct {
	Atespace string // always set by ListAll
	Name     string
	State    ActorState
	Crash    string // why it crashed
	Image    string // "" when not known, as are zero limits
	CPUMilli int64
	MemBytes int64
	Created  time.Time
	Native   any // the provider's own record
}

type Tag struct {
	Atespace, Name, From string
	Ready                bool
	Created              time.Time
}

// Process is a command running in an actor.
type Process struct {
	Done <-chan error // gets an exitCode if the command failed
	// signal reaches the command and its children. sig is a name, such as INT.
	Signal func(sig string) error
}
