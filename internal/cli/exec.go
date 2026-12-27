package cli

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"path"
	"syscall"
	"time"

	"github.com/rakyll/doze/internal/provider"
	"golang.org/x/term"
)

// Started returns an actor, resumed if it was paused. A crashed
// one goes back to its last snapshot.
func (c *Commands) Started(ctx context.Context, name string) (provider.Actor, error) {
	a, err := c.One(ctx, name)
	if err != nil {
		return provider.Actor{}, err
	}
	if a.State == provider.StateCrashed {
		fmt.Fprintf(c.ErrOut, "%s has crashed (%s). It goes back to its last snapshot, losing later changes.\n", c.full(name), a.Crash)
	}
	switch a.State {
	case provider.StatePaused, provider.StateResuming, provider.StateCrashed:
		fmt.Fprintf(c.ErrOut, "Resuming %s\n", c.full(name))
		ctx, cancel := context.WithTimeout(ctx, 3*time.Minute)
		defer cancel()
		// This joins a resume that is already under way.
		if err := c.Provider.Resume(ctx, name); err != nil {
			return provider.Actor{}, fmt.Errorf("resuming %s: %s", c.full(name), reason(err))
		}
		if a, err = c.One(ctx, name); err != nil {
			return provider.Actor{}, err
		}
	}
	if a.State == provider.StateCrashed {
		return provider.Actor{}, fmt.Errorf("%s crashed right after it was resumed (%s)", c.full(name), a.Crash)
	}
	return a, nil
}

// running is Started for when a command has to run in the actor.
func (c *Commands) running(ctx context.Context, name string) (provider.Actor, error) {
	a, err := c.Started(ctx, name)
	if err == nil && a.State != provider.StateRunning {
		err = fmt.Errorf("%s is %s, so nothing can run in it now", c.full(name), a.State)
	}
	return a, err
}

func (c *Commands) Exec(ctx context.Context, name string, env, command []string) error {
	a, err := c.running(ctx, name)
	if err != nil {
		return err
	}
	tty := term.IsTerminal(int(os.Stdin.Fd()))
	if len(command) == 0 {
		command = []string{"sh"}
	}
	if tty && len(command) == 1 && interactive[path.Base(command[0])] {
		command = append(command, "-i") // without a terminal of its own, it needs telling
	}

	signals := make(chan os.Signal, 4)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
	defer signal.Stop(signals)
	// Ctrl-C cancels ctx, which would only disconnect and leave the command
	// running, so the command gets a context of its own.
	life, hangUp := context.WithCancel(context.Background())
	defer hangUp()
	p, err := c.Provider.Exec(life, a, env, command, os.Stdin, c.Out, c.ErrOut)
	if err != nil {
		return err
	}
	var last time.Time
	for {
		select {
		case err := <-p.Done:
			return err
		case sig := <-signals:
			// Ctrl-C interrupts the command. A second one within a second, or
			// being told to stop, ends it.
			name, stop := "INT", false
			if sig != os.Interrupt || time.Since(last) < time.Second {
				name, stop = "KILL", true
			}
			last = time.Now()
			if err := p.Signal(name); err != nil {
				fmt.Fprintln(c.ErrOut, "\ndoze: could not signal the command, so it may still be running:", err)
				stop = true
			}
			if stop {
				hangUp()
				<-p.Done
				return provider.ExitCode(130)
			}
		}
	}
}

var interactive = map[string]bool{"sh": true, "ash": true, "bash": true, "dash": true, "zsh": true}
