package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"path"
	"strconv"
	"strings"
	"syscall"
	"time"

	flag "github.com/spf13/pflag"
	"golang.org/x/term"
)

// exitCode is returned by a remote command that failed; doze exits with it.
type exitCode int

func (e exitCode) Error() string { return "exit code " + strconv.Itoa(int(e)) }

// started returns an actor, resumed if it was suspended. It doesn't revert a
// crashed one, since that loses changes.
func (c *commands) started(ctx context.Context, name string) (actor, error) {
	a, err := c.one(ctx, name)
	if err != nil {
		return actor{}, err
	}
	switch a.state {
	case stateSuspended, stateResuming:
		fmt.Fprintf(c.errOut, "Resuming %s\n", name)
		ctx, cancel := context.WithTimeout(ctx, 3*time.Minute)
		defer cancel()
		// This joins a resume that is already under way.
		if err := c.provider.Resume(ctx, name); err != nil {
			return actor{}, fmt.Errorf("resuming %s: %s", name, reason(err))
		}
		if a, err = c.one(ctx, name); err != nil {
			return actor{}, err
		}
	}
	if a.state == stateCrashed {
		return actor{}, fmt.Errorf("%s has crashed (%s); doze revert %s rolls it back to its last snapshot, losing later changes", name, a.crash, name)
	}
	return a, nil
}

func (c *commands) exec(ctx context.Context, name string, env, command []string) error {
	a, err := c.started(ctx, name)
	if err != nil {
		return err
	}
	if a.state != stateRunning {
		return fmt.Errorf("%s is %s, so nothing can run in it now", name, a.state)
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
	p, err := c.provider.Exec(life, a, env, command, os.Stdin, c.out, c.errOut)
	if err != nil {
		return err
	}
	var last time.Time
	for {
		select {
		case err := <-p.done:
			return err
		case sig := <-signals:
			// Ctrl-C interrupts the command. A second one within a second, or
			// being told to stop, ends it.
			name, stop := "INT", false
			if sig != os.Interrupt || time.Since(last) < time.Second {
				name, stop = "KILL", true
			}
			last = time.Now()
			if err := p.signal(name); err != nil {
				fmt.Fprintln(c.errOut, "\ndoze: could not signal the command, so it may still be running:", err)
				stop = true
			}
			if stop {
				hangUp()
				<-p.done
				return exitCode(130)
			}
		}
	}
}

var interactive = map[string]bool{"sh": true, "ash": true, "bash": true, "dash": true, "zsh": true}

// parseExec allows doze's flags before the actor's name and right after it.
// Everything from the command on belongs to the command.
func parseExec(fs *flag.FlagSet, args []string) ([]string, error) {
	fs.SetInterspersed(false)
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	rest := fs.Args()
	if len(rest) < 2 {
		return rest, nil
	}
	name, command := rest[0], rest[1:]
	if command[0] == "--" {
		command = command[1:]
	} else if strings.HasPrefix(command[0], "-") {
		if err := fs.Parse(command); err != nil {
			return nil, err
		}
		command = fs.Args()
	}
	return append([]string{name}, command...), nil
}
