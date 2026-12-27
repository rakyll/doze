package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"path"
	"strconv"
	"strings"
	"syscall"
	"time"

	flag "github.com/spf13/pflag"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"golang.org/x/term"
	"k8s.io/client-go/util/exec"
)

// exitCode is returned by a remote command that failed; doze exits with it.
type exitCode int

func (e exitCode) Error() string { return "exit code " + strconv.Itoa(int(e)) }

// inActor returns the command for a worker pod that runs command in an actor.
// The worker runs actors with gVisor's runsc, which can add a process to one, so
// nothing has to be installed in the image.
func inActor(uid, container string, env, command []string) []string {
	dir := "/var/lib/ate/actors/" + uid
	args := []string{dir + "/sandbox-assets/gvisor/runsc", "-root", dir + "/runsc-state", "exec"}
	for _, e := range env {
		args = append(args, "-env", e)
	}
	return append(append(args, container), command...)
}

// signalScript signals every process that carries a tag in its environment,
// which includes children. Process IDs reported by runsc can't be used: they
// don't match the ones inside the container.
const signalScript = `for p in /proc/[0-9]*; do grep -q "$1" $p/environ 2>/dev/null && kill -$2 ${p#/proc/}; done; true`

func (c *commands) exec(ctx context.Context, k *kube, name string, env, command []string) error {
	a, err := c.one(ctx, name)
	if err != nil {
		return err
	}
	p, ok := workerPod(a)
	if !ok {
		hint := ""
		if a.GetStatus().GetState() == ateapipb.ActorState_ACTOR_STATE_SUSPENDED {
			hint = "; run doze resume " + name + " first"
		}
		return fmt.Errorf("%s is %s%s", name, state(a), hint)
	}
	if class := a.GetStatus().GetWorkerAssignment().GetSandboxRuntime().GetSandboxClass(); class != "" && class != "gvisor" {
		return fmt.Errorf("exec only works on gVisor workers, and %s runs on %s", name, class)
	}
	tmpls, err := c.api.Templates(ctx)
	if err != nil {
		return err
	}
	container := "main"
	for _, t := range tmpls {
		if t.GetMetadata().GetName() == a.GetActorTemplate().GetName() && len(t.GetContainers()) > 0 {
			container = t.GetContainers()[0].GetName()
		}
	}
	tty := term.IsTerminal(int(os.Stdin.Fd()))
	if len(command) == 0 {
		command = []string{"sh"}
	}
	if tty && len(command) == 1 && interactive[path.Base(command[0])] {
		command = append(command, "-i") // without a terminal of its own, it needs telling
	}

	uid, tag := a.GetMetadata().GetUid(), "DOZE_EXEC="+rand.Text()
	signals := make(chan os.Signal, 4)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
	defer signal.Stop(signals)
	// Ctrl-C cancels ctx, which would only disconnect and leave the command
	// running, so the command gets a context of its own.
	life, hangUp := context.WithCancel(context.Background())
	defer hangUp()
	done := make(chan error, 1)
	go func() {
		done <- k.exec(life, p, inActor(uid, container, append(env, tag), command), os.Stdin, c.out, c.errOut)
	}()

	send := func(sig string) error {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		var said bytes.Buffer
		err := k.exec(ctx, p, inActor(uid, container, nil, []string{"sh", "-c", signalScript, "sh", tag, sig}), nil, &said, &said)
		if err != nil && said.Len() > 0 {
			err = fmt.Errorf("%w: %s", err, bytes.TrimSpace(said.Bytes()))
		}
		return err
	}
	var last time.Time
	for {
		select {
		case err := <-done:
			var exit exec.CodeExitError
			if errors.As(err, &exit) {
				return exitCode(exit.Code)
			}
			return err
		case sig := <-signals:
			// Ctrl-C interrupts the command. A second one within a second, or
			// being told to stop, ends it.
			name, stop := "INT", false
			if sig != os.Interrupt || time.Since(last) < time.Second {
				name, stop = "KILL", true
			}
			last = time.Now()
			if err := send(name); err != nil {
				fmt.Fprintln(c.errOut, "\ndoze: could not signal the command, so it may still be running:", err)
				stop = true
			}
			if stop {
				hangUp()
				<-done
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
