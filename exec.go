package main

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path"
	"regexp"
	"strconv"
	"syscall"
	"time"

	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"golang.org/x/term"
)

// exitCode is returned by a remote command that failed; doze exits with it.
type exitCode int

func (e exitCode) Error() string { return "exit code " + strconv.Itoa(int(e)) }

// execArgs builds the kubectl arguments that run command in an actor. The worker
// runs actors with gVisor's runsc, which can add a process to one, so nothing has
// to be installed in the image.
//
// Never add kubectl's -t here: handing runsc exec a terminal kills the sandbox,
// and with it the actor (seen with gVisor release-20261207.3).
func execArgs(p pod, uid, container, tag string, command []string) []string {
	dir := "/var/lib/ate/actors/" + uid
	args := []string{"exec", "-i", "-n", p.namespace, p.name, "--",
		dir + "/sandbox-assets/gvisor/runsc", "-root", dir + "/runsc-state", "exec"}
	if tag != "" {
		args = append(args, "-env", tag)
	}
	return append(append(args, container), command...)
}

// signalScript signals every process that carries a tag in its environment,
// which includes children. Process IDs reported by runsc can't be used: they
// don't match the ones inside the container.
const signalScript = `for p in /proc/[0-9]*; do grep -q "$1" $p/environ 2>/dev/null && kill -$2 ${p#/proc/}; done; true`

func (c *commands) exec(ctx context.Context, kubeContext, name string, command []string) error {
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
	run := kubectl(context.Background(), kubeContext, execArgs(p, uid, container, tag, command)...)
	// Keep the terminal's Ctrl-C away from kubectl, which would only disconnect
	// and leave the command running. Not reading the terminal directly matters
	// too: a process group in the background isn't allowed to.
	run.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	stdin, err := run.StdinPipe()
	if err != nil {
		return err
	}
	stderr := &exitFilter{w: c.errOut}
	run.Stdout, run.Stderr = c.out, stderr
	signals := make(chan os.Signal, 4)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
	defer signal.Stop(signals)
	if err := run.Start(); err != nil {
		return err
	}
	go func() {
		io.Copy(stdin, os.Stdin)
		stdin.Close()
	}()
	done := make(chan error, 1)
	go func() { done <- run.Wait() }()

	send := func(sig string) error {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err := kubectlOutput(ctx, kubeContext, execArgs(p, uid, container, "", []string{"sh", "-c", signalScript, "sh", tag, sig})...)
		return err
	}
	var last time.Time
	for {
		select {
		case err := <-done:
			var exit *exec.ExitError
			if errors.As(err, &exit) && exit.ExitCode() > 0 {
				stderr.finish(exit.ExitCode())
				return exitCode(exit.ExitCode())
			}
			stderr.finish(0)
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
				syscall.Kill(-run.Process.Pid, syscall.SIGKILL)
				<-done
				return exitCode(130)
			}
		}
	}
}

var interactive = map[string]bool{"sh": true, "ash": true, "bash": true, "dash": true, "zsh": true}

var kubectlExit = regexp.MustCompile(`command terminated with exit code (\d+)\n$`)

// exitFilter drops the line kubectl adds to stderr when a command fails.
type exitFilter struct {
	w    io.Writer
	held []byte
}

func (f *exitFilter) Write(b []byte) (int, error) {
	out := append(f.held, b...)
	f.held = nil
	if i := kubectlExit.FindIndex(out); i != nil {
		out, f.held = out[:i[0]], append([]byte(nil), out[i[0]:]...)
	}
	if _, err := f.w.Write(out); err != nil {
		return 0, err
	}
	return len(b), nil
}

func (f *exitFilter) finish(code int) {
	if m := kubectlExit.FindSubmatch(f.held); m != nil && string(m[1]) != strconv.Itoa(code) {
		f.w.Write(f.held) // the command's own words
	}
}
