package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"regexp"
	"slices"
	"strings"
	"time"

	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Workers write their actors' output to their own pod logs, one JSON record per
// line, labeled with the actor's UID. An actor's output is therefore spread over
// every worker it has run on.

type pod struct{ namespace, name string }

// podLogs streams a worker pod's log with kubectl's timestamps.
type podLogs func(ctx context.Context, p pod, since time.Time, follow bool) (io.ReadCloser, error)

func kubectlLogs(kubeContext string) podLogs {
	return func(ctx context.Context, p pod, since time.Time, follow bool) (io.ReadCloser, error) {
		cmd := kubectl(ctx, kubeContext, "logs", "-n", p.namespace, p.name, "--timestamps",
			"--since-time="+since.UTC().Format(time.RFC3339), fmt.Sprintf("--follow=%t", follow))
		var stderr strings.Builder
		cmd.Stderr = &stderr
		out, err := cmd.StdoutPipe()
		if err != nil {
			return nil, err
		}
		if err := cmd.Start(); err != nil {
			return nil, err
		}
		return &process{out, func() error {
			if err := cmd.Wait(); err != nil && ctx.Err() == nil {
				return fmt.Errorf("reading the log of worker %s: %s", p.name, strings.TrimSpace(stderr.String()))
			}
			return nil
		}}, nil
	}
}

type process struct {
	io.Reader
	wait func() error
}

func (p *process) Close() error { return p.wait() }

type logLine struct {
	at   time.Time
	text string // includes the newline, unless the line continues in the next record
	note bool   // from Substrate, not from the program
}

// logReader picks one actor's lines out of a worker's log. It keeps its place,
// so a stream can be reopened without repeating lines.
type logReader struct {
	uid  string
	last time.Time
	boot bool // inside what the sandbox prints while starting the program
}

var sandboxLine = regexp.MustCompile(`^[IWEF]\d{4} \d\d:\d\d:\d\d\.\d+ +\d+ \w+\.go:\d+\] `)

func (r *logReader) read(in io.Reader, emit func(logLine)) error {
	lines := bufio.NewReader(in)
	for {
		raw, err := lines.ReadString('\n')
		if stamp, record, ok := strings.Cut(raw, " "); ok && strings.HasSuffix(raw, "\n") {
			if at, terr := time.Parse(time.RFC3339Nano, stamp); terr == nil && at.After(r.last) {
				r.last = at
				if l, ok := r.parse(record); ok {
					l.at = at
					emit(l)
				}
			}
		}
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

func (r *logReader) parse(record string) (l logLine, ok bool) {
	if !strings.Contains(record, r.uid) { // cheap: most lines are about something else
		return l, false
	}
	var fields map[string]json.RawMessage
	var labels map[string]any
	if json.Unmarshal([]byte(record), &fields) != nil || json.Unmarshal(fields["labels"], &labels) != nil || labels["ate.actor.uid"] != r.uid {
		return l, false
	}
	if fields["ate.actor.exited_container.name"] != nil {
		code := "an unknown code"
		if c := fields["process.exit.code"]; c != nil {
			code = "code " + string(c)
		}
		return logLine{text: "[program exited with " + code + "]\n", note: true}, true
	}
	container, _ := labels["ate.actor.container.name"].(string)
	if container == "" || container == "_sandbox" {
		return l, false
	}
	end := "\n"
	if fields["ate.log.partial"] != nil {
		end = ""
	}
	delete(fields, "labels")
	delete(fields, "ate.log.partial")
	delete(fields, "log.iostream")
	var message string
	if len(fields) == 2 && fields["time"] != nil && json.Unmarshal(fields["message"], &message) == nil {
		if sandboxLine.MatchString(message) {
			banner := strings.Contains(message, "* gVisor *")
			exiting := strings.Contains(message, "] Exiting with status")
			noise := r.boot || banner
			r.boot = noise && !exiting
			if noise {
				return l, false
			}
		}
		return logLine{text: message + end}, true
	}
	// The program wrote JSON itself, so show it as JSON.
	b, _ := json.Marshal(fields)
	return logLine{text: string(b) + end}, true
}

func (c *commands) printLine(l logLine) {
	if l.note {
		io.WriteString(c.errOut, l.text)
	} else {
		io.WriteString(c.out, l.text)
	}
}

func (c *commands) one(ctx context.Context, name string) (*ateapipb.Actor, error) {
	a, err := c.api.Get(ctx, name)
	if status.Code(err) == codes.NotFound {
		return nil, fmt.Errorf("no actor named %q in %s", name, c.atespace)
	}
	return a, err
}

func workerPod(a *ateapipb.Actor) (pod, bool) {
	w := a.GetStatus().GetWorkerAssignment()
	return pod{w.GetWorkerNamespace(), w.GetWorkerPod()}, a.GetStatus().GetState() == ateapipb.ActorState_ACTOR_STATE_RUNNING && w.GetWorkerPod() != ""
}

func (c *commands) logs(ctx context.Context, name string, follow bool, tail int) error {
	a, err := c.one(ctx, name)
	if err != nil {
		return err
	}
	workers, err := c.api.Workers(ctx)
	if err != nil {
		return err
	}
	uid, created := a.GetMetadata().GetUid(), a.GetMetadata().GetCreateTime().AsTime()
	readers := map[pod]*logReader{}
	for _, w := range workers {
		readers[pod{w.GetWorkerNamespace(), w.GetWorkerPod()}] = &logReader{uid: uid}
	}

	// What there is so far, from every worker.
	var g errgroup.Group
	g.SetLimit(8)
	found := make(chan []logLine, len(readers))
	for p, r := range readers {
		g.Go(func() error {
			var lines []logLine
			in, err := c.podLogs(ctx, p, created, false)
			if err == nil {
				err = r.read(in, func(l logLine) { lines = append(lines, l) })
				if cerr := in.Close(); err == nil {
					err = cerr
				}
			}
			found <- lines
			if err != nil && ctx.Err() == nil {
				fmt.Fprintln(c.errOut, "doze:", err) // a worker may be gone; show the rest
			}
			return nil
		})
	}
	g.Wait()
	close(found)
	var all []logLine
	for lines := range found {
		all = append(all, lines...)
	}
	slices.SortStableFunc(all, func(a, b logLine) int { return a.at.Compare(b.at) })
	if tail >= 0 {
		all = all[max(0, len(all)-tail):]
	}
	for _, l := range all {
		c.printLine(l)
	}
	if !follow {
		return ctx.Err()
	}

	// Then follow the actor from worker to worker.
	for ctx.Err() == nil {
		a, err := c.api.Get(ctx, name)
		if status.Code(err) == codes.NotFound || (err == nil && a.GetMetadata().GetUid() != uid) {
			fmt.Fprintln(c.errOut, "[actor deleted]")
			return nil
		}
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			return err
		}
		p, ok := workerPod(a)
		if !ok {
			sleep(ctx, time.Second)
			continue
		}
		r := readers[p]
		if r == nil {
			r = &logReader{uid: uid}
			readers[p] = r
		}
		if err := c.followOn(ctx, name, p, r, created); err != nil && ctx.Err() == nil {
			return err
		}
	}
	return nil // Ctrl-C is how following ends
}

// followOn streams one worker's log until the actor is no longer running there.
func (c *commands) followOn(ctx context.Context, name string, p pod, r *logReader, created time.Time) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	since := r.last
	if since.IsZero() {
		since = created
	}
	in, err := c.podLogs(ctx, p, since, true)
	if err != nil {
		return err
	}
	go func() {
		for ctx.Err() == nil {
			sleep(ctx, time.Second)
			a, err := c.api.Get(ctx, name)
			if now, ok := workerPod(a); status.Code(err) == codes.NotFound || (err == nil && (!ok || now != p)) {
				sleep(ctx, time.Second) // let its last lines arrive
				cancel()
			}
		}
	}()
	err = r.read(in, c.printLine)
	if cerr := in.Close(); cerr != nil {
		return cerr
	}
	if ctx.Err() != nil {
		return nil
	}
	return err
}

func sleep(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}
