// Package vercel runs actors on Vercel Sandbox.
package vercel

import (
	"bufio"
	"cmp"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/rakyll/doze/internal/provider"
)

// Provider runs actors as persistent Vercel sandboxes:
// https://vercel.com/docs/sandbox. Their names are unique in a project, so an
// actor's name and atespace are in the sandbox's name.
//
// A sandbox has sessions: one ends with every pause, which saves the files, and
// another starts with every resume. Vercel Sandbox doesn't run an image's own program,
// so doze starts the actor's when a session does.
type Provider struct {
	provider.API
	team, project, prefix string
	log                   io.Writer
	poll                  time.Duration
}

const (
	// vercelLife is how long a session runs before Vercel Sandbox ends it. It is the
	// most that every plan allows.
	life     = 45 * time.Minute
	registry = "vcr.vercel.com"
	// vercelProgram is the variable that has an actor's command, for a shell.
	programVar = "DOZE_PROGRAM"
)

func New(atespace string, log io.Writer) (*Provider, error) {
	token, team, project := os.Getenv("VERCEL_TOKEN"), os.Getenv("VERCEL_TEAM_ID"), os.Getenv("VERCEL_PROJECT_ID")
	if token == "" || team == "" || project == "" {
		return nil, errors.New("Vercel Sandbox needs VERCEL_TOKEN, VERCEL_TEAM_ID and VERCEL_PROJECT_ID to be set; tokens are at https://vercel.com/account/settings/tokens")
	}
	prefix, err := provider.ActorPrefix(atespace)
	if err != nil {
		return nil, err
	}
	base := strings.TrimRight(cmp.Or(os.Getenv("VERCEL_API_URL"), "https://api.vercel.com"), "/")
	return &Provider{
		API:  provider.NewAPI("Vercel Sandbox", base, "Authorization", "Bearer "+token),
		team: team, project: project, prefix: prefix, log: log, poll: 2 * time.Second}, nil
}

func (v *Provider) Name() string { return "Vercel Sandbox" }

type sandbox struct {
	Name     string `json:"name"`
	Status   string `json:"status"`
	Session  string `json:"currentSessionId"`
	Image    string `json:"image"`
	CPUs     int64  `json:"vcpus"`
	MemoryMB int64  `json:"memory"`
	Created  int64  `json:"createdAt"` // milliseconds
}

func (s sandbox) actor() provider.Actor {
	atespace, name, _ := provider.SplitActorName(s.Name)
	st := provider.ActorState(s.Status)
	if s.Status == "stopped" {
		st = provider.StatePaused
	}
	image, _, _ := strings.Cut(s.Image, "@")
	return provider.Actor{Atespace: atespace, Name: name, State: st, Image: image,
		CPUMilli: s.CPUs * 1000, MemBytes: s.MemoryMB << 20, Created: time.UnixMilli(s.Created), Native: s}
}

func (v *Provider) sandbox(name string, q url.Values) string {
	q.Set("teamId", v.team)
	q.Set("projectId", v.project)
	return "/v2/sandboxes/" + url.PathEscape(v.prefix+name) + "?" + q.Encode()
}

func (v *Provider) session(id, rest string) string {
	return "/v2/sandboxes/sessions/" + url.PathEscape(id) + rest + "?" + url.Values{"teamId": {v.team}}.Encode()
}

func (v *Provider) List(ctx context.Context) ([]provider.Actor, error) { return v.list(ctx, v.prefix) }

func (v *Provider) ListAll(ctx context.Context) ([]provider.Actor, error) {
	return v.list(ctx, provider.NamePrefix)
}

func (v *Provider) list(ctx context.Context, prefix string) (out []provider.Actor, err error) {
	q := url.Values{"teamId": {v.team}, "project": {v.project}, "limit": {"50"}, "sortBy": {"name"}, "namePrefix": {prefix}}
	for {
		var page struct {
			Sandboxes  []sandbox
			Pagination struct{ Next string }
		}
		if _, err := v.Call(ctx, "GET", "/v2/sandboxes?"+q.Encode(), nil, &page); err != nil {
			return nil, err
		}
		for _, s := range page.Sandboxes {
			if _, _, ok := provider.SplitActorName(s.Name); ok && strings.HasPrefix(s.Name, prefix) {
				out = append(out, s.actor())
			}
		}
		if page.Pagination.Next == "" {
			return out, nil
		}
		q.Set("cursor", page.Pagination.Next)
	}
}

func (v *Provider) get(ctx context.Context, name string) (sandbox, error) {
	var got struct{ Sandbox sandbox }
	_, err := v.Call(ctx, "GET", v.sandbox(name, url.Values{}), nil, &got)
	if provider.HasStatus(err, http.StatusNotFound) {
		err = provider.ErrNotFound
	}
	return got.Sandbox, err
}

func (v *Provider) Get(ctx context.Context, name string) (provider.Actor, error) {
	s, err := v.get(ctx, name)
	if err != nil {
		return provider.Actor{}, err
	}
	return s.actor(), nil
}

// size rounds up to what can be asked for. Vercel Sandbox has 1 CPU or an even number, and 2 GiB of memory for each.
func size(cpu, mem int64) (int64, int64) {
	cpus := max(provider.RoundUp(cpu, 1000)/1000, provider.RoundUp(mem, 2<<30)/(2<<30))
	if cpus > 1 {
		cpus = provider.RoundUp(cpus, 2)
	}
	if cpus*1000 == cpu {
		return cpu, mem // any extra memory is not worth a message
	}
	return cpus * 1000, cpus * 2 << 30
}

// network returns the policy for a new sandbox.
func network(n provider.Network) map[string]any {
	switch {
	case n.Any:
		return map[string]any{"mode": "allow-all"}
	case len(n.Hosts) > 0:
		return map[string]any{"mode": "custom", "allowedDomains": n.Hosts}
	}
	return map[string]any{"mode": "deny-all"}
}

func (v *Provider) Prepare(ctx context.Context, s provider.Spec) (create func(context.Context, string) error, idle bool, err error) {
	if host, _, more := strings.Cut(s.Image, "/"); more && strings.ContainsAny(host, ".:") && host != registry {
		return nil, false, fmt.Errorf("Vercel Sandbox only runs images from its own registry, %s, and %s is elsewhere; push it there first: https://vercel.com/docs/sandbox/concepts/images", registry, s.Image)
	}
	cpu, _, err := s.Fit(v.log, "Vercel Sandbox", "rootfs", size)
	if err != nil {
		return nil, false, err
	}
	cpus := cpu / 1000
	if len(s.Command) == 0 {
		fmt.Fprintf(v.log, "Vercel Sandbox doesn't run an image's own program, so the actor will sit idle when resumed. Get in with doze exec, or run something with: doze create %s -- <command>\n", s.Image)
	}
	return func(ctx context.Context, name string) error {
		in := map[string]any{
			"projectId":          v.project,
			"name":               v.prefix + name,
			"image":              s.Image,
			"resources":          map[string]any{"vcpus": cpus, "memory": cpus * 2048},
			"timeout":            life.Milliseconds(),
			"persistent":         true,
			"networkPolicy":      network(s.Network),
			"snapshotExpiration": 0, // or Vercel Sandbox deletes the files after a while
		}
		if len(s.Command) > 0 {
			in["env"] = map[string]string{programVar: provider.ShellQuote(s.Command)}
		}
		// A name that is taken may be reported in more than one way.
		if _, err := v.get(ctx, name); err == nil {
			return errors.New("already exists")
		} else if !errors.Is(err, provider.ErrNotFound) {
			return err
		}
		var made struct{ Sandbox sandbox }
		if _, err := v.Call(ctx, "POST", "/v4/sandboxes?"+url.Values{"teamId": {v.team}}.Encode(), in, &made); err != nil {
			return err
		}
		// Vercel Sandbox can't make a sandbox that is stopped.
		if err := v.Pause(ctx, name); err != nil {
			return fmt.Errorf("was created, but could not be paused, so it may be running: %w", err)
		}
		return nil
	}, false, nil
}

// settled returns a sandbox once it isn't between two states.
func (v *Provider) settled(ctx context.Context, name string) (s sandbox, err error) {
	err = provider.Poll(ctx, v.poll, 3*time.Minute, func() (bool, error) {
		if s, err = v.get(ctx, name); err != nil {
			return errors.Is(err, provider.ErrNotFound), err
		}
		if s.Status == "stopping" {
			return false, errors.New("is still stopping")
		}
		return true, nil
	})
	return s, err
}

func (v *Provider) Resume(ctx context.Context, name string) error {
	if _, err := v.settled(ctx, name); err != nil {
		return err
	}
	var got struct {
		Resumed bool
		Sandbox sandbox
	}
	if _, err := v.Call(ctx, "GET", v.sandbox(name, url.Values{"resume": {"true"}}), nil, &got); err != nil {
		return err
	}
	if !got.Resumed { // it was running, and so is its program
		return nil
	}
	_, err := v.Call(ctx, "POST", v.session(got.Sandbox.Session, "/cmd"), map[string]any{
		"command": "sh", "args": []string{"-c", `[ -z "$` + programVar + `" ] || eval "exec $` + programVar + `"`}}, nil)
	if err != nil {
		return fmt.Errorf("is running, but its program could not be started: %w", err)
	}
	return nil
}

func (v *Provider) Pause(ctx context.Context, name string) error {
	s, err := v.settled(ctx, name)
	if err != nil || s.Status == "stopped" {
		return err
	}
	if _, err := v.Call(ctx, "POST", v.session(s.Session, "/stop"), nil, nil); err != nil {
		return err
	}
	if s, err = v.settled(ctx, name); err == nil && s.Status != "stopped" {
		err = fmt.Errorf("is %s again after Vercel Sandbox stopped it", s.Status)
	}
	return err
}

func (v *Provider) Delete(ctx context.Context, name string) error {
	_, err := v.Call(ctx, "DELETE", v.sandbox(name, url.Values{"deleteOrphanSnapshots": {"true"}}), nil, nil)
	if provider.HasStatus(err, http.StatusNotFound) {
		return nil
	}
	return err
}

func (v *Provider) Exec(ctx context.Context, a provider.Actor, env, command []string, stdin io.Reader, out, errOut io.Writer) (*provider.Process, error) {
	session, mark := a.Native.(sandbox).Session, "DOZE_EXEC="+rand.Text()
	done := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		go v.keepAwake(ctx, session)
		done <- v.start(ctx, session, append(slices.Clone(env), mark), command, stdin, out, errOut)
	}()
	// Vercel's own call leaves out children.
	return &provider.Process{Done: done, Signal: provider.Signaler(mark, func(ctx context.Context, command []string, out io.Writer) error {
		return v.start(ctx, session, nil, command, nil, out, out)
	})}, nil
}

// keepAwake stops Vercel Sandbox from ending a session under a command that takes long.
// A plan's own limit still applies, so failing is fine.
func (v *Provider) keepAwake(ctx context.Context, session string) {
	const every = 10 * time.Minute
	for {
		if provider.Sleep(ctx, every); ctx.Err() != nil {
			return
		}
		v.Call(ctx, "POST", v.session(session, "/extend-timeout"), map[string]any{"duration": every.Milliseconds()}, nil)
	}
}

// start runs a command until it ends. The response is a line of JSON for the
// start, for each piece of output, and for the end.
func (v *Provider) start(ctx context.Context, session string, env, command []string, stdin io.Reader, out, errOut io.Writer) error {
	b, err := json.Marshal(map[string]any{"command": command[0], "args": command[1:], "env": provider.EnvMap(env),
		"wait": true, "logs": true, "attachStdin": stdin != nil})
	if err != nil {
		return err
	}
	r, err := v.Open(ctx, "POST", v.session(session, "/cmd"), "application/json", strings.NewReader(string(b)))
	if err != nil {
		return err
	}
	defer r.Body.Close()
	in, started := json.NewDecoder(bufio.NewReader(r.Body)), false
	for {
		var m struct {
			Command *struct {
				ID       string
				ExitCode *int
			}
			Stream string
			Data   json.RawMessage
		}
		if err := in.Decode(&m); err != nil {
			return fmt.Errorf("lost the connection to the command, which may still be running: %w", err)
		}
		if c := m.Command; c != nil {
			switch {
			case c.ExitCode != nil && *c.ExitCode != 0:
				return provider.ExitCode(*c.ExitCode)
			case c.ExitCode != nil:
				return nil
			case !started && stdin != nil:
				go provider.Feed(ctx, stdin, errOut, func(data []byte, end bool) error {
					input := map[string]any{"data": data}
					if end {
						input = map[string]any{"close": true}
					}
					_, err := v.Call(ctx, "POST", v.session(session, "/cmd/"+url.PathEscape(c.ID)+"/stdin"), input, nil)
					return err
				})
			}
			started = true
			continue
		}
		if m.Stream == "error" {
			return errors.New("Vercel Sandbox: " + provider.Plain(m.Data))
		}
		var s string
		if err := json.Unmarshal(m.Data, &s); err != nil {
			return err
		}
		w := out
		if m.Stream == "stderr" {
			w = errOut
		}
		if _, err := io.WriteString(w, s); err != nil {
			return err
		}
	}
}
