// Package e2b runs actors on E2B.
package e2b

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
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

// Provider runs actors as E2B sandboxes: https://e2b.dev/docs/api-reference.
//
// E2B has no names for sandboxes, so doze keeps them in metadata, together with
// the atespace. Sandboxes without that metadata aren't doze's and are left alone.
type Provider struct {
	provider.API
	domain, sandboxURL string
	atespace           string
	log                io.Writer
	poll               time.Duration
}

const (
	spaceKey   = "doze-atespace"
	nameKey    = "doze-name"
	imageKey   = "doze-image"
	createdKey = "doze-created" // startedAt can change with a resume
	// e2bLife is how long a sandbox runs before E2B pauses it. It is the most
	// that every plan allows.
	life = 3600 // seconds
)

// New reads the variables that E2B's own tools use.
func New(atespace string, log io.Writer) (*Provider, error) {
	key := os.Getenv("E2B_API_KEY")
	if key == "" {
		return nil, errors.New("E2B needs E2B_API_KEY to be set; keys are at https://e2b.dev/dashboard")
	}
	domain := cmp.Or(os.Getenv("E2B_DOMAIN"), "e2b.app")
	return &Provider{
		API:    provider.NewAPI("E2B", strings.TrimRight(cmp.Or(os.Getenv("E2B_API_URL"), "https://api."+domain), "/"), "X-Api-Key", key),
		domain: domain, sandboxURL: strings.TrimRight(os.Getenv("E2B_SANDBOX_URL"), "/"), atespace: atespace, log: log, poll: 2 * time.Second}, nil
}

func (e *Provider) Name() string { return "E2B" }

type sandbox struct {
	ID       string            `json:"sandboxID"`
	State    string            `json:"state"`
	CPU      int64             `json:"cpuCount"`
	MemoryMB int64             `json:"memoryMB"`
	Metadata map[string]string `json:"metadata"`
	Token    string            `json:"envdAccessToken"`
	Domain   string            `json:"domain"`
}

func (s sandbox) actor() provider.Actor {
	created, _ := time.Parse(time.RFC3339, s.Metadata[createdKey])
	st := provider.ActorState(s.State)
	if s.State == "paused" {
		st = provider.StatePaused
	}
	return provider.Actor{Atespace: s.Metadata[spaceKey], Name: s.Metadata[nameKey], State: st, Image: s.Metadata[imageKey],
		CPUMilli: s.CPU * 1000, MemBytes: s.MemoryMB << 20, Created: created, Native: s}
}

// sandboxes returns an atespace's, or only those called name. Without an
// atespace, it returns doze's in all of them.
func (e *Provider) sandboxes(ctx context.Context, atespace, name string) (out []sandbox, err error) {
	filter := url.Values{}
	if atespace != "" {
		filter.Set(spaceKey, atespace)
	}
	if name != "" {
		filter.Set(nameKey, name)
	}
	q := url.Values{"state": {"running,paused"}, "limit": {"100"}}
	if len(filter) > 0 {
		q.Set("metadata", filter.Encode())
	}
	for {
		var page []sandbox
		h, err := e.Call(ctx, "GET", "/v2/sandboxes?"+q.Encode(), nil, &page)
		if err != nil {
			return nil, err
		}
		// Checked again here, because delete acts on what this returns.
		for _, s := range page {
			n, in := s.Metadata[nameKey], s.Metadata[spaceKey]
			if n != "" && in != "" && (atespace == "" || in == atespace) && (name == "" || n == name) {
				out = append(out, s)
			}
		}
		next := h.Get("X-Next-Token")
		if next == "" {
			return out, nil
		}
		q.Set("nextToken", next)
	}
}

func (e *Provider) find(ctx context.Context, name string) (sandbox, error) {
	all, err := e.sandboxes(ctx, e.atespace, name)
	if err != nil {
		return sandbox{}, err
	}
	switch len(all) {
	case 0:
		return sandbox{}, provider.ErrNotFound
	case 1:
		return all[0], nil
	}
	return sandbox{}, fmt.Errorf("%d E2B sandboxes have this name; delete all but one at https://e2b.dev/dashboard", len(all))
}

func (e *Provider) List(ctx context.Context) ([]provider.Actor, error) {
	return e.list(ctx, e.atespace)
}

func (e *Provider) ListAll(ctx context.Context) ([]provider.Actor, error) { return e.list(ctx, "") }

func (e *Provider) list(ctx context.Context, atespace string) (out []provider.Actor, err error) {
	all, err := e.sandboxes(ctx, atespace, "")
	for _, s := range all {
		out = append(out, s.actor())
	}
	return out, err
}

func (e *Provider) Get(ctx context.Context, name string) (provider.Actor, error) {
	s, err := e.find(ctx, name)
	if err != nil {
		return provider.Actor{}, err
	}
	return s.actor(), nil
}

type step struct {
	Type string   `json:"type"`
	Args []string `json:"args"`
}

type build struct {
	FromImage string `json:"fromImage"`
	Steps     []step `json:"steps"`
	StartCmd  string `json:"startCmd,omitempty"`
	ReadyCmd  string `json:"readyCmd,omitempty"`
}

// size rounds up to what can be asked for. E2B has whole CPUs and mebibytes.
func size(cpu, mem int64) (int64, int64) {
	return provider.RoundUp(cpu, 1000), max(provider.RoundUp(mem, 1<<20), 128<<20)
}

func (e *Provider) Prepare(ctx context.Context, s provider.Spec) (create func(context.Context, string) error, idle bool, err error) {
	cpu, mem, err := s.Fit(e.log, "E2B", "memory", size)
	if err != nil {
		return nil, false, err
	}
	image, err := provider.Pin(ctx, s.Image)
	if err != nil {
		return nil, false, err
	}
	build, idle, err := templateFor(ctx, image, s.Command)
	if err != nil {
		return nil, false, err
	}
	template, err := e.ensureTemplate(ctx, build, cpu/1000, mem>>20)
	if err != nil {
		return nil, false, err
	}
	label, _, _ := strings.Cut(image, "@")
	return func(ctx context.Context, name string) error { return e.create(ctx, name, template, label, s.Network) }, idle, nil
}

// templateFor makes sandboxes behave like containers of the image, which E2B
// doesn't do by itself. The program starts while the template is built, and
// sandboxes start from a snapshot of it running.
func templateFor(ctx context.Context, image string, command []string) (b build, idle bool, err error) {
	c, err := provider.ImageConfig(ctx, image)
	if err != nil {
		return b, false, fmt.Errorf("reading image %s: %w", image, err)
	}
	b.FromImage = image
	b.Steps = append(b.Steps, step{"RUN", []string{"mkdir -p /workspace && chmod 777 /workspace", "root"}})
	for _, v := range c.Env {
		name, value, _ := strings.Cut(v, "=")
		b.Steps = append(b.Steps, step{"ENV", []string{name, value}})
	}
	b.Steps = append(b.Steps, step{"USER", []string{cmp.Or(c.User, "root")}}, step{"WORKDIR", []string{cmp.Or(c.WorkingDir, "/")}})
	if len(command) == 0 {
		command = append(slices.Clone(c.Entrypoint), c.Cmd...)
		if len(command) == 0 || provider.OnlyShell(command) {
			return b, true, nil
		}
	}
	// There is no telling when an arbitrary program is ready.
	b.StartCmd, b.ReadyCmd = provider.ShellQuote(command), "sleep 5"
	return b, false, nil
}

// ensureTemplate returns the ID of a template named by a hash of its content, so
// that actors with the same settings share one.
func (e *Provider) ensureTemplate(ctx context.Context, b build, cpu, memoryMB int64) (string, error) {
	content, err := json.Marshal([]any{b, cpu, memoryMB})
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(content)
	name := "doze-" + hex.EncodeToString(sum[:8])

	var t struct {
		TemplateID string
		BuildID    string
		Builds     []struct{ Status string }
	}
	_, err = e.Call(ctx, "GET", "/templates/aliases/"+name, nil, &t)
	if err == nil {
		// A template exists from when its build is requested, so one that was
		// interrupted or failed has to be built again.
		if _, err = e.Call(ctx, "GET", "/templates/"+url.PathEscape(t.TemplateID), nil, &t); err != nil {
			return "", err
		}
		for _, b := range t.Builds {
			if b.Status == "ready" {
				return t.TemplateID, nil
			}
		}
	} else if !provider.HasStatus(err, http.StatusNotFound) {
		return "", err
	}

	fmt.Fprintf(e.log, "Building an E2B template from %s. Only the first create with these settings needs this.\n", b.FromImage)
	if _, err := e.Call(ctx, "POST", "/v3/templates", map[string]any{"name": name, "cpuCount": cpu, "memoryMB": memoryMB}, &t); err != nil {
		return "", err
	}
	id, build := url.PathEscape(t.TemplateID), url.PathEscape(t.BuildID)
	if _, err := e.Call(ctx, "POST", "/v2/templates/"+id+"/builds/"+build, b, nil); err != nil {
		return "", err
	}
	err = provider.Poll(ctx, e.poll, 20*time.Minute, func() (bool, error) {
		var st struct {
			Status string
			Reason struct{ Message string }
		}
		if _, err := e.Call(ctx, "GET", "/templates/"+id+"/builds/"+build+"/status", nil, &st); err != nil {
			return false, err
		}
		switch st.Status {
		case "ready":
			return true, nil
		case "error":
			return true, errors.New(cmp.Or(st.Reason.Message, "E2B gave no reason"))
		}
		return false, errors.New("still building")
	})
	if err != nil {
		return "", fmt.Errorf("building an E2B template from %s: %w", b.FromImage, err)
	}
	return t.TemplateID, nil
}

// network returns the limits for a new sandbox, which keeps them when it is
// resumed. Its public URLs are always closed; doze's own calls don't need them.
func network(n provider.Network) map[string]any {
	out := map[string]any{"allowPublicTraffic": false}
	if !n.Any {
		out["denyOut"] = []string{"0.0.0.0/0"}
	}
	if len(n.Hosts) > 0 {
		out["allowOut"] = n.Hosts // which wins over denyOut
	}
	return out
}

// create starts a sandbox, since E2B can't make one that is paused, and then
// pauses it.
func (e *Provider) create(ctx context.Context, name, template, image string, n provider.Network) error {
	taken := errors.New("already exists")
	if all, err := e.sandboxes(ctx, e.atespace, name); err != nil {
		return err
	} else if len(all) > 0 {
		return taken
	}
	var s sandbox
	if _, err := e.Call(ctx, "POST", "/v2/sandboxes", map[string]any{
		"templateID": template,
		"network":    network(n),
		"timeout":    life,
		"autoPause":  true, // or E2B deletes it when the time is up
		"metadata":   map[string]string{spaceKey: e.atespace, nameKey: name, imageKey: image, createdKey: time.Now().UTC().Format(time.RFC3339)},
	}, &s); err != nil {
		return err
	}
	// Someone else may have picked the same name meanwhile. Both can end up
	// giving way, but never neither.
	all, err := e.sandboxes(ctx, e.atespace, name)
	if err == nil && slices.ContainsFunc(all, func(other sandbox) bool { return other.ID != s.ID }) {
		err = taken
	}
	if err != nil {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 20*time.Second)
		defer cancel()
		return errors.Join(err, e.kill(ctx, s.ID))
	}
	if err := e.pause(ctx, s.ID); err != nil {
		return fmt.Errorf("was created, but could not be paused, so it is running: %w", err)
	}
	return nil
}

func (e *Provider) Resume(ctx context.Context, name string) error {
	s, err := e.find(ctx, name)
	if err != nil {
		return err
	}
	_, err = e.Call(ctx, "POST", "/v2/sandboxes/"+url.PathEscape(s.ID)+"/connect", map[string]any{"timeout": life}, nil)
	return err
}

func (e *Provider) Pause(ctx context.Context, name string) error {
	s, err := e.find(ctx, name)
	if err != nil {
		return err
	}
	return e.pause(ctx, s.ID)
}

// pause retries while E2B is too busy, which leaves the sandbox running.
func (e *Provider) pause(ctx context.Context, id string) error {
	return provider.Poll(ctx, e.poll, 30*time.Second, func() (bool, error) {
		// Without requireHealthyGuest, E2B may save memory it can't resume.
		_, err := e.Call(ctx, "POST", "/sandboxes/"+url.PathEscape(id)+"/pause", map[string]any{"memory": true, "requireHealthyGuest": true}, nil)
		return !provider.HasStatus(err, http.StatusServiceUnavailable), err
	})
}

func (e *Provider) Delete(ctx context.Context, name string) error {
	s, err := e.find(ctx, name)
	if errors.Is(err, provider.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	return e.kill(ctx, s.ID)
}

func (e *Provider) kill(ctx context.Context, id string) error {
	_, err := e.Call(ctx, "DELETE", "/sandboxes/"+url.PathEscape(id), nil, nil)
	if provider.HasStatus(err, http.StatusNotFound) {
		return nil
	}
	return err
}

// rpc calls the process service of the agent in a sandbox.
func (e *Provider) rpc(ctx context.Context, s sandbox, method, contentType string, body []byte) (*http.Response, error) {
	const port = "49983"
	base := cmp.Or(e.sandboxURL, "https://"+port+"-"+s.ID+"."+cmp.Or(s.Domain, e.domain))
	req, err := http.NewRequestWithContext(ctx, "POST", base+"/process.Process/"+method, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	for k, v := range map[string]string{"Content-Type": contentType, "Connect-Protocol-Version": "1", "Keepalive-Ping-Interval": "50",
		"E2b-Sandbox-Id": s.ID, "E2b-Sandbox-Port": port} {
		req.Header.Set(k, v)
	}
	if s.Token != "" {
		req.Header.Set("X-Access-Token", s.Token)
	}
	r, err := e.Client.Do(req)
	if err != nil {
		return nil, err
	}
	if r.StatusCode != http.StatusOK {
		defer r.Body.Close()
		return nil, provider.Failure("E2B", r)
	}
	return r, nil
}

type selector struct {
	Tag string `json:"tag"`
}

func (e *Provider) Exec(ctx context.Context, a provider.Actor, env, command []string, stdin io.Reader, out, errOut io.Writer) (*provider.Process, error) {
	var s sandbox // only this call returns the token
	if _, err := e.Call(ctx, "GET", "/sandboxes/"+url.PathEscape(a.Native.(sandbox).ID), nil, &s); err != nil {
		return nil, err
	}
	tag := rand.Text()
	mark := "DOZE_EXEC=" + tag
	done := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		go e.keepAwake(ctx, s.ID)
		done <- e.start(ctx, s, tag, append(slices.Clone(env), mark), command, stdin, out, errOut)
	}()
	// E2B's own call has no interrupt, and leaves out children.
	return &provider.Process{Done: done, Signal: provider.Signaler(mark, func(ctx context.Context, command []string, out io.Writer) error {
		return e.start(ctx, s, rand.Text(), nil, command, nil, out, out)
	})}, nil
}

// keepAwake stops E2B from pausing a sandbox under a command that takes long.
// A plan's own limit still applies, so failing is fine.
func (e *Provider) keepAwake(ctx context.Context, id string) {
	for {
		e.Call(ctx, "POST", "/sandboxes/"+url.PathEscape(id)+"/timeout", map[string]any{"timeout": life}, nil)
		if provider.Sleep(ctx, 10*time.Minute); ctx.Err() != nil {
			return
		}
	}
}

// start runs a command until it ends. Messages are JSON in Connect's framing: a
// byte of flags and four of length before each.
func (e *Provider) start(ctx context.Context, s sandbox, tag string, env, command []string, stdin io.Reader, out, errOut io.Writer) error {
	msg, err := json.Marshal(map[string]any{"tag": tag, "stdin": stdin != nil,
		"process": map[string]any{"cmd": command[0], "args": command[1:], "envs": provider.EnvMap(env)}})
	if err != nil {
		return err
	}
	frame := binary.BigEndian.AppendUint32([]byte{0}, uint32(len(msg)))
	r, err := e.rpc(ctx, s, "Start", "application/connect+json", append(frame, msg...))
	if err != nil {
		return err
	}
	defer r.Body.Close()
	in := bufio.NewReader(r.Body)
	for {
		var head [5]byte
		if _, err := io.ReadFull(in, head[:]); err != nil {
			return fmt.Errorf("lost the connection to the command, which may still be running: %w", err)
		}
		body := make([]byte, binary.BigEndian.Uint32(head[1:]))
		if _, err := io.ReadFull(in, body); err != nil {
			return fmt.Errorf("lost the connection to the command, which may still be running: %w", err)
		}
		if head[0]&2 != 0 { // the last message, which only comes first if something failed
			var last struct {
				Error struct{ Code, Message string }
			}
			json.Unmarshal(body, &last)
			return errors.New("E2B: " + cmp.Or(last.Error.Message, last.Error.Code, "the command ended without an exit code"))
		}
		var m struct {
			Event struct {
				Start *struct{}
				Data  struct{ Stdout, Stderr []byte }
				End   *struct {
					ExitCode int
					Exited   bool
					Status   string
					Error    string
				}
			}
		}
		if err := json.Unmarshal(body, &m); err != nil {
			return err
		}
		if m.Event.Start != nil && stdin != nil {
			go provider.Feed(ctx, stdin, errOut, func(data []byte, end bool) error { return e.input(ctx, s, tag, data, end) })
		}
		if _, err := out.Write(m.Event.Data.Stdout); err != nil {
			return err
		}
		if _, err := errOut.Write(m.Event.Data.Stderr); err != nil {
			return err
		}
		if end := m.Event.End; end != nil {
			switch {
			case end.ExitCode > 0:
				return provider.ExitCode(end.ExitCode)
			case !end.Exited: // a signal ended it
				return provider.ExitCode(137)
			}
			return nil
		}
	}
}

// input sends one piece of input to a command.
func (e *Provider) input(ctx context.Context, s sandbox, tag string, data []byte, end bool) error {
	method, msg := "SendInput", map[string]any{"process": selector{tag}, "input": map[string]any{"stdin": data}}
	if end {
		method = "CloseStdin"
		delete(msg, "input")
	}
	b, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	r, err := e.rpc(ctx, s, method, "application/json", b)
	if err != nil {
		return err
	}
	return r.Body.Close()
}
