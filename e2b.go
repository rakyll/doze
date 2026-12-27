package main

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
)

// e2b runs actors as E2B sandboxes: https://e2b.dev/docs/api-reference.
//
// E2B has no names for sandboxes, so doze keeps them in metadata, together with
// the atespace. Sandboxes without that metadata aren't doze's and are left alone.
type e2b struct {
	key, api, domain, sandboxURL string
	atespace                     string
	log                          io.Writer
	http                         *http.Client
	poll                         time.Duration
}

const (
	e2bSpace   = "doze-atespace"
	e2bName    = "doze-name"
	e2bImage   = "doze-image"
	e2bCreated = "doze-created" // startedAt can change with a resume
	// e2bLife is how long a sandbox runs before E2B suspends it. It is the most
	// that every plan allows.
	e2bLife = 3600 // seconds
)

// newE2B reads the variables that E2B's own tools use.
func newE2B(atespace string, log io.Writer) (*e2b, error) {
	key := os.Getenv("E2B_API_KEY")
	if key == "" {
		return nil, errors.New("E2B needs E2B_API_KEY to be set; keys are at https://e2b.dev/dashboard")
	}
	domain := cmp.Or(os.Getenv("E2B_DOMAIN"), "e2b.app")
	return &e2b{key: key, domain: domain, api: strings.TrimRight(cmp.Or(os.Getenv("E2B_API_URL"), "https://api."+domain), "/"),
		sandboxURL: strings.TrimRight(os.Getenv("E2B_SANDBOX_URL"), "/"), atespace: atespace, log: log, http: &http.Client{}, poll: 2 * time.Second}, nil
}

func (e *e2b) Name() string { return "E2B" }

type e2bError struct {
	status  int
	message string
}

func (e *e2bError) Error() string { return e.message }

func e2bStatus(err error, status int) bool {
	var e *e2bError
	return errors.As(err, &e) && e.status == status
}

func responseError(r *http.Response) error {
	b, _ := io.ReadAll(io.LimitReader(r.Body, 64<<10))
	var said struct{ Message string }
	json.Unmarshal(b, &said)
	return &e2bError{r.StatusCode, "E2B: " + cmp.Or(said.Message, r.Status)}
}

// call sends a request to the control API. in and out may be nil.
func (e *e2b) call(ctx context.Context, method, path string, in, out any) (http.Header, error) {
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return nil, err
		}
		body = bytes.NewReader(b)
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Minute)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, e.api+path, body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("X-API-Key", e.key)
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	r, err := e.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer r.Body.Close()
	if r.StatusCode/100 != 2 {
		return nil, responseError(r)
	}
	if out != nil {
		err = json.NewDecoder(r.Body).Decode(out)
	}
	return r.Header, err
}

type e2bSandbox struct {
	ID       string            `json:"sandboxID"`
	State    string            `json:"state"`
	CPU      int64             `json:"cpuCount"`
	MemoryMB int64             `json:"memoryMB"`
	Metadata map[string]string `json:"metadata"`
	Token    string            `json:"envdAccessToken"`
	Domain   string            `json:"domain"`
}

func (s e2bSandbox) actor() actor {
	created, _ := time.Parse(time.RFC3339, s.Metadata[e2bCreated])
	st := actorState(s.State)
	if s.State == "paused" {
		st = stateSuspended
	}
	return actor{name: s.Metadata[e2bName], state: st, image: s.Metadata[e2bImage],
		cpuMilli: s.CPU * 1000, memBytes: s.MemoryMB << 20, created: created, native: s}
}

// sandboxes returns this atespace's, or only those called name.
func (e *e2b) sandboxes(ctx context.Context, name string) (out []e2bSandbox, err error) {
	filter := url.Values{e2bSpace: {e.atespace}}
	if name != "" {
		filter.Set(e2bName, name)
	}
	q := url.Values{"metadata": {filter.Encode()}, "state": {"running,paused"}, "limit": {"100"}}
	for {
		var page []e2bSandbox
		h, err := e.call(ctx, "GET", "/v2/sandboxes?"+q.Encode(), nil, &page)
		if err != nil {
			return nil, err
		}
		// Checked again here, because delete acts on what this returns.
		for _, s := range page {
			if n := s.Metadata[e2bName]; n != "" && s.Metadata[e2bSpace] == e.atespace && (name == "" || n == name) {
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

func (e *e2b) find(ctx context.Context, name string) (e2bSandbox, error) {
	all, err := e.sandboxes(ctx, name)
	if err != nil {
		return e2bSandbox{}, err
	}
	switch len(all) {
	case 0:
		return e2bSandbox{}, errNotFound
	case 1:
		return all[0], nil
	}
	return e2bSandbox{}, fmt.Errorf("%d E2B sandboxes have this name; delete all but one at https://e2b.dev/dashboard", len(all))
}

func (e *e2b) List(ctx context.Context) (out []actor, err error) {
	all, err := e.sandboxes(ctx, "")
	for _, s := range all {
		out = append(out, s.actor())
	}
	return out, err
}

func (e *e2b) Get(ctx context.Context, name string) (actor, error) {
	s, err := e.find(ctx, name)
	if err != nil {
		return actor{}, err
	}
	return s.actor(), nil
}

type e2bStep struct {
	Type string   `json:"type"`
	Args []string `json:"args"`
}

type e2bBuild struct {
	FromImage string    `json:"fromImage"`
	Steps     []e2bStep `json:"steps"`
	StartCmd  string    `json:"startCmd,omitempty"`
	ReadyCmd  string    `json:"readyCmd,omitempty"`
}

func (e *e2b) Prepare(ctx context.Context, s createSpec) (create func(context.Context, string) error, idle bool, err error) {
	cpu, mem := s.limits()
	switch {
	case s.from != "":
		return nil, false, errors.New("E2B doesn't support create --from")
	case s.keep != "memory":
		return nil, false, fmt.Errorf("E2B doesn't support --keep %s, only memory", s.keep)
	case cpu%1000 != 0:
		return nil, false, fmt.Errorf("E2B only has whole CPUs, so --cpu can't be %s", s.cpu)
	case mem%(1<<20) != 0 || mem < 128<<20:
		return nil, false, fmt.Errorf("E2B needs whole mebibytes of memory, at least 128Mi, so --memory can't be %s", s.memory)
	}
	image, err := pin(ctx, s.image)
	if err != nil {
		return nil, false, err
	}
	build, idle, err := e2bTemplate(ctx, image, s.command)
	if err != nil {
		return nil, false, err
	}
	template, err := e.ensureTemplate(ctx, build, cpu/1000, mem>>20)
	if err != nil {
		return nil, false, err
	}
	label, _, _ := strings.Cut(image, "@")
	return func(ctx context.Context, name string) error { return e.create(ctx, name, template, label) }, idle, nil
}

// e2bTemplate makes sandboxes behave like containers of the image, which E2B
// doesn't do by itself. The program starts while the template is built, and
// sandboxes start from a snapshot of it running.
func e2bTemplate(ctx context.Context, image string, command []string) (b e2bBuild, idle bool, err error) {
	c, err := imageConfig(ctx, image)
	if err != nil {
		return b, false, fmt.Errorf("reading image %s: %w", image, err)
	}
	b.FromImage = image
	b.Steps = append(b.Steps, e2bStep{"RUN", []string{"mkdir -p /workspace && chmod 777 /workspace", "root"}})
	for _, v := range c.Env {
		name, value, _ := strings.Cut(v, "=")
		b.Steps = append(b.Steps, e2bStep{"ENV", []string{name, value}})
	}
	b.Steps = append(b.Steps, e2bStep{"USER", []string{cmp.Or(c.User, "root")}}, e2bStep{"WORKDIR", []string{cmp.Or(c.WorkingDir, "/")}})
	if len(command) == 0 {
		command = append(slices.Clone(c.Entrypoint), c.Cmd...)
		if len(command) == 0 || onlyShell(command) {
			return b, true, nil
		}
	}
	quoted := make([]string, len(command))
	for i, a := range command {
		quoted[i] = "'" + strings.ReplaceAll(a, "'", `'\''`) + "'"
	}
	// There is no telling when an arbitrary program is ready.
	b.StartCmd, b.ReadyCmd = strings.Join(quoted, " "), "sleep 5"
	return b, false, nil
}

// ensureTemplate returns the ID of a template named by a hash of its content, so
// that actors with the same settings share one.
func (e *e2b) ensureTemplate(ctx context.Context, b e2bBuild, cpu, memoryMB int64) (string, error) {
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
	_, err = e.call(ctx, "GET", "/templates/aliases/"+name, nil, &t)
	if err == nil {
		// A template exists from when its build is requested, so one that was
		// interrupted or failed has to be built again.
		if _, err = e.call(ctx, "GET", "/templates/"+url.PathEscape(t.TemplateID), nil, &t); err != nil {
			return "", err
		}
		for _, b := range t.Builds {
			if b.Status == "ready" {
				return t.TemplateID, nil
			}
		}
	} else if !e2bStatus(err, http.StatusNotFound) {
		return "", err
	}

	fmt.Fprintf(e.log, "Building an E2B template from %s. Only the first create with these settings needs this.\n", b.FromImage)
	if _, err := e.call(ctx, "POST", "/v3/templates", map[string]any{"name": name, "cpuCount": cpu, "memoryMB": memoryMB}, &t); err != nil {
		return "", err
	}
	id, build := url.PathEscape(t.TemplateID), url.PathEscape(t.BuildID)
	if _, err := e.call(ctx, "POST", "/v2/templates/"+id+"/builds/"+build, b, nil); err != nil {
		return "", err
	}
	err = poll(ctx, e.poll, 20*time.Minute, func() (bool, error) {
		var st struct {
			Status string
			Reason struct{ Message string }
		}
		if _, err := e.call(ctx, "GET", "/templates/"+id+"/builds/"+build+"/status", nil, &st); err != nil {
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

// create starts a sandbox, since E2B can't make one that is paused, and then
// pauses it.
func (e *e2b) create(ctx context.Context, name, template, image string) error {
	taken := errors.New("already exists")
	if all, err := e.sandboxes(ctx, name); err != nil {
		return err
	} else if len(all) > 0 {
		return taken
	}
	var s e2bSandbox
	if _, err := e.call(ctx, "POST", "/v2/sandboxes", map[string]any{
		"templateID": template,
		"timeout":    e2bLife,
		"autoPause":  true, // or E2B deletes it when the time is up
		"metadata":   map[string]string{e2bSpace: e.atespace, e2bName: name, e2bImage: image, e2bCreated: time.Now().UTC().Format(time.RFC3339)},
	}, &s); err != nil {
		return err
	}
	// Someone else may have picked the same name meanwhile. Both can end up
	// giving way, but never neither.
	all, err := e.sandboxes(ctx, name)
	if err == nil && slices.ContainsFunc(all, func(other e2bSandbox) bool { return other.ID != s.ID }) {
		err = taken
	}
	if err != nil {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 20*time.Second)
		defer cancel()
		return errors.Join(err, e.kill(ctx, s.ID))
	}
	if err := e.pause(ctx, s.ID); err != nil {
		return fmt.Errorf("was created, but could not be suspended, so it is running: %w", err)
	}
	return nil
}

func (e *e2b) Resume(ctx context.Context, name string) error {
	s, err := e.find(ctx, name)
	if err != nil {
		return err
	}
	_, err = e.call(ctx, "POST", "/v2/sandboxes/"+url.PathEscape(s.ID)+"/connect", map[string]any{"timeout": e2bLife}, nil)
	return err
}

func (e *e2b) Suspend(ctx context.Context, name string) error {
	s, err := e.find(ctx, name)
	if err != nil {
		return err
	}
	return e.pause(ctx, s.ID)
}

// pause retries while E2B is too busy, which leaves the sandbox running.
func (e *e2b) pause(ctx context.Context, id string) error {
	return poll(ctx, e.poll, 30*time.Second, func() (bool, error) {
		// Without requireHealthyGuest, E2B may save memory it can't resume.
		_, err := e.call(ctx, "POST", "/sandboxes/"+url.PathEscape(id)+"/pause", map[string]any{"memory": true, "requireHealthyGuest": true}, nil)
		return !e2bStatus(err, http.StatusServiceUnavailable), err
	})
}

func (e *e2b) Delete(ctx context.Context, name string) error {
	s, err := e.find(ctx, name)
	if errors.Is(err, errNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	return e.kill(ctx, s.ID)
}

func (e *e2b) kill(ctx context.Context, id string) error {
	_, err := e.call(ctx, "DELETE", "/sandboxes/"+url.PathEscape(id), nil, nil)
	if e2bStatus(err, http.StatusNotFound) {
		return nil
	}
	return err
}

// rpc calls the process service of the agent in a sandbox.
func (e *e2b) rpc(ctx context.Context, s e2bSandbox, method, contentType string, body []byte) (*http.Response, error) {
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
	r, err := e.http.Do(req)
	if err != nil {
		return nil, err
	}
	if r.StatusCode != http.StatusOK {
		defer r.Body.Close()
		return nil, responseError(r)
	}
	return r, nil
}

type e2bSelector struct {
	Tag string `json:"tag"`
}

func (e *e2b) Exec(ctx context.Context, a actor, env, command []string, stdin io.Reader, out, errOut io.Writer) (*process, error) {
	var s e2bSandbox // only this call returns the token
	if _, err := e.call(ctx, "GET", "/sandboxes/"+url.PathEscape(a.native.(e2bSandbox).ID), nil, &s); err != nil {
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
	return &process{done: done, signal: func(sig string) error {
		// E2B's own call has no interrupt, and leaves out children.
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		var said bytes.Buffer
		err := e.start(ctx, s, rand.Text(), nil, []string{"sh", "-c", signalScript, "sh", mark, sig}, nil, &said, &said)
		if err != nil && said.Len() > 0 {
			err = fmt.Errorf("%w: %s", err, bytes.TrimSpace(said.Bytes()))
		}
		return err
	}}, nil
}

// keepAwake stops E2B from suspending a sandbox under a command that takes long.
// A plan's own limit still applies, so failing is fine.
func (e *e2b) keepAwake(ctx context.Context, id string) {
	for {
		e.call(ctx, "POST", "/sandboxes/"+url.PathEscape(id)+"/timeout", map[string]any{"timeout": e2bLife}, nil)
		if sleep(ctx, 10*time.Minute); ctx.Err() != nil {
			return
		}
	}
}

// start runs a command until it ends. Messages are JSON in Connect's framing: a
// byte of flags and four of length before each.
func (e *e2b) start(ctx context.Context, s e2bSandbox, tag string, env, command []string, stdin io.Reader, out, errOut io.Writer) error {
	envs := map[string]string{}
	for _, v := range env {
		name, value, _ := strings.Cut(v, "=")
		envs[name] = value
	}
	msg, err := json.Marshal(map[string]any{"tag": tag, "stdin": stdin != nil,
		"process": map[string]any{"cmd": command[0], "args": command[1:], "envs": envs}})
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
			go e.feed(ctx, s, tag, stdin, errOut)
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
				return exitCode(end.ExitCode)
			case !end.Exited: // a signal ended it
				return exitCode(137)
			}
			return nil
		}
	}
}

// feed sends doze's input to a command.
func (e *e2b) feed(ctx context.Context, s e2bSandbox, tag string, stdin io.Reader, errOut io.Writer) {
	send := func(method string, msg map[string]any) bool {
		msg["process"] = e2bSelector{tag}
		b, err := json.Marshal(msg)
		if err == nil {
			var r *http.Response
			if r, err = e.rpc(ctx, s, method, "application/json", b); err == nil {
				r.Body.Close()
			}
		}
		// Not finding the command only means that it ended first.
		if err != nil && ctx.Err() == nil && !e2bStatus(err, http.StatusNotFound) {
			fmt.Fprintln(errOut, "doze: could not send input to the command:", err)
		}
		return err == nil
	}
	buf := make([]byte, 32<<10)
	for {
		n, err := stdin.Read(buf)
		if n > 0 && !send("SendInput", map[string]any{"input": map[string]any{"stdin": buf[:n]}}) {
			return
		}
		if err != nil {
			send("CloseStdin", map[string]any{})
			return
		}
	}
}
