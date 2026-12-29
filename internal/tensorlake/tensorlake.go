// Package tensorlake runs actors on Tensorlake.
package tensorlake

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
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/rakyll/doze/internal/provider"
)

// Provider runs actors as Tensorlake sandboxes:
// https://docs.tensorlake.ai/api-reference. Names of sandboxes are unique there,
// so an actor's name and atespace are in the sandbox's name.
type Provider struct {
	provider.API
	images, proxyURL, prefix string
	log                      io.Writer
	poll                     time.Duration
}

// New reads the variables that Tensorlake's own tools use.
func New(atespace string, log io.Writer) (*Provider, error) {
	key := os.Getenv("TENSORLAKE_API_KEY")
	if key == "" {
		return nil, errors.New("Tensorlake needs TENSORLAKE_API_KEY to be set; keys are at https://cloud.tensorlake.ai")
	}
	prefix, err := provider.ActorPrefix(atespace)
	if err != nil {
		return nil, err
	}
	base := strings.TrimRight(cmp.Or(os.Getenv("TENSORLAKE_API_URL"), "https://api.tensorlake.ai"), "/")
	return &Provider{
		API:      provider.NewAPI("Tensorlake", base, "Authorization", "Bearer "+key),
		images:   strings.TrimRight(cmp.Or(os.Getenv("TENSORLAKE_IMAGE_SERVICE_URL"), base+"/images/v4"), "/"),
		proxyURL: strings.TrimRight(os.Getenv("TENSORLAKE_SANDBOX_PROXY_URL"), "/"),
		prefix:   prefix, log: log, poll: 2 * time.Second}, nil
}

func (t *Provider) Name() string { return "Tensorlake" }

type sandbox struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	Image     string `json:"image"`
	Status    string `json:"status"`
	Created   int64  `json:"created_at"` // milliseconds
	Resources struct {
		CPUs     float64 `json:"cpus"`
		MemoryMB int64   `json:"memory_mb"`
	} `json:"resources"`
	URL          string          `json:"sandbox_url"`
	ErrorDetails json.RawMessage `json:"error_details"`
	Reason       string          `json:"termination_reason"`
}

func (s sandbox) actor() provider.Actor {
	atespace, name, _ := provider.SplitActorName(s.Name)
	st := provider.ActorState(s.Status)
	switch s.Status {
	case "pending":
		st = provider.StateResuming
	case "suspending":
		st = "pausing"
	case "suspended", "resume_failed": // which leaves the saved state, and can be tried again
		st = provider.StatePaused
	}
	return provider.Actor{Atespace: atespace, Name: name, State: st, Image: labelOf(s.Image),
		CPUMilli: int64(s.Resources.CPUs*1000 + 0.5), MemBytes: s.Resources.MemoryMB << 20, Created: time.UnixMilli(s.Created), Native: s}
}

func (t *Provider) List(ctx context.Context) ([]provider.Actor, error) { return t.list(ctx, t.prefix) }

func (t *Provider) ListAll(ctx context.Context) ([]provider.Actor, error) {
	return t.list(ctx, provider.NamePrefix)
}

func (t *Provider) list(ctx context.Context, prefix string) (out []provider.Actor, err error) {
	q := url.Values{"limit": {"100"}}
	for {
		var page struct {
			Sandboxes []sandbox `json:"sandboxes"`
			Next      string    `json:"next_cursor"`
		}
		if _, err := t.Call(ctx, "GET", "/sandboxes?"+q.Encode(), nil, &page); err != nil {
			return nil, err
		}
		for _, s := range page.Sandboxes {
			if _, _, ok := provider.SplitActorName(s.Name); ok && strings.HasPrefix(s.Name, prefix) && s.Status != "terminated" {
				out = append(out, s.actor())
			}
		}
		if page.Next == "" {
			return out, nil
		}
		q.Set("cursor", page.Next)
	}
}

func (t *Provider) path(name string) string { return "/sandboxes/" + url.PathEscape(t.prefix+name) }

func (t *Provider) get(ctx context.Context, name string) (s sandbox, err error) {
	_, err = t.Call(ctx, "GET", t.path(name), nil, &s)
	if provider.HasStatus(err, http.StatusNotFound) {
		err = provider.ErrNotFound
	}
	return s, err
}

func (t *Provider) Get(ctx context.Context, name string) (provider.Actor, error) {
	s, err := t.get(ctx, name)
	if err == nil && s.Status == "terminated" {
		err = provider.ErrNotFound
	}
	if err != nil {
		return provider.Actor{}, err
	}
	return s.actor(), nil
}

// size rounds up to what can be asked for. Tensorlake has 1 to 8 GiB of memory for each CPU.
func size(cpu, mem int64) (int64, int64) {
	mem = provider.RoundUp(max(mem, (cpu<<30+999)/1000), 1<<20)
	return max(cpu, (mem*1000+8<<30-1)/(8<<30)), mem
}

// network returns the firewall for a new sandbox.
func network(n provider.Network) map[string]any {
	if len(n.Hosts) > 0 {
		// With internet access, only these hosts and DNS are open.
		return map[string]any{"allow_internet_access": true, "allow_out": n.Hosts}
	}
	return map[string]any{"allow_internet_access": n.Any}
}

func (t *Provider) Prepare(ctx context.Context, s provider.Spec) (create func(context.Context, string) error, idle bool, err error) {
	cpu, mem, err := s.Fit(t.log, "Tensorlake", "memory", size)
	if err != nil {
		return nil, false, err
	}
	image, err := provider.Pin(ctx, s.Image)
	if err != nil {
		return nil, false, err
	}
	if len(s.Command) == 0 {
		argv := provider.ImageProgram(ctx, image)
		idle = len(argv) == 0 || provider.OnlyShell(argv)
	}
	registered, err := t.ensureImage(ctx, image)
	if err != nil {
		return nil, false, err
	}
	return func(ctx context.Context, name string) error {
		if n := len(t.prefix + name); n > 63 {
			return fmt.Errorf("is too long for Tensorlake: with its atespace, the name takes %d characters of at most 63", n)
		}
		in := map[string]any{
			"name":         t.prefix + name,
			"image":        registered,
			"resources":    map[string]any{"cpus": float64(cpu) / 1000, "memory_mb": mem >> 20},
			"timeout_secs": 0, // stay up for as long as the plan allows
			"auto_resume":  false,
			"network":      network(s.Network),
		}
		if len(s.Command) > 0 {
			in["entrypoint"] = s.Command
		}
		if _, err := t.Call(ctx, "POST", "/sandboxes", in, nil); provider.HasStatus(err, http.StatusConflict) {
			return errors.New("already exists")
		} else if err != nil {
			return err
		}
		// Tensorlake can't make a sandbox that is suspended.
		err := t.settle(ctx, name, "running")
		if err == nil {
			err = t.settle(ctx, name, "suspended")
		}
		if err != nil {
			return fmt.Errorf("was created, but could not be paused, so it may be running: %w", err)
		}
		return nil
	}, idle, nil
}

// imageName matches the names that Tensorlake allows for images.
var imageName = regexp.MustCompile(`^[a-z0-9]+([._-][a-z0-9]+)*(/[a-z0-9]+([._-][a-z0-9]+)*)*:[a-z0-9_][a-z0-9_.-]{0,127}$`)

const imagePrefix = "doze/"

// registeredName names the copy of an image that Tensorlake makes. It has part
// of the digest, so that a tag that moved gets a new copy.
func registeredName(pinned string) string {
	label, digest, _ := strings.Cut(pinned, "@")
	digest = strings.TrimPrefix(digest, "sha256:")
	digest = digest[:min(len(digest), 12)]
	repo, tag := label, ""
	if i := strings.LastIndexByte(label, ':'); i > strings.LastIndexByte(label, '/') {
		repo, tag = label[:i], label[i+1:]+"-"
	}
	n := imagePrefix + strings.ToLower(repo+":"+tag+digest)
	if len(n) > 255 || !imageName.MatchString(n) {
		return imagePrefix + "image:" + digest
	}
	return n
}

// labelOf turns the name back into something people recognize.
func labelOf(name string) string {
	s, ok := strings.CutPrefix(name, imagePrefix)
	if !ok {
		return name
	}
	if i := max(strings.LastIndexByte(s, '-'), strings.LastIndexByte(s, ':')); i > strings.LastIndexByte(s, '/') {
		s = s[:i]
	}
	return s
}

// ensureImage has Tensorlake copy an image from its registry, unless it has it.
func (t *Provider) ensureImage(ctx context.Context, image string) (string, error) {
	name := registeredName(image)
	_, err := t.Call(ctx, "GET", t.images+"/images/name/"+name, nil, nil)
	if err == nil || !provider.HasStatus(err, http.StatusNotFound) {
		return name, err
	}
	fmt.Fprintf(t.log, "Importing %s into Tensorlake. Only the first create with this image needs this.\n", image)
	h := t.API
	h.Header = h.Header.Clone()
	h.Header.Set("Idempotency-Key", rand.Text())
	var build struct {
		ID     string `json:"build_id"`
		Active string `json:"active_build_id"`
		Code   string `json:"code"`
	}
	_, err = h.Call(ctx, "POST", t.images+"/builds",
		map[string]any{"kind": "import", "image_ref": image, "name": name, "disk_mb": 10240}, &build)
	var failed *provider.APIError
	if errors.As(err, &failed) && failed.Status == http.StatusConflict {
		// Another create may be importing the same image.
		if json.Unmarshal(failed.Body, &build); build.Code == "image_build_in_progress" && build.Active != "" {
			build.ID, err = build.Active, nil
		}
	}
	if err != nil {
		return "", fmt.Errorf("importing %s: %w", image, err)
	}
	err = provider.Poll(ctx, t.poll, 20*time.Minute, func() (bool, error) {
		var st struct {
			Status string          `json:"status"`
			Error  json.RawMessage `json:"error"`
		}
		if _, err := t.Call(ctx, "GET", t.images+"/builds/"+url.PathEscape(build.ID), nil, &st); err != nil {
			return false, err
		}
		switch st.Status {
		case "succeeded":
			return true, nil
		case "failed", "cancelled":
			return true, errors.New("Tensorlake: " + cmp.Or(provider.Plain(st.Error), st.Status))
		}
		return false, errors.New("still importing")
	})
	if err != nil {
		return "", fmt.Errorf("importing %s: %w", image, err)
	}
	return name, nil
}

// settle brings a sandbox to a status, running or suspended. It waits out
// whatever is already under way, and joins it if it leads there.
func (t *Provider) settle(ctx context.Context, name, want string) error {
	from, ask := []string{"suspended", "resume_failed"}, "/resume?wait_ms=30000"
	if want == "suspended" {
		from, ask = []string{"running"}, "/suspend"
	}
	asked := false
	return provider.Poll(ctx, t.poll, 3*time.Minute, func() (bool, error) {
		s, err := t.get(ctx, name)
		if err != nil {
			return errors.Is(err, provider.ErrNotFound), err
		}
		switch {
		case s.Status == want:
			return true, nil
		case s.Status == "terminated" || asked && s.Status == "resume_failed":
			return true, fmt.Errorf("Tensorlake: is %s: %s", s.Status, cmp.Or(provider.Plain(s.ErrorDetails), s.Reason, "no reason given"))
		case !asked && slices.Contains(from, s.Status):
			if _, err := t.Call(ctx, "POST", t.path(name)+ask, nil, nil); err != nil {
				return true, err
			}
			asked = true
		}
		return false, fmt.Errorf("is still %s", s.Status)
	})
}

func (t *Provider) Resume(ctx context.Context, name string) error {
	return t.settle(ctx, name, "running")
}

func (t *Provider) Pause(ctx context.Context, name string) error {
	return t.settle(ctx, name, "suspended")
}

func (t *Provider) Delete(ctx context.Context, name string) error {
	_, err := t.Call(ctx, "DELETE", t.path(name), nil, nil)
	if provider.HasStatus(err, http.StatusNotFound) {
		return nil
	}
	return err
}

func (t *Provider) Exec(ctx context.Context, a provider.Actor, env, command []string, stdin io.Reader, out, errOut io.Writer) (*provider.Process, error) {
	base := strings.TrimRight(cmp.Or(a.Native.(sandbox).URL, t.proxyURL), "/")
	if base == "" {
		return nil, errors.New("Tensorlake didn't say where to reach the sandbox")
	}
	mark := "DOZE_EXEC=" + rand.Text()
	done := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		done <- t.start(ctx, base, append(slices.Clone(env), mark), command, stdin, out, errOut)
	}()
	// Tensorlake's own call leaves out children.
	return &provider.Process{Done: done, Signal: provider.Signaler(mark, func(ctx context.Context, command []string, out io.Writer) error {
		return t.start(ctx, base, nil, command, nil, out, out)
	})}, nil
}

// start runs a command until it ends.
func (t *Provider) start(ctx context.Context, base string, env, command []string, stdin io.Reader, out, errOut io.Writer) error {
	mode := "closed"
	if stdin != nil {
		mode = "pipe"
	}
	var p struct {
		PID int64 `json:"pid"`
	}
	if _, err := t.Call(ctx, "POST", base+"/api/v1/processes",
		map[string]any{"command": command[0], "args": command[1:], "env": provider.EnvMap(env), "stdin_mode": mode}, &p); err != nil {
		return err
	}
	path := fmt.Sprintf("%s/api/v1/processes/%d", base, p.PID)
	if stdin != nil {
		go provider.Feed(ctx, stdin, errOut, func(data []byte, end bool) error {
			if end {
				_, err := t.Call(ctx, "POST", path+"/stdin/close", nil, nil)
				return err
			}
			_, err := t.Call(ctx, "POST", path+"/stdin", data, nil)
			return err
		})
	}
	if err := t.follow(ctx, path+"/output/follow", out, errOut); err != nil {
		return err
	}
	// A command can close its output before it ends.
	for {
		var st struct {
			Status   string `json:"status"`
			ExitCode int    `json:"exit_code"`
			Signal   int    `json:"signal"`
		}
		if _, err := t.Call(ctx, "GET", path, nil, &st); err != nil {
			return err
		}
		switch {
		case st.Status == "running":
			if provider.Sleep(ctx, t.poll/4); ctx.Err() != nil {
				return ctx.Err()
			}
		case st.Status == "signaled":
			return provider.ExitCode(128 + st.Signal)
		case st.Status == "oom_killed":
			return provider.ExitCode(137)
		case st.ExitCode != 0:
			return provider.ExitCode(st.ExitCode)
		default:
			return nil
		}
	}
}

// follow copies a command's output until it is complete. It arrives as
// server-sent events, one for each line.
func (t *Provider) follow(ctx context.Context, path string, out, errOut io.Writer) error {
	r, err := t.Open(ctx, "GET", path, "", nil)
	if err != nil {
		return err
	}
	defer r.Body.Close()
	in, event := bufio.NewReader(r.Body), ""
	for {
		line, err := in.ReadString('\n')
		if err != nil {
			return fmt.Errorf("lost the connection to the command, which may still be running: %w", err)
		}
		field, value, _ := strings.Cut(strings.TrimRight(line, "\r\n"), ":")
		value = strings.TrimPrefix(value, " ")
		switch {
		case field == "event":
			event = value
		case field == "data" && event == "output":
			var o struct{ Line, Stream string }
			if err := json.Unmarshal([]byte(value), &o); err != nil {
				return err
			}
			w := out
			if o.Stream == "stderr" {
				w = errOut
			}
			if _, err := io.WriteString(w, strings.TrimSuffix(o.Line, "\n")+"\n"); err != nil {
				return err
			}
		case field == "" && event == "eof":
			return nil
		case field == "":
			event = ""
		}
	}
}
