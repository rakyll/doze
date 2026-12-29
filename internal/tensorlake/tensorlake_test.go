package tensorlake

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/rakyll/doze/internal/cli"
	"github.com/rakyll/doze/internal/provider"
	"github.com/rakyll/doze/internal/providertest"
)

// fake serves the control API, the image service and the sandboxes.
type fake struct{ *providertest.Cloud }

func (f fake) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("Authorization") != "Bearer key" {
		providertest.Answer(w, 401, map[string]any{"error": "bad key"})
		return
	}
	body, _ := io.ReadAll(r.Body)
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	if parts[0] == "api" {
		f.process(w, r, parts[2:], body)
		return
	}
	f.Mu.Lock()
	defer f.Mu.Unlock()
	var in map[string]any
	json.Unmarshal(body, &in)
	show := func(name string, s *providertest.Sandbox) map[string]any {
		return map[string]any{"id": s.Id, "name": name, "image": s.Image, "status": f.Settled(s), "created_at": time.Now().UnixMilli(),
			"resources": s.Create["resources"], "sandbox_url": "http://" + r.Host}
	}
	switch route := r.Method + " " + parts[0]; {
	case strings.HasPrefix(r.URL.Path, "/images/v4/images/name/"):
		name := strings.TrimPrefix(r.URL.Path, "/images/v4/images/name/")
		if !slices.Contains(f.Imports, name) {
			providertest.Answer(w, 404, map[string]any{"message": "no image"})
			return
		}
		providertest.Answer(w, 200, map[string]any{"name": name})
	case r.URL.Path == "/images/v4/builds":
		if r.Header.Get("Idempotency-Key") == "" || in["kind"] != "import" || !strings.Contains(in["image_ref"].(string), "@sha256:") {
			f.T.Error("bad import", in)
		}
		if strings.Contains(in["image_ref"].(string), "busy") {
			f.Imports = append(f.Imports, in["name"].(string))
			providertest.Answer(w, 409, map[string]any{"code": "image_build_in_progress", "active_build_id": "b1", "message": "in progress"})
			return
		}
		if strings.Contains(in["image_ref"].(string), "broken") {
			providertest.Answer(w, 202, map[string]any{"build_id": "bad", "status": "queued"})
			return
		}
		f.Imports = append(f.Imports, in["name"].(string))
		providertest.Answer(w, 202, map[string]any{"build_id": "b1", "status": "queued"})
	case r.URL.Path == "/images/v4/builds/b1":
		providertest.Answer(w, 200, map[string]any{"status": "succeeded", "error": nil})
	case r.URL.Path == "/images/v4/builds/bad":
		providertest.Answer(w, 200, map[string]any{"status": "failed", "error": map[string]any{"message": "unsupported image"}})
	case route == "GET sandboxes" && len(parts) == 1: // one per page
		var names []string
		for name := range f.Sandboxes {
			names = append(names, name)
		}
		slices.Sort(names)
		i, _ := slices.BinarySearch(names, r.URL.Query().Get("cursor"))
		out := map[string]any{"sandboxes": []any{}}
		if i < len(names) {
			out["sandboxes"] = []any{show(names[i], f.Sandboxes[names[i]])}
		}
		if i+1 < len(names) {
			out["next_cursor"] = names[i+1]
		}
		providertest.Answer(w, 200, out)
	case route == "POST sandboxes" && len(parts) == 1:
		name := in["name"].(string)
		if f.Sandboxes[name] != nil {
			providertest.Answer(w, 409, map[string]any{"error": "name taken"})
			return
		}
		if in["auto_resume"] != false {
			f.T.Error("would resume by itself", in)
		}
		s := &providertest.Sandbox{Id: "id-" + name, Image: in["image"].(string), Create: in}
		f.Sandboxes[name] = s
		f.Change(s, "pending", "running")
		providertest.Answer(w, 200, map[string]any{"sandbox_id": s.Id, "status": "pending"})
	case len(parts) > 1 && f.Sandboxes[parts[1]] == nil:
		providertest.Answer(w, 404, map[string]any{"error": "no sandbox"})
	case r.Method == "DELETE":
		delete(f.Sandboxes, parts[1])
		w.WriteHeader(200)
	case len(parts) == 2:
		providertest.Answer(w, 200, show(parts[1], f.Sandboxes[parts[1]]))
	case parts[2] == "suspend":
		if s := f.Sandboxes[parts[1]]; s.State != "running" {
			providertest.Answer(w, 409, map[string]any{"error": "is " + s.State})
		} else {
			f.Change(s, "suspending", "suspended")
			w.WriteHeader(202)
		}
	case parts[2] == "resume":
		if s := f.Sandboxes[parts[1]]; s.State != "suspended" {
			providertest.Answer(w, 409, map[string]any{"error": "is " + s.State})
		} else {
			f.Change(s, "pending", "running")
			w.WriteHeader(202)
		}
	}
}

func (f fake) process(w http.ResponseWriter, r *http.Request, parts []string, body []byte) {
	if len(parts) == 1 {
		var in struct {
			Command string
			Args    []string
			Env     map[string]string
			Mode    string `json:"stdin_mode"`
		}
		json.Unmarshal(body, &in)
		pid, p, err := f.Start(append([]string{in.Command}, in.Args...), in.Env)
		if err != nil {
			providertest.Answer(w, 400, map[string]any{"error": err.Error()})
			return
		}
		if in.Mode == "closed" {
			p.Stdin.Close()
		}
		providertest.Answer(w, 201, map[string]any{"pid": pid, "status": "running"})
		return
	}
	var pid int
	fmt.Sscan(parts[1], &pid)
	f.Mu.Lock()
	p := f.Processes[pid-1]
	f.Mu.Unlock()
	switch strings.Join(parts[2:], "/") {
	case "stdin":
		p.Stdin.Write(body)
		w.WriteHeader(204)
	case "stdin/close":
		p.Stdin.Close()
		w.WriteHeader(204)
	case "output/follow":
		var mu sync.Mutex
		copyLines := func(stream string, from io.Reader) {
			defer p.OutputEnd.Done()
			b, _ := io.ReadAll(from)
			for line := range strings.Lines(string(b)) {
				data, _ := json.Marshal(map[string]any{"line": strings.TrimSuffix(line, "\n"), "stream": stream, "timestamp": 1})
				mu.Lock()
				fmt.Fprintf(w, ": keep-alive\n\nevent: output\ndata: %s\n\n", data)
				mu.Unlock()
			}
		}
		done := make(chan bool)
		go func() { copyLines("stderr", p.Err); done <- true }()
		copyLines("stdout", p.Out)
		<-done
		io.WriteString(w, "event: eof\ndata: {}\n\n")
	case "":
		select {
		case <-p.Exited:
			st := map[string]any{"status": "exited", "exit_code": p.Cmd.ProcessState.ExitCode()}
			if !p.Cmd.ProcessState.Exited() {
				st = map[string]any{"status": "signaled", "signal": 9, "exit_code": nil}
			}
			providertest.Answer(w, 200, st)
		case <-time.After(time.Millisecond):
			providertest.Answer(w, 200, map[string]any{"status": "running"})
		}
	}
}

func setup(t *testing.T) (*cli.Commands, *providertest.Cloud, *bytes.Buffer) {
	srv, out := httptest.NewUnstartedServer(nil), &bytes.Buffer{}
	f := providertest.NewCloud(t, srv.Close)
	srv.Config.Handler = fake{f}
	srv.Start()
	for k, v := range map[string]string{"TENSORLAKE_API_KEY": "key", "TENSORLAKE_API_URL": srv.URL, "TENSORLAKE_IMAGE_SERVICE_URL": "", "TENSORLAKE_SANDBOX_PROXY_URL": ""} {
		t.Setenv(k, v)
	}
	p, err := New("t", out)
	if err != nil {
		t.Fatal(err)
	}
	p.poll = time.Millisecond
	return &cli.Commands{Provider: p, Atespace: "t", Out: out, ErrOut: out}, f, out
}

func TestTensorlake(t *testing.T) {
	c, f, out := setup(t)
	f.Sandboxes["other"] = &providertest.Sandbox{State: "running"}
	f.Sandboxes["doze-u--web-1"] = &providertest.Sandbox{State: "running"}
	image := providertest.PushImage(t, v1.Config{Cmd: []string{"serve"}})
	s := providertest.Spec(image, "a")
	// The registry's port can't be in a name, so this image has a generic one.
	if n := registeredName("docker.io/library/app:1-Alpine@sha256:0123456789abcdef"); n != "doze/docker.io/library/app:1-alpine-0123456789ab" ||
		labelOf(n) != "docker.io/library/app:1-alpine" || labelOf(registeredName("ghcr.io/x/y@sha256:0123456789abcdef")) != "ghcr.io/x/y" {
		t.Fatal(n)
	}
	s.Command = []string{"run", "it"}
	if err := c.Create(t.Context(), s); err != nil || len(f.Imports) != 1 || !strings.HasPrefix(f.Imports[0], "doze/image:") {
		t.Fatal(err, out, f.Imports)
	}
	if got := fmt.Sprint(f.Sandboxes["doze-t--a"].Create["entrypoint"]); got != "[run it]" {
		t.Fatal(got)
	}
	f.Sandboxes["doze-t--a"].State = "resume_failed" // can be tried again
	if a, err := c.One(t.Context(), "a"); err != nil || a.State != provider.StatePaused {
		t.Fatal(a, err)
	}
	f.Sandboxes["doze-t--a"].State = "running"
	providertest.CheckExec(t, c)
	if err := c.Delete(t.Context(), []string{"a"}, false, nil); err != nil {
		t.Fatal(err)
	}
	providertest.CheckRefusals(t, c, s)
	s.Name, s.Command = strings.Repeat("x", 60), nil
	if err := c.Create(t.Context(), s); err == nil || !strings.Contains(out.String(), "at most 63") || len(f.Imports) != 1 {
		t.Fatal(err, out, f.Imports)
	}
	f.Sandboxes["doze-t--b"] = &providertest.Sandbox{State: "terminated"} // gone, but still listed
	if _, err := c.One(t.Context(), "b"); err == nil {
		t.Fatal("found an actor that ended")
	}
	delete(f.Sandboxes, "doze-t--b")
	for ref, want := range map[string]string{"broken": "unsupported image", "busy": ""} {
		if _, err := c.Provider.(*Provider).ensureImage(t.Context(), "docker.io/"+ref+"@sha256:0123456789ab"); (err == nil) != (want == "") || err != nil && !strings.Contains(err.Error(), want) {
			t.Error(ref, err)
		}
	}
	// ls shows the image by its generic name here.
	providertest.CheckLifecycle(t, &cli.Commands{Provider: renamed{c.Provider.(*Provider)}, Atespace: "t", Out: out, ErrOut: out}, f, out, s, 2)
	if _, err := New("a--b", out); err == nil {
		t.Fatal("this atespace could be mistaken for another")
	}
}

// renamed undoes the generic name that images get when their registry has a
// port, as the one in tests does.
type renamed struct{ *Provider }

func (r renamed) List(ctx context.Context) ([]provider.Actor, error) {
	return rename(r.Provider.List(ctx))
}

func (r renamed) ListAll(ctx context.Context) ([]provider.Actor, error) {
	return rename(r.Provider.ListAll(ctx))
}

func rename(all []provider.Actor, err error) ([]provider.Actor, error) {
	for i := range all {
		if all[i].Image != "image" && all[i].Atespace != "u" {
			return nil, fmt.Errorf("unexpected image %q", all[i].Image)
		}
		all[i].Image = "app:1"
	}
	return all, err
}

func TestNetwork(t *testing.T) {
	c, f, _ := setup(t)
	providertest.CheckNetwork(t, c, providertest.Spec(providertest.PushImage(t, v1.Config{}), ""), func(name string) any { return f.Sandboxes["doze-t--"+name].Create["network"] },
		`{"allow_internet_access":false}`, `{"allow_internet_access":true,"allow_out":["*.b.com","a.com"]}`, `{"allow_internet_access":true}`)
}

func TestSize(t *testing.T) {
	providertest.CheckSizes(t, size, map[string]string{"1 1Gi": "1 1Gi", "2 1Gi": "2 2Gi", "1 8Gi": "1 8Gi", "1 9Gi": "1125m 9Gi", "500m 256Mi": "500m 512Mi"})
}
