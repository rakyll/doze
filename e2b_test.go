package main

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/go-containerregistry/pkg/name"
	"github.com/google/go-containerregistry/pkg/registry"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/remote"
)

// fakeE2B follows E2B's published API definitions. Commands run on this machine.
type fakeE2B struct {
	mu        sync.Mutex
	t         *testing.T
	sandboxes []map[string]any
	status    string // of the only template
	builds    []e2bBuild
	busy      int // pauses to refuse
	stdins    map[string]io.WriteCloser
	racer     bool // somebody else creates the same name
}

func (f *fakeE2B) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	fail := func(code int, msg string) {
		w.WriteHeader(code)
		json.NewEncoder(w).Encode(map[string]any{"code": code, "message": msg})
	}
	if strings.HasPrefix(r.URL.Path, "/process.Process/") {
		if r.Header.Get("X-Access-Token") != "token" || r.Header.Get("X-API-Key") != "" {
			f.t.Error("wrong credentials for the sandbox")
		}
		f.process(w, r)
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if r.Header.Get("X-API-Key") != "key" {
		fail(401, "bad key")
		return
	}
	var in map[string]any
	body, _ := io.ReadAll(r.Body)
	json.Unmarshal(body, &in)
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	find := func(id string) int {
		for i, s := range f.sandboxes {
			if s["sandboxID"] == id {
				return i
			}
		}
		return -1
	}
	add := func(meta any) map[string]any {
		s := map[string]any{"sandboxID": fmt.Sprint("sb", len(f.sandboxes)+1), "state": "running", "cpuCount": 1, "memoryMB": 1024, "metadata": meta}
		f.sandboxes = append(f.sandboxes, s)
		return s
	}
	switch route := r.Method + " " + parts[0] + "/" + parts[len(parts)-1]; {
	case route == "GET v2/sandboxes": // two per page
		want, _ := url.ParseQuery(r.URL.Query().Get("metadata"))
		var match []map[string]any
		for _, s := range f.sandboxes {
			ok := strings.Contains(r.URL.Query().Get("state"), s["state"].(string))
			for k := range want {
				m, _ := json.Marshal(s["metadata"])
				ok = ok && strings.Contains(string(m), fmt.Sprintf("%q:%q", k, want.Get(k)))
			}
			if ok {
				match = append(match, s)
			}
		}
		from := 0
		fmt.Sscan(r.URL.Query().Get("nextToken"), &from)
		if to := from + 2; to < len(match) {
			w.Header().Set("X-Next-Token", fmt.Sprint(to))
			match = match[:to]
		}
		json.NewEncoder(w).Encode(append([]map[string]any{}, match[from:]...))
	case route == "POST v2/sandboxes":
		if in["autoPause"] != true || in["templateID"] != "tmpl" {
			f.t.Error("E2B would delete this sandbox when its time is up", in)
		}
		s := add(in["metadata"])
		if f.racer {
			add(in["metadata"])
		}
		w.WriteHeader(201)
		json.NewEncoder(w).Encode(s)
	case parts[0] == "templates" && parts[1] == "aliases":
		if f.status == "" {
			fail(404, "no template")
			return
		}
		io.WriteString(w, `{"templateID":"tmpl","public":false}`)
	case route == "GET templates/tmpl":
		json.NewEncoder(w).Encode(map[string]any{"templateID": "tmpl", "builds": []any{map[string]any{"status": f.status}}})
	case route == "POST v3/templates":
		w.WriteHeader(202)
		io.WriteString(w, `{"templateID":"tmpl","buildID":"b1"}`)
	case route == "POST v2/b1":
		var b e2bBuild
		json.Unmarshal(body, &b)
		f.builds = append(f.builds, b)
		f.status = "building"
		w.WriteHeader(202)
	case route == "GET templates/status":
		if strings.Contains(f.builds[len(f.builds)-1].StartCmd, "broken") {
			io.WriteString(w, `{"status":"error","reason":{"message":"unsupported image"}}`)
			return
		}
		io.WriteString(w, `{"status":"`+f.status+`"}`)
		f.status = "ready"
	case len(parts) >= 2 && find(parts[len(parts)-1]) >= 0:
		i := find(parts[len(parts)-1])
		if r.Method == "DELETE" {
			f.sandboxes = append(f.sandboxes[:i:i], f.sandboxes[i+1:]...)
			w.WriteHeader(204)
			return
		}
		s := map[string]any{"envdAccessToken": "token"}
		for k, v := range f.sandboxes[i] {
			s[k] = v
		}
		json.NewEncoder(w).Encode(s)
	case len(parts) >= 3 && find(parts[len(parts)-2]) >= 0:
		s := f.sandboxes[find(parts[len(parts)-2])]
		switch parts[len(parts)-1] {
		case "pause":
			if f.busy > 0 {
				f.busy--
				fail(503, "node is busy")
				return
			}
			if in["memory"] != true || in["requireHealthyGuest"] != true {
				f.t.Error("may lose memory", in)
			}
			s["state"] = "paused"
			w.WriteHeader(204)
		case "connect":
			s["state"] = "running"
			w.WriteHeader(201)
			json.NewEncoder(w).Encode(s)
		case "timeout":
			w.WriteHeader(204)
		}
	default:
		fail(404, "no such "+r.URL.Path)
	}
}

func (f *fakeE2B) process(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	if !strings.HasSuffix(r.URL.Path, "/Start") {
		var in struct {
			Process struct{ Tag string }
			Input   struct{ Stdin []byte }
		}
		json.Unmarshal(body, &in)
		f.mu.Lock()
		defer f.mu.Unlock()
		if strings.HasSuffix(r.URL.Path, "/CloseStdin") {
			f.stdins[in.Process.Tag].Close()
		} else {
			f.stdins[in.Process.Tag].Write(in.Input.Stdin)
		}
		io.WriteString(w, "{}")
		return
	}
	var in struct {
		Tag     string
		Process struct {
			Cmd  string
			Args []string
			Envs map[string]string
		}
	}
	if int(binary.BigEndian.Uint32(body[1:5])) != len(body)-5 || json.Unmarshal(body[5:], &in) != nil {
		f.t.Error("bad frame")
	}
	var mu sync.Mutex
	send := func(flags byte, msg any) {
		mu.Lock()
		defer mu.Unlock()
		b, _ := json.Marshal(msg)
		w.Write(append(binary.BigEndian.AppendUint32([]byte{flags}, uint32(len(b))), b...))
		w.(http.Flusher).Flush()
	}
	event := func(kind string, v any) { send(0, map[string]any{"event": map[string]any{kind: v}}) }
	cmd := exec.Command(in.Process.Cmd, in.Process.Args...)
	cmd.Env = os.Environ()
	for k, v := range in.Process.Envs {
		cmd.Env = append(cmd.Env, k+"="+v)
	}
	stdin, _ := cmd.StdinPipe()
	f.mu.Lock()
	f.stdins[in.Tag] = stdin
	f.mu.Unlock()
	cmd.Stdout = writerFunc(func(b []byte) { event("data", map[string]any{"stdout": b}) })
	cmd.Stderr = writerFunc(func(b []byte) { event("data", map[string]any{"stderr": b}) })
	if err := cmd.Start(); err != nil {
		send(2, map[string]any{"error": map[string]any{"code": "not_found", "message": err.Error()}})
		return
	}
	event("start", map[string]any{"pid": 1})
	cmd.Wait()
	end := map[string]any{"exited": cmd.ProcessState.Exited()}
	if c := cmd.ProcessState.ExitCode(); c != 0 { // protobuf leaves out zeros
		end["exitCode"] = c
	}
	event("end", end)
	send(2, map[string]any{})
}

type writerFunc func([]byte)

func (f writerFunc) Write(b []byte) (int, error) { f(b); return len(b), nil }

func setupE2B(t *testing.T) (*commands, *fakeE2B, *bytes.Buffer) {
	f, out := &fakeE2B{t: t, stdins: map[string]io.WriteCloser{}}, &bytes.Buffer{}
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	t.Setenv("E2B_API_KEY", "key")
	t.Setenv("E2B_API_URL", srv.URL)
	t.Setenv("E2B_SANDBOX_URL", srv.URL)
	e, err := newE2B("t", out)
	if err != nil {
		t.Fatal(err)
	}
	e.poll = time.Millisecond
	return &commands{provider: e, atespace: "t", out: out, errOut: out}, f, out
}

func pushImage(t *testing.T, c v1.Config) string {
	srv := httptest.NewServer(registry.New())
	t.Cleanup(srv.Close)
	image := strings.TrimPrefix(srv.URL, "http://") + "/app:1"
	img, err := mutate.Config(empty.Image, c)
	if err != nil {
		t.Fatal(err)
	}
	ref, err := name.ParseReference(image)
	if err != nil {
		t.Fatal(err)
	}
	if err := remote.Write(ref, img); err != nil {
		t.Fatal(err)
	}
	return image
}

func e2bSpec(image, name string) createSpec {
	return createSpec{image: image, name: name, cpu: "1", memory: "1Gi", keep: "memory", count: 1}
}

func (f *fakeE2B) state(name string) (out string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, s := range f.sandboxes {
		if m, _ := s["metadata"].(map[string]any); m["doze-name"] == name {
			out += s["state"].(string)
		}
	}
	return out
}

func TestE2BLifecycle(t *testing.T) {
	c, f, out := setupE2B(t)
	ctx := t.Context()
	f.sandboxes = []map[string]any{{"sandboxID": "other", "state": "running", "metadata": map[string]any{}},
		{"sandboxID": "elsewhere", "state": "running", "metadata": map[string]any{"doze-atespace": "u", "doze-name": "web-1"}}}
	image := pushImage(t, v1.Config{Cmd: []string{"serve", "it's"}, Env: []string{"A=b=c"}, WorkingDir: "/srv"})
	f.busy = 2
	s := e2bSpec(image, "web")
	s.count = 3
	if err := c.create(ctx, s); err != nil {
		t.Fatal(err, out)
	}
	if f.state("web-2") != "paused" || f.state("web-3") != "paused" || len(f.builds) != 1 {
		t.Fatal(f.sandboxes, f.builds)
	}
	b := f.builds[0]
	if steps := fmt.Sprint(b.Steps); b.StartCmd != `'serve' 'it'\''s'` || !strings.Contains(steps, "{ENV [A b=c]} {USER [root]} {WORKDIR [/srv]}") || !strings.Contains(b.FromImage, "@sha256:") {
		t.Fatalf("%+v", b)
	}
	if err := c.create(ctx, e2bSpec(image, "web-1")); err == nil || !strings.Contains(out.String(), "already exists") || len(f.builds) != 1 {
		t.Fatal(err, out)
	}
	if err := c.resume(ctx, []string{"web-2"}, nil); err != nil || f.state("web-2") != "running" {
		t.Fatal(err)
	}
	out.Reset()
	if err := c.ls(ctx); err != nil || strings.Count(out.String(), "\n") != 4 || !strings.Contains(out.String(), "web-3  suspended") {
		t.Fatal(err, out)
	}
	if err := c.suspend(ctx, []string{"web-*"}); err != nil || f.state("web-2") != "paused" {
		t.Fatal(err)
	}
	if err := c.delete(ctx, []string{"*"}, true, nil); err != nil || len(f.sandboxes) != 2 {
		t.Fatal("touched sandboxes that aren't its own", err, f.sandboxes)
	}
}

func TestE2BBuilds(t *testing.T) {
	c, f, out := setupE2B(t)
	image := pushImage(t, v1.Config{Cmd: []string{"/bin/sh"}, User: "app"})
	s := e2bSpec(image, "a")
	s.command = []string{"broken"}
	if err := c.create(t.Context(), s); err == nil || !strings.Contains(err.Error(), "unsupported image") || len(f.sandboxes) != 0 {
		t.Fatal(err)
	}
	if err := c.create(t.Context(), e2bSpec(image, "a")); err != nil || len(f.builds) != 2 { // the template exists, unbuilt
		t.Fatal(err, f.builds)
	}
	if b := f.builds[1]; b.StartCmd != "" || !strings.Contains(fmt.Sprint(b.Steps), "{USER [app]}") || !strings.Contains(out.String(), "only starts a shell") {
		t.Fatalf("%+v %s", b, out)
	}
	for _, change := range []func(*createSpec){func(s *createSpec) { s.cpu = "500m" }, func(s *createSpec) { s.memory = "64Mi" },
		func(s *createSpec) { s.keep = "files" }, func(s *createSpec) { s.from = "v1" }} {
		s := e2bSpec(image, "b")
		change(&s)
		if err := c.create(t.Context(), s); err == nil || !strings.HasPrefix(err.Error(), "E2B ") {
			t.Errorf("%+v: %v", s, err)
		}
	}
}

func TestE2BNamesStayUnique(t *testing.T) {
	c, f, out := setupE2B(t)
	f.racer = true
	if c.create(t.Context(), e2bSpec(pushImage(t, v1.Config{}), "a")) == nil || !strings.Contains(out.String(), "already exists") || f.state("a") != "running" {
		t.Fatal(out, f.sandboxes)
	}
}

func TestE2BExec(t *testing.T) {
	c, f, _ := setupE2B(t)
	f.sandboxes = []map[string]any{{"sandboxID": "sb1", "state": "running", "metadata": map[string]any{"doze-atespace": "t", "doze-name": "a"}}}
	run := func(stdin io.Reader, env []string, command ...string) (string, error) {
		a, err := c.one(t.Context(), "a")
		if err != nil {
			t.Fatal(err)
		}
		var out, errOut bytes.Buffer
		p, err := c.provider.Exec(t.Context(), a, env, command, stdin, &out, &errOut)
		if err != nil {
			t.Fatal(err)
		}
		err = <-p.done
		return out.String() + "|" + errOut.String(), err
	}
	said, err := run(strings.NewReader("typed"), []string{"V=1 2"}, "sh", "-c", `cat; echo " $V"; echo oops >&2; exit 7`)
	var code exitCode
	if !errors.As(err, &code) || code != 7 || said != "typed 1 2\n|oops\n" {
		t.Fatal(err, said)
	}
	if _, err := run(nil, nil, "true"); err != nil {
		t.Fatal(err)
	}
	if _, err := run(nil, nil, "no-such-command"); err == nil || !strings.Contains(err.Error(), "E2B: ") {
		t.Fatal(err)
	}
	if _, err := run(nil, nil, "sh", "-c", "kill -9 $$"); !errors.As(err, &code) || code != 137 {
		t.Fatal(err)
	}
}

func TestProviderChoice(t *testing.T) {
	t.Setenv("E2B_API_KEY", "")
	for name, want := range map[string]string{"e2b": "E2B_API_KEY", "modal": "must be substrate or e2b"} {
		t.Setenv("DOZE_PROVIDER", name)
		if err := run(t.Context(), []string{"ls"}); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v", name, err)
		}
	}
}
