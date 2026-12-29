package vercel

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rakyll/doze/internal/cli"
	"github.com/rakyll/doze/internal/provider"
	"github.com/rakyll/doze/internal/providertest"
)

type fake struct{ *providertest.Cloud }

func (f fake) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	fail := func(code int, msg string) {
		providertest.Answer(w, code, map[string]any{"error": map[string]any{"message": msg}})
	}
	q := r.URL.Query()
	if r.Header.Get("Authorization") != "Bearer key" || q.Get("teamId") != "team" {
		fail(403, "bad token")
		return
	}
	body, _ := io.ReadAll(r.Body)
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	if len(parts) > 4 && parts[2] == "sessions" && parts[4] == "cmd" {
		f.process(w, r, parts, body)
		return
	}
	f.Mu.Lock()
	defer f.Mu.Unlock()
	show := func(name string, s *providertest.Sandbox) map[string]any {
		return map[string]any{"name": name, "status": f.Settled(s), "currentSessionId": s.Id, "image": "team/project/" + s.Image + "@sha256:0",
			"vcpus": 1, "memory": 2048, "createdAt": time.Now().UnixMilli()}
	}
	switch {
	case r.URL.Path == "/v4/sandboxes":
		var in map[string]any
		json.Unmarshal(body, &in)
		name := in["name"].(string)
		if in["persistent"] != true || in["snapshotExpiration"] != 0.0 || in["projectId"] != "project" {
			f.T.Error("Vercel Sandbox would lose the files", in)
		}
		if f.Sandboxes[name] != nil {
			fail(400, "name taken")
			return
		}
		s := &providertest.Sandbox{Id: "session-" + name, State: "running", Image: in["image"].(string), Create: in}
		f.Sandboxes[name] = s
		providertest.Answer(w, 200, map[string]any{"sandbox": show(name, s)})
	case r.URL.Path == "/v2/sandboxes":
		var all []any
		for name, s := range f.Sandboxes {
			if strings.HasPrefix(name, q.Get("namePrefix")) && q.Get("sortBy") == "name" {
				all = append(all, show(name, s))
			}
		}
		providertest.Answer(w, 200, map[string]any{"sandboxes": all, "pagination": map[string]any{"count": len(all), "next": nil}})
	case parts[2] == "sessions" && parts[4] == "stop":
		for _, s := range f.Sandboxes {
			if s.Id == parts[3] {
				f.Change(s, "stopping", "stopped")
				providertest.Answer(w, 200, map[string]any{"session": map[string]any{}})
				return
			}
		}
		fail(404, "no session")
	case f.Sandboxes[parts[2]] == nil || q.Get("projectId") != "project":
		fail(404, "no sandbox")
	case r.Method == "DELETE":
		if q.Get("deleteOrphanSnapshots") != "true" {
			f.T.Error("leaves snapshots behind")
		}
		delete(f.Sandboxes, parts[2])
		providertest.Answer(w, 200, map[string]any{})
	default:
		s := f.Sandboxes[parts[2]]
		resumed := q.Get("resume") == "true" && s.State != "running"
		if resumed {
			if s.State != "stopped" {
				fail(409, "is "+s.State)
				return
			}
			s.State, s.Id = "running", s.Id+"+"
		}
		providertest.Answer(w, 200, map[string]any{"resumed": resumed, "sandbox": show(parts[2], s)})
	}
}

func (f fake) process(w http.ResponseWriter, r *http.Request, parts []string, body []byte) {
	if len(parts) == 7 && parts[6] == "stdin" {
		var in struct {
			Data  []byte
			Close bool
		}
		if err := json.Unmarshal(body, &in); err != nil || in.Data == nil && !in.Close {
			f.T.Error("bad input", string(body))
		}
		var id int
		fmt.Sscan(parts[5], &id)
		f.Mu.Lock()
		p := f.Processes[id-1]
		f.Mu.Unlock()
		p.Stdin.Write(in.Data)
		if in.Close {
			p.Stdin.Close()
		}
		providertest.Answer(w, 200, map[string]any{"bytesWritten": len(in.Data)})
		return
	}
	var in struct {
		Command           string
		Args              []string
		Env               map[string]string
		Wait, AttachStdin bool
	}
	json.Unmarshal(body, &in)
	if !in.Wait { // the program of an actor
		f.Mu.Lock()
		defer f.Mu.Unlock()
		for _, s := range f.Sandboxes {
			if s.Id != parts[3] {
				continue
			}
			s.Starts++
			cmd := exec.Command(in.Command, in.Args...)
			if env, _ := s.Create["env"].(map[string]any); env != nil {
				cmd.Env = append(os.Environ(), "DOZE_PROGRAM="+env["DOZE_PROGRAM"].(string))
			}
			b, err := cmd.Output()
			if err != nil {
				f.T.Error(err)
			}
			s.Program = append(s.Program, string(b))
		}
		providertest.Answer(w, 200, map[string]any{"command": map[string]any{"id": "x"}})
		return
	}
	id, p, err := f.Start(append([]string{in.Command}, in.Args...), in.Env)
	if err != nil {
		providertest.Answer(w, 400, map[string]any{"error": map[string]any{"message": err.Error()}})
		return
	}
	if !in.AttachStdin {
		p.Stdin.Close()
	}
	w.Header().Set("Content-Type", "application/x-ndjson")
	var mu sync.Mutex
	send := func(v any) {
		mu.Lock()
		defer mu.Unlock()
		json.NewEncoder(w).Encode(v)
		w.(http.Flusher).Flush()
	}
	send(map[string]any{"command": map[string]any{"id": fmt.Sprint(id), "exitCode": nil}})
	stream := func(name string, from io.Reader) {
		defer p.OutputEnd.Done()
		io.Copy(providertest.WriterFunc(func(b []byte) { send(map[string]any{"stream": name, "data": string(b)}) }), from)
	}
	go stream("stderr", p.Err)
	stream("stdout", p.Out)
	<-p.Exited
	code := p.Cmd.ProcessState.ExitCode()
	if code < 0 {
		code = 137
	}
	send(map[string]any{"command": map[string]any{"id": fmt.Sprint(id), "exitCode": code}})
}

func setup(t *testing.T) (*cli.Commands, *providertest.Cloud, *bytes.Buffer) {
	srv, out := httptest.NewUnstartedServer(nil), &bytes.Buffer{}
	f := providertest.NewCloud(t, srv.Close)
	srv.Config.Handler = fake{f}
	srv.Start()
	for k, v := range map[string]string{"VERCEL_TOKEN": "key", "VERCEL_TEAM_ID": "team", "VERCEL_PROJECT_ID": "project", "VERCEL_API_URL": srv.URL} {
		t.Setenv(k, v)
	}
	p, err := New("t", out)
	if err != nil {
		t.Fatal(err)
	}
	p.poll = time.Millisecond
	return &cli.Commands{Provider: p, Atespace: "t", Out: out, ErrOut: out}, f, out
}

func TestVercel(t *testing.T) {
	c, f, out := setup(t)
	f.Sandboxes["other"] = &providertest.Sandbox{State: "running"}
	f.Sandboxes["doze-u--web-1"] = &providertest.Sandbox{State: "running"}
	s := providertest.Spec("app:1", "a")
	s.CPU = "3"
	providertest.CheckRefusals(t, c, s, func(s *provider.Spec) { s.Keep = "memory" },
		func(s *provider.Spec) { s.Image = "ghcr.io/x/y" })
	s.Command = []string{"echo", "it's $HOME"}
	if err := c.Create(t.Context(), s); err != nil || !strings.Contains(out.String(), "gets 4 CPU and 8Gi") {
		t.Fatal(err, out)
	}
	sb := f.Sandboxes["doze-t--a"]
	for range 2 { // the program starts once for each resume
		if _, err := c.Started(t.Context(), "a"); err != nil {
			t.Fatal(err, out)
		}
		if err := c.Provider.Resume(t.Context(), "a"); err != nil { // it already runs
			t.Fatal(err)
		}
		if err := c.Pause(t.Context(), []string{"a"}); err != nil {
			t.Fatal(err, out)
		}
	}
	if sb.Starts != 2 || sb.Program[1] != "it's $HOME\n" {
		t.Fatalf("%+v", sb)
	}
	if _, err := c.Started(t.Context(), "a"); err != nil {
		t.Fatal(err)
	}
	providertest.CheckExec(t, c)
	if err := c.Delete(t.Context(), []string{"a"}, false, nil); err != nil {
		t.Fatal(err)
	}
	s.Command = nil
	providertest.CheckLifecycle(t, c, f, out, s, 2)
}

func TestNetwork(t *testing.T) {
	c, f, _ := setup(t)
	providertest.CheckNetwork(t, c, providertest.Spec("app:1", ""), func(name string) any { return f.Sandboxes["doze-t--"+name].Create["networkPolicy"] },
		`{"mode":"deny-all"}`, `{"allowedDomains":["*.b.com","a.com"],"mode":"custom"}`, `{"mode":"allow-all"}`)
}

func TestSize(t *testing.T) {
	providertest.CheckSizes(t, size, map[string]string{"1 1Gi": "1 1Gi", "500m 1Gi": "1 2Gi", "1 2Gi": "1 2Gi", "1 3Gi": "2 4Gi", "3 1Gi": "4 8Gi", "2 5Gi": "4 8Gi"})
}
