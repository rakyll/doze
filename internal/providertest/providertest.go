// Package providertest helps to test providers against fake servers.
package providertest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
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
	"github.com/rakyll/doze/internal/cli"
	"github.com/rakyll/doze/internal/provider"
)

type WriterFunc func([]byte)

func (f WriterFunc) Write(b []byte) (int, error) { f(b); return len(b), nil }

func PushImage(t *testing.T, c v1.Config) string {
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

func Spec(image, name string) provider.Spec {
	return provider.Spec{Image: image, Name: name, CPU: "1", Memory: "1Gi", Keep: "rootfs"}
}

// Sandbox is a sandbox at any of the fake providers below. They follow the
// providers' published definitions, and run commands on this machine.
type Sandbox struct {
	Id, State, Image string
	Program          []string
	Starts           int // of the program
	Create           map[string]any
	next             string // the state it is moving to
	changing         int    // reads until it gets there
}

type Process struct {
	Cmd       *exec.Cmd
	Stdin     io.WriteCloser
	Out, Err  io.Reader
	Exited    chan struct{}
	OutputEnd sync.WaitGroup
}

// Cloud is what a fake provider has.
type Cloud struct {
	Mu        sync.Mutex
	T         *testing.T
	Sandboxes map[string]*Sandbox
	Processes []*Process
	Imports   []string
}

// NewCloud returns an empty one. What still runs in it ends with the test.
func NewCloud(t *testing.T, close func()) *Cloud {
	f := &Cloud{T: t, Sandboxes: map[string]*Sandbox{}}
	t.Cleanup(func() {
		f.Mu.Lock()
		for _, p := range f.Processes {
			p.Cmd.Process.Kill()
		}
		f.Mu.Unlock()
		close()
	})
	return f
}

func (f *Cloud) Start(command []string, env map[string]string) (int, *Process, error) {
	p := &Process{Cmd: exec.Command(command[0], command[1:]...), Exited: make(chan struct{})}
	p.Cmd.Env = os.Environ()
	for k, v := range env {
		p.Cmd.Env = append(p.Cmd.Env, k+"="+v)
	}
	p.Stdin, _ = p.Cmd.StdinPipe()
	p.Out, _ = p.Cmd.StdoutPipe()
	p.Err, _ = p.Cmd.StderrPipe()
	if err := p.Cmd.Start(); err != nil {
		return 0, nil, err
	}
	p.OutputEnd.Add(2)
	go func() { p.OutputEnd.Wait(); p.Cmd.Wait(); close(p.Exited) }()
	f.Mu.Lock()
	defer f.Mu.Unlock()
	f.Processes = append(f.Processes, p)
	return len(f.Processes), p, nil
}

// Change starts to move a sandbox to a state, and settled finishes that later.
func (f *Cloud) Change(s *Sandbox, via, to string) { s.State, s.next, s.changing = via, to, 2 }

func (f *Cloud) Settled(s *Sandbox) string {
	if s.State == "suspending" || s.State == "stopping" || s.State == "pending" {
		if s.changing--; s.changing < 0 {
			s.State = s.next
		}
	}
	return s.State
}

func Answer(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}

// CheckLifecycle does what every provider has to support. others are sandboxes
// that aren't this atespace's, among them u/web-1.
func CheckLifecycle(t *testing.T, c *cli.Commands, f *Cloud, out *bytes.Buffer, s provider.Spec, others int) {
	t.Helper()
	ctx := t.Context()
	states := func() string {
		actors, err := c.Provider.List(ctx)
		if err != nil {
			t.Fatal(err)
		}
		slices.SortFunc(actors, func(a, b provider.Actor) int { return strings.Compare(a.Name, b.Name) })
		said := ""
		for _, a := range actors {
			said += a.Name + "=" + string(a.State) + " "
		}
		return said
	}
	for _, s.Name = range []string{"web-1", "web-2"} {
		if err := c.Create(ctx, s); err != nil {
			t.Fatal(err, out)
		}
	}
	if got := states(); got != "web-1=paused web-2=paused " {
		t.Fatal(got)
	}
	s.Name = "web-1"
	if err := c.Create(ctx, s); err == nil || !strings.Contains(out.String(), "web-1  already exists") {
		t.Fatal(err, out)
	}
	if _, err := c.Started(ctx, "web-1"); err != nil || states() != "web-1=running web-2=paused " {
		t.Fatal(err, out, states())
	}
	out.Reset()
	if err := c.Ls(ctx); err != nil || strings.Count(out.String(), "\n") != 4 || !strings.Contains(out.String(), "t/web-1 ") || !strings.Contains(out.String(), "u/web-1 ") || !strings.Contains(out.String(), "app:1") || strings.Contains(out.String(), "sha256") {
		t.Fatal(err, out)
	}
	if err := c.Exec(ctx, "web-2", nil, []string{"sh", "-c", "exit 4"}); err == nil || err.Error() != "exit code 4" || states() != "web-1=running web-2=running " {
		t.Fatal(err, out, states())
	}
	if err := c.Pause(ctx, []string{"web-*"}); err != nil || states() != "web-1=paused web-2=paused " {
		t.Fatal(err, out, states())
	}
	if _, err := c.One(ctx, "nope"); err == nil || !strings.Contains(err.Error(), "no actor named") {
		t.Fatal(err)
	}
	if err := c.Delete(ctx, []string{"*"}, true, nil); err != nil || len(f.Sandboxes) != others {
		t.Fatal(err, f.Sandboxes)
	}
	if err := c.Provider.Delete(ctx, "web-1"); err != nil {
		t.Fatal("deleting twice:", err)
	}
}

// CheckExec runs commands in the running actor a.
func CheckExec(t *testing.T, c *cli.Commands) {
	t.Helper()
	begin := func(stdin io.Reader, env []string, command ...string) (*provider.Process, *bytes.Buffer, *bytes.Buffer) {
		a, err := c.One(t.Context(), "a")
		if err != nil {
			t.Fatal(err)
		}
		var out, errOut bytes.Buffer
		p, err := c.Provider.Exec(t.Context(), a, env, command, stdin, &out, &errOut)
		if err != nil {
			t.Fatal(err)
		}
		return p, &out, &errOut
	}
	var code provider.ExitCode
	p, out, errOut := begin(strings.NewReader("typed"), []string{"V=1 2"}, "sh", "-c", `cat; echo " $V"; echo oops >&2; exit 7`)
	if err := <-p.Done; !errors.As(err, &code) || code != 7 || out.String() != "typed 1 2\n" || errOut.String() != "oops\n" {
		t.Fatalf("%v %q %q", err, out, errOut)
	}
	p, _, _ = begin(nil, nil, "true")
	if err := <-p.Done; err != nil {
		t.Fatal(err)
	}
	p, _, _ = begin(nil, nil, "no-such-command")
	if err := <-p.Done; err == nil || !strings.Contains(err.Error(), "no-such-command") {
		t.Fatal(err)
	}
	p, _, _ = begin(nil, nil, "sh", "-c", "kill -9 $$")
	if err := <-p.Done; !errors.As(err, &code) || code != 137 {
		t.Fatal(err)
	}
	checkCp(t, c)
	// Stopping to wait doesn't hang on a command that goes on.
	a, _ := c.One(t.Context(), "a")
	ctx, cancel := context.WithCancel(t.Context())
	p, err := c.Provider.Exec(ctx, a, nil, []string{"sleep", "5"}, nil, io.Discard, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Signal("INT"); err != nil { // finds nothing where there is no /proc
		t.Fatal(err)
	}
	time.AfterFunc(100*time.Millisecond, cancel)
	select {
	case <-p.Done:
	case <-time.After(3 * time.Second):
		t.Fatal("still waits after being canceled")
	}
}

// CheckRefusals makes sure that what a provider can't do fails with its name.
func CheckRefusals(t *testing.T, c *cli.Commands, s provider.Spec, changes ...func(*provider.Spec)) {
	t.Helper()
	for _, change := range append(changes, func(s *provider.Spec) { s.From = "v1" }, func(s *provider.Spec) { s.Keep = "workspace" }) {
		s := s
		change(&s)
		if err := c.Create(t.Context(), s); err == nil || !strings.HasPrefix(err.Error(), c.Provider.Name()+" ") {
			t.Errorf("%+v: %v", s, err)
		}
	}
}

// checkCp copies a directory there and back. The fakes run commands on this
// machine, so both sides are local directories.
func checkCp(t *testing.T, c *cli.Commands) {
	t.Helper()
	t.Setenv("COPYFILE_DISABLE", "1") // macOS's tar would add files
	src, there, back := t.TempDir(), t.TempDir(), t.TempDir()
	binary := make([]byte, 100_000)
	for i := range binary {
		binary[i] = byte(i * i >> 3)
	}
	long := strings.Repeat("d", 90) + "/" + strings.Repeat("e", 120)
	os.MkdirAll(filepath.Join(src, filepath.Dir(long)), 0o755)
	os.WriteFile(filepath.Join(src, long), binary, 0o755)
	os.WriteFile(filepath.Join(src, "it's empty"), nil, 0o600)
	os.Symlink("it's empty", filepath.Join(src, "link"))
	cp := func(args ...string) {
		t.Helper()
		a, err := cli.ParseCp(args)
		if err == nil {
			err = c.Cp(t.Context(), a)
		}
		if err != nil {
			t.Fatal(args, err)
		}
	}
	cp(src, "a:"+there+"/new")
	cp("a:"+there+"/new/.", back)
	cp("a:"+there+"/new/"+long, back+"/one")
	for _, name := range []string{long, "one"} {
		got, err := os.ReadFile(filepath.Join(back, name))
		if err != nil || !bytes.Equal(got, binary) {
			t.Fatal(name, err, len(got))
		}
		if info, _ := os.Stat(filepath.Join(back, name)); info.Mode() != 0o755 {
			t.Fatal(info.Mode())
		}
	}
	if to, err := os.Readlink(filepath.Join(back, "link")); err != nil || to != "it's empty" {
		t.Fatal(to, err)
	}
	if info, err := os.Stat(filepath.Join(back, "link")); err != nil || info.Size() != 0 || info.Mode() != 0o600 {
		t.Fatal(info, err)
	}
}

// CheckNetwork creates an actor with each kind of network policy. got returns
// what the provider was asked for, for the actor with that name.
func CheckNetwork(t *testing.T, c *cli.Commands, s provider.Spec, got func(name string) any, none, some, all string) {
	t.Helper()
	for name, tc := range map[string]struct {
		network provider.Network
		want    string
	}{
		"net-none": {provider.Network{}, none},
		"net-some": {provider.Network{Hosts: []string{"*.b.com", "a.com"}}, some},
		"net-all":  {provider.Network{Any: true}, all},
	} {
		s.Name, s.Network = name, tc.network
		if err := c.Create(t.Context(), s); err != nil {
			t.Fatal(err)
		}
		b, err := json.Marshal(got(name))
		if err != nil || string(b) != tc.want {
			t.Errorf("%s: %s %v", name, b, err)
		}
		if err := c.Delete(t.Context(), []string{name}, false, nil); err != nil {
			t.Fatal(err)
		}
	}
}

// CheckSizes checks a rounding of sizes, both written as CPU and memory.
func CheckSizes(t *testing.T, size func(cpu, mem int64) (int64, int64), sizes map[string]string) {
	t.Helper()
	for asked, want := range sizes {
		var s provider.Spec
		s.CPU, s.Memory, _ = strings.Cut(asked, " ")
		cpu, mem := size(s.Limits())
		if got := provider.FormatCPU(cpu) + " " + provider.FormatMemory(mem); got != want {
			t.Errorf("%s became %s, not %s", asked, got, want)
		}
		if cpu2, mem2 := size(cpu, mem); cpu2 != cpu || mem2 != mem {
			t.Errorf("%s is rounded again, to %d %d", want, cpu2, mem2)
		}
	}
}
