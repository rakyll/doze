// Package modal runs actors on Modal.
package modal

import (
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	modalsdk "github.com/modal-labs/modal-client/go"
	pb "github.com/modal-labs/modal-client/go/proto/modal_proto"
	"github.com/rakyll/doze/internal/provider"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Provider runs actors as persistent Modal sandboxes:
// https://modal.com/docs/guide/sandbox-persistence. Each atespace is a Modal App.
//
// Pausing one saves its files, and resuming it starts its program over. Modal
// calls this alpha, so it may change.
type Provider struct {
	Client *modalsdk.Client
	app    string // appPrefix and the atespace
	log    io.Writer
	// conn is the SDK's connection. The SDK can't tell whether a persistent
	// sandbox is paused, so doze reads that with the call it uses for lists.
	conn atomic.Pointer[grpc.ClientConn]
	// env is the Modal environment the SDK uses, which it doesn't say either.
	env atomic.Pointer[string]
}

const (
	appPrefix = provider.NamePrefix
	imageTag  = "doze-image" // the tag that has the image's name
	// modalLife is how long a sandbox runs before Modal pauses it, idle or not.
	// It is the most that Modal allows.
	life = 24 * time.Hour
)

// New reads the variables, or the file, that Modal's own tools use.
func New(atespace string, log io.Writer) (*Provider, error) {
	m := &Provider{app: appPrefix + atespace, log: log}
	var err error
	m.Client, err = modalsdk.NewClientWithOptions(&modalsdk.ClientParams{GRPCUnaryInterceptors: []grpc.UnaryClientInterceptor{
		func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
			m.conn.CompareAndSwap(nil, cc)
			if r, ok := req.(*pb.AppGetOrCreateRequest); ok {
				env := r.GetEnvironmentName()
				m.env.Store(&env)
			}
			return invoke(ctx, method, req, reply, cc, opts...)
		}}})
	if err != nil {
		return nil, fmt.Errorf("Modal: %w", err)
	}
	return m, nil
}

func (m *Provider) Name() string { return "Modal" }

func toActor(s *pb.SxSandboxInfo) provider.Actor {
	a := provider.Actor{Name: s.GetName(), State: provider.StateRunning, Created: s.GetCreatedAt().AsTime(), Native: s.GetSxId(),
		CPUMilli: int64(s.GetResourceInfo().GetMilliCpu().GetValue()), MemBytes: int64(s.GetResourceInfo().GetMemoryMb().GetValue()) << 20}
	switch {
	case s.GetCurrentSessionExpired():
		a.State = provider.StatePaused
	case !s.HasCurrentSandboxId():
		a.State = provider.StateResuming
	}
	for _, t := range s.GetTags() {
		if t.GetTagName() == imageTag {
			a.Image = t.GetTagValue()
		}
	}
	return a
}

func (m *Provider) List(ctx context.Context) (out []provider.Actor, err error) {
	app, err := m.Client.Apps.FromName(ctx, m.app, nil)
	var none modalsdk.NotFoundError
	if errors.As(err, &none) {
		return nil, nil // nobody made an actor yet
	}
	if err != nil {
		return nil, fmt.Errorf("Modal: %w", err)
	}
	return m.listApp(ctx, app.AppID, m.app)
}

func (m *Provider) ListAll(ctx context.Context) (out []provider.Actor, err error) {
	ids := map[string]string{}                          // by name
	app, err := m.Client.Apps.FromName(ctx, m.app, nil) // also sets conn and env
	var none modalsdk.NotFoundError
	if err == nil {
		ids[m.app] = app.AppID
	} else if !errors.As(err, &none) {
		return nil, fmt.Errorf("Modal: %w", err)
	}
	apps, err := pb.NewModalClientClient(m.conn.Load()).AppList(ctx, pb.AppListRequest_builder{EnvironmentName: *m.env.Load()}.Build())
	if err != nil {
		return nil, fmt.Errorf("Modal: %w", err)
	}
	for _, a := range apps.GetApps() {
		name := cmp.Or(a.GetName(), a.GetDescription())
		if strings.HasPrefix(name, appPrefix) && ids[name] == "" && a.GetState() != pb.AppState_APP_STATE_STOPPED {
			ids[name] = a.GetAppId()
		}
	}
	for name, id := range ids {
		actors, err := m.listApp(ctx, id, name)
		if err != nil {
			return nil, err
		}
		out = append(out, actors...)
	}
	return out, nil
}

func (m *Provider) listApp(ctx context.Context, id, app string) (out []provider.Actor, err error) {
	for token := ""; ; {
		page, err := pb.NewModalClientClient(m.conn.Load()).SandboxListPage(ctx, pb.SandboxListPageRequest_builder{AppId: id, PageToken: token}.Build())
		if err != nil {
			return nil, fmt.Errorf("Modal: %w", err)
		}
		for _, e := range page.GetSandboxes() {
			// Sandboxes without the tag aren't doze's and are left alone.
			if s := e.GetSxSandbox(); s != nil && !s.HasTerminatedAt() {
				if a := toActor(s); a.Name != "" && a.Image != "" {
					a.Atespace = strings.TrimPrefix(app, appPrefix)
					out = append(out, a)
				}
			}
		}
		if token = page.GetNextPageToken(); token == "" {
			return out, nil
		}
	}
}

func (m *Provider) Get(ctx context.Context, name string) (provider.Actor, error) {
	all, err := m.List(ctx)
	if err != nil {
		return provider.Actor{}, err
	}
	for _, a := range all {
		if a.Name == name {
			return a, nil
		}
	}
	return provider.Actor{}, provider.ErrNotFound
}

// size rounds up to what can be asked for. Modal has whole mebibytes.
func size(cpu, mem int64) (int64, int64) {
	return max(cpu, 125), max(provider.RoundUp(mem, 1<<20), 128<<20)
}

// outbound returns the policy for a new sandbox. Every session of it has the
// same one.
func outbound(n provider.Network) *modalsdk.OutboundPolicy {
	if n.Any {
		return nil
	}
	p := &modalsdk.OutboundPolicy{}
	if len(n.Hosts) > 0 {
		p.Routes = append(p.Routes, modalsdk.OutboundRouteTLS{Domains: n.Hosts})
	}
	p.Routes = append(p.Routes, modalsdk.OutboundRouteAny{Redirect: modalsdk.OutboundBlock{}})
	return p
}

func (m *Provider) Prepare(ctx context.Context, s provider.Spec) (create func(context.Context, string) error, idle bool, err error) {
	cpu, mem, err := s.Fit(m.log, "Modal", "rootfs", size)
	if err != nil {
		return nil, false, err
	}
	pinned, err := provider.Pin(ctx, s.Image)
	if err != nil {
		return nil, false, err
	}
	command := s.Command
	if len(command) == 0 {
		c, err := provider.ImageConfig(ctx, pinned)
		if err != nil {
			return nil, false, fmt.Errorf("reading image %s: %w", pinned, err)
		}
		command = append(slices.Clone(c.Entrypoint), c.Cmd...)
		if len(command) == 0 || provider.OnlyShell(command) {
			idle, command = true, []string{"sleep", "infinity"}
		}
	}
	app, err := m.Client.Apps.FromName(ctx, m.app, &modalsdk.AppFromNameParams{CreateIfMissing: true})
	if err != nil {
		return nil, false, fmt.Errorf("Modal: %w", err)
	}
	fmt.Fprintf(m.log, "Preparing %s on Modal. The first time, this can take a while.\n", s.Image)
	// Without its entrypoint, the image runs the command as it is.
	image, err := m.Client.Images.FromRegistry(pinned, nil).DockerfileCommands([]string{"ENTRYPOINT []"}, nil).Build(ctx, app, nil)
	if err != nil {
		return nil, false, fmt.Errorf("Modal: %w", err)
	}
	label, _, _ := strings.Cut(pinned, "@")
	seconds := int(life / time.Second)
	return func(ctx context.Context, name string) error {
		taken := errors.New("already exists")
		if _, err := m.Get(ctx, name); err == nil {
			return taken
		} else if !errors.Is(err, provider.ErrNotFound) {
			return err
		}
		sb, err := m.Client.Sandboxes.Create(ctx, app, image, &modalsdk.SandboxCreateParams{
			Name:    name,
			Command: command,
			CPU:     float64(cpu) / 1000, CPULimit: float64(cpu) / 1000,
			MemoryMiB: int(mem >> 20), MemoryLimitMiB: int(mem >> 20),
			Tags:                   map[string]string{imageTag: label},
			OutboundPolicy:         outbound(s.Network),
			ExperimentalPersistent: true,
			ExperimentalOptions: map[string]any{
				"persistent_sandbox_session_timeout": seconds,
				// Modal doesn't count the actor's own program as activity.
				"persistent_sandbox_session_idle_timeout": seconds,
				"drain_timeout_secs":                      10,
			},
		})
		var exists modalsdk.AlreadyExistsError
		if errors.As(err, &exists) {
			return taken
		}
		if err != nil {
			return err
		}
		// Modal can't make a sandbox that is paused.
		if err := sb.ExperimentalPause(ctx, &modalsdk.SandboxExperimentalPauseParams{Wait: true}); err != nil {
			return fmt.Errorf("was created, but could not be paused, so it may be running: %w", err)
		}
		return nil
	}, idle, nil
}

func (m *Provider) sandbox(ctx context.Context, name string) (*modalsdk.Sandbox, error) {
	a, err := m.Get(ctx, name)
	if err != nil {
		return nil, err
	}
	return m.Client.Sandboxes.FromID(ctx, a.Native.(string), nil)
}

func (m *Provider) Resume(ctx context.Context, name string) error {
	sb, err := m.sandbox(ctx, name)
	if err != nil {
		return err
	}
	return sb.ExperimentalResume(ctx, nil)
}

func (m *Provider) Pause(ctx context.Context, name string) error {
	sb, err := m.sandbox(ctx, name)
	if err != nil {
		return err
	}
	return sb.ExperimentalPause(ctx, &modalsdk.SandboxExperimentalPauseParams{Wait: true})
}

func (m *Provider) Delete(ctx context.Context, name string) error {
	sb, err := m.sandbox(ctx, name)
	if errors.Is(err, provider.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	_, err = sb.Terminate(ctx, nil)
	return err
}

func (m *Provider) Exec(ctx context.Context, a provider.Actor, env, command []string, stdin io.Reader, out, errOut io.Writer) (*provider.Process, error) {
	sb, err := m.Client.Sandboxes.FromID(ctx, a.Native.(string), nil)
	if err != nil {
		return nil, err
	}
	mark := "DOZE_EXEC=" + rand.Text()
	done := make(chan error, 1)
	go func() { done <- start(ctx, sb, append(slices.Clone(env), mark), command, stdin, out, errOut) }()
	return &provider.Process{Done: done, Signal: provider.Signaler(mark, func(ctx context.Context, command []string, out io.Writer) error {
		return start(ctx, sb, nil, command, nil, out, out)
	})}, nil
}

// start runs a command until it ends.
func start(ctx context.Context, sb *modalsdk.Sandbox, env, command []string, stdin io.Reader, out, errOut io.Writer) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	p, err := sb.Exec(ctx, command, &modalsdk.SandboxExecParams{Env: provider.EnvMap(env)})
	if err != nil {
		return err
	}
	// Reading doesn't end with ctx by itself.
	stop := context.AfterFunc(ctx, func() { p.Stdout.Close(); p.Stderr.Close() })
	defer stop()
	if stdin == nil {
		p.Stdin.Close()
	} else {
		go provider.Feed(ctx, stdin, errOut, func(data []byte, end bool) (err error) {
			if end {
				err = p.Stdin.Close()
			} else {
				_, err = p.Stdin.Write(data)
			}
			if c := status.Code(err); c == codes.NotFound || c == codes.FailedPrecondition {
				return &provider.APIError{Status: http.StatusNotFound, Message: err.Error()}
			}
			return err
		})
	}
	copied := make(chan error, 2)
	var mu sync.Mutex // out and errOut may be the same
	go func() { _, err := io.Copy(lockedWriter{&mu, out}, p.Stdout); copied <- err }()
	go func() { _, err := io.Copy(lockedWriter{&mu, errOut}, p.Stderr); copied <- err }()
	for range 2 {
		if err := <-copied; err != nil && ctx.Err() == nil {
			return fmt.Errorf("lost the output of the command, which may still be running: %w", err)
		}
	}
	code, err := p.Wait(ctx, nil)
	if err == nil && code != 0 {
		err = provider.ExitCode(code)
	}
	return err
}

type lockedWriter struct {
	mu *sync.Mutex
	w  io.Writer
}

func (l lockedWriter) Write(b []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.w.Write(b)
}
