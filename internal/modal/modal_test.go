package modal

import (
	"bytes"
	"context"
	"encoding/base64"
	"fmt"
	"io"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	v1 "github.com/google/go-containerregistry/pkg/v1"
	pb "github.com/modal-labs/modal-client/go/proto/modal_proto"
	"github.com/rakyll/doze/internal/cli"
	"github.com/rakyll/doze/internal/provider"
	"github.com/rakyll/doze/internal/providertest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// fake is behind Modal's own SDK.
type fake struct {
	*providertest.Cloud
	pb.UnimplementedModalClientServer
	url    string
	layers [][]string
	all    bool // the apps were listed
}

// fakeRouter runs commands in Modal's sandboxes.
type fakeRouter struct {
	*providertest.Cloud
	pb.UnimplementedTaskCommandRouterServer
}

func (f *fake) AuthTokenGet(context.Context, *pb.AuthTokenGetRequest) (*pb.AuthTokenGetResponse, error) {
	return pb.AuthTokenGetResponse_builder{Token: jwt(time.Hour)}.Build(), nil
}

func jwt(d time.Duration) string {
	return "e30." + base64.RawURLEncoding.EncodeToString(fmt.Appendf(nil, `{"exp":%d}`, time.Now().Add(d).Unix())) + ".x"
}

func (f *fake) AppGetOrCreate(_ context.Context, r *pb.AppGetOrCreateRequest) (*pb.AppGetOrCreateResponse, error) {
	f.Mu.Lock()
	defer f.Mu.Unlock()
	if r.GetObjectCreationType() == pb.ObjectCreationType_OBJECT_CREATION_TYPE_CREATE_IF_MISSING {
		f.Imports = append(f.Imports, r.GetAppName())
	}
	if !slices.Contains(f.Imports, r.GetAppName()) {
		return nil, status.Error(codes.NotFound, "no app")
	}
	return pb.AppGetOrCreateResponse_builder{AppId: "ap-" + r.GetAppName()}.Build(), nil
}

func (f *fake) AppList(_ context.Context, r *pb.AppListRequest) (*pb.AppListResponse, error) {
	f.Mu.Lock()
	defer f.Mu.Unlock()
	if r.GetEnvironmentName() != "staging" {
		f.T.Error("lists the apps of another environment", r)
	}
	f.all = true
	out := pb.AppListResponse_builder{}
	for _, name := range []string{"doze-t", "doze-u", "other"} {
		out.Apps = append(out.Apps, pb.AppListResponse_AppListItem_builder{AppId: "ap-" + name, Name: name, State: pb.AppState_APP_STATE_DEPLOYED}.Build())
	}
	return out.Build(), nil
}

func (f *fake) ImageGetOrCreate(_ context.Context, r *pb.ImageGetOrCreateRequest) (*pb.ImageGetOrCreateResponse, error) {
	f.Mu.Lock()
	defer f.Mu.Unlock()
	f.layers = append(f.layers, r.GetImage().GetDockerfileCommands())
	st := pb.GenericResult_GENERIC_STATUS_SUCCESS
	if strings.Contains(strings.Join(r.GetImage().GetDockerfileCommands(), " "), "broken") {
		st = pb.GenericResult_GENERIC_STATUS_FAILURE
	}
	return pb.ImageGetOrCreateResponse_builder{ImageId: fmt.Sprint("im-", len(f.layers)),
		Result: pb.GenericResult_builder{Status: st, Exception: "unsupported image"}.Build()}.Build(), nil
}

func (f *fake) info(name string, s *providertest.Sandbox) *pb.SxSandboxInfo {
	b := pb.SxSandboxInfo_builder{SxId: s.Id, Name: name, AppId: "ap-doze-t", Generation: int64(s.Starts), CreatedAt: timestamppb.Now(),
		CurrentSandboxId: new("sb-" + name), CurrentSessionExpired: s.State != "running",
		ResourceInfo: pb.ResourceInfo_builder{MilliCpu: pb.ResourceInfo_ResourceValue_builder{Value: 1000}.Build(),
			MemoryMb: pb.ResourceInfo_ResourceValue_builder{Value: 1024}.Build()}.Build()}
	if s.Image != "" {
		b.Tags = []*pb.SandboxTag{pb.SandboxTag_builder{TagName: "doze-image", TagValue: s.Image}.Build()}
	}
	return b.Build()
}

func (f *fake) access(s *providertest.Sandbox) *pb.SxSandboxSessionAccess {
	return pb.SxSandboxSessionAccess_builder{Generation: int64(s.Starts), SbId: "sb", TaskId: "ta",
		CommandRouterAccess: pb.CommandRouterAccess_builder{Url: f.url, Jwt: jwt(time.Hour)}.Build()}.Build()
}

func (f *fake) SandboxListPage(_ context.Context, r *pb.SandboxListPageRequest) (*pb.SandboxListPageResponse, error) {
	f.Mu.Lock()
	defer f.Mu.Unlock()
	if f.all && r.GetAppId() == "ap-doze-u" {
		return pb.SandboxListPageResponse_builder{Sandboxes: []*pb.SandboxEntry{
			pb.SandboxEntry_builder{SxSandbox: f.info("web-1", &providertest.Sandbox{State: "paused", Image: "x"})}.Build()}}.Build(), nil
	}
	if r.GetAppId() != "ap-doze-t" {
		f.T.Error("lists another atespace", r)
	}
	if r.GetPageToken() == "" { // the first page has nothing of doze's
		return pb.SandboxListPageResponse_builder{NextPageToken: "2", Sandboxes: []*pb.SandboxEntry{
			pb.SandboxEntry_builder{Sandbox: pb.SandboxInfo_builder{Id: "sb-other"}.Build()}.Build()}}.Build(), nil
	}
	out := pb.SandboxListPageResponse_builder{}
	for name, s := range f.Sandboxes {
		out.Sandboxes = append(out.Sandboxes, pb.SandboxEntry_builder{SxSandbox: f.info(name, s)}.Build())
	}
	return out.Build(), nil
}

func (f *fake) SxSandboxCreate(_ context.Context, r *pb.SxSandboxCreateRequest) (*pb.SxSandboxCreateResponse, error) {
	f.Mu.Lock()
	defer f.Mu.Unlock()
	d := r.GetDefinition()
	if d.GetTimeoutSecs() != 86400 || d.GetIdleTimeoutSecs() != 86400 {
		f.T.Error("Modal would pause this early", d)
	}
	s := &providertest.Sandbox{Id: "sx-" + d.GetName(), State: "running", Image: r.GetTags()[0].GetTagValue(), Program: d.GetEntrypointArgs(), Starts: 1,
		Create: map[string]any{"policy": d.GetOutboundPolicy()}}
	f.Sandboxes[d.GetName()] = s
	return pb.SxSandboxCreateResponse_builder{SxId: s.Id, Sandbox: f.info(d.GetName(), s), Access: f.access(s)}.Build(), nil
}

func (f *fake) find(id string) (string, *providertest.Sandbox) {
	for name, s := range f.Sandboxes {
		if s.Id == id {
			return name, s
		}
	}
	return "", nil
}

func (f *fake) SxSandboxPause(_ context.Context, r *pb.SxSandboxPauseRequest) (*pb.SxSandboxPauseResponse, error) {
	f.Mu.Lock()
	defer f.Mu.Unlock()
	name, s := f.find(r.GetSxId())
	s.State = "paused"
	return pb.SxSandboxPauseResponse_builder{Sandbox: f.info(name, s), Stopped: pb.SxSandboxSessionStopped_builder{Generation: int64(s.Starts)}.Build()}.Build(), nil
}

func (f *fake) SxSandboxResume(_ context.Context, r *pb.SxSandboxResumeRequest) (*pb.SxSandboxResumeResponse, error) {
	f.Mu.Lock()
	defer f.Mu.Unlock()
	name, s := f.find(r.GetSxId())
	if s.State != "running" {
		s.State = "running"
		s.Starts++
	}
	return pb.SxSandboxResumeResponse_builder{Sandbox: f.info(name, s), Access: f.access(s)}.Build(), nil
}

func (f *fake) SxSandboxTerminate(_ context.Context, r *pb.SxSandboxTerminateRequest) (*pb.SxSandboxTerminateResponse, error) {
	f.Mu.Lock()
	defer f.Mu.Unlock()
	name, s := f.find(r.GetSxId())
	delete(f.Sandboxes, name)
	return pb.SxSandboxTerminateResponse_builder{Sandbox: f.info(name, s)}.Build(), nil
}

func (f *fake) SxSandboxSessionWaitStart(_ context.Context, r *pb.SxSandboxSessionWaitStartRequest) (*pb.SxSandboxSessionWaitStartResponse, error) {
	f.Mu.Lock()
	defer f.Mu.Unlock()
	name, s := f.find(r.GetSxId())
	return pb.SxSandboxSessionWaitStartResponse_builder{Sandbox: f.info(name, s), Access: f.access(s)}.Build(), nil
}

// execs has the processes by the ID that the SDK picks.
var execs sync.Map

func (f fakeRouter) TaskExecStart(_ context.Context, r *pb.TaskExecStartRequest) (*pb.TaskExecStartResponse, error) {
	env := map[string]string{}
	for _, s := range r.GetSecretSources() {
		for k, v := range s.GetEnv().GetContents() {
			env[k] = v
		}
	}
	_, p, err := f.Start(r.GetCommandArgs(), env)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	execs.Store(r.GetExecId(), p)
	return &pb.TaskExecStartResponse{}, nil
}

func (f fakeRouter) TaskExecStdinWrite(_ context.Context, r *pb.TaskExecStdinWriteRequest) (*pb.TaskExecStdinWriteResponse, error) {
	p, _ := execs.Load(r.GetExecId())
	p.(*providertest.Process).Stdin.Write(r.GetData())
	if r.GetEof() {
		p.(*providertest.Process).Stdin.Close()
	}
	return &pb.TaskExecStdinWriteResponse{}, nil
}

func (f fakeRouter) TaskExecStdioRead(r *pb.TaskExecStdioReadRequest, s grpc.ServerStreamingServer[pb.TaskExecStdioReadResponse]) error {
	v, _ := execs.Load(r.GetExecId())
	p := v.(*providertest.Process)
	defer p.OutputEnd.Done()
	from := p.Out
	if r.GetFileDescriptor() == pb.TaskExecStdioFileDescriptor_TASK_EXEC_STDIO_FILE_DESCRIPTOR_STDERR {
		from = p.Err
	}
	_, err := io.Copy(providertest.WriterFunc(func(b []byte) { s.Send(pb.TaskExecStdioReadResponse_builder{Data: bytes.Clone(b)}.Build()) }), from)
	return err
}

func (f fakeRouter) TaskExecWait(_ context.Context, r *pb.TaskExecWaitRequest) (*pb.TaskExecWaitResponse, error) {
	v, _ := execs.Load(r.GetExecId())
	p := v.(*providertest.Process)
	<-p.Exited
	if code := int32(p.Cmd.ProcessState.ExitCode()); code >= 0 {
		return pb.TaskExecWaitResponse_builder{Code: &code}.Build(), nil
	}
	return pb.TaskExecWaitResponse_builder{Signal: new(int32(9))}.Build(), nil
}

func setup(t *testing.T) (*cli.Commands, *fake, *bytes.Buffer) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	f := &fake{Cloud: providertest.NewCloud(t, srv.Stop), url: "https://" + l.Addr().String()}
	pb.RegisterModalClientServer(srv, f)
	pb.RegisterTaskCommandRouterServer(srv, fakeRouter{Cloud: f.Cloud})
	go srv.Serve(l)
	for k, v := range map[string]string{"MODAL_SERVER_URL": "http://" + l.Addr().String(), "MODAL_TOKEN_ID": "id", "MODAL_TOKEN_SECRET": "secret",
		"MODAL_IMAGE_BUILDER_VERSION": "2025.06", "MODAL_CONFIG_PATH": t.TempDir() + "/none", "MODAL_LOGLEVEL": "ERROR", "MODAL_ENVIRONMENT": "staging"} {
		t.Setenv(k, v)
	}
	out := &bytes.Buffer{}
	m, err := New("t", out)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(m.Client.Close)
	return &cli.Commands{Provider: m, Atespace: "t", Out: out, ErrOut: out}, f, out
}

func TestModal(t *testing.T) {
	c, f, out := setup(t)
	image := providertest.PushImage(t, v1.Config{Entrypoint: []string{"tini", "--"}, Cmd: []string{"serve"}})
	s := providertest.Spec(image, "a")
	providertest.CheckRefusals(t, c, s, func(s *provider.Spec) { s.Keep = "memory" })
	if err := c.Create(t.Context(), s); err != nil {
		t.Fatal(err, out)
	}
	if got := fmt.Sprint(f.Sandboxes["a"].Program); got != "[tini -- serve]" {
		t.Fatal(got)
	}
	if l := fmt.Sprint(f.layers); !strings.Contains(l, "@sha256:") || !strings.HasSuffix(l, "[FROM base ENTRYPOINT []]]") {
		t.Fatal(l)
	}
	if _, err := c.Started(t.Context(), "a"); err != nil {
		t.Fatal(err, out)
	}
	providertest.CheckExec(t, c)
	if err := c.Delete(t.Context(), []string{"a"}, false, nil); err != nil {
		t.Fatal(err)
	}
	f.Sandboxes["mine"] = &providertest.Sandbox{Id: "sx-mine", State: "running"} // has no tag
	providertest.CheckLifecycle(t, c, f.Cloud, out, s, 1)
}

func TestNetwork(t *testing.T) {
	c, f, _ := setup(t)
	providertest.CheckNetwork(t, c, providertest.Spec(providertest.PushImage(t, v1.Config{}), ""), func(name string) any {
		var routes []string
		for _, r := range f.Sandboxes[name].Create["policy"].(*pb.OutboundPolicy).GetRoutes() {
			routes = append(routes, strings.ReplaceAll(fmt.Sprint(r), " ", ""))
		}
		return routes
	}, `["any:{redirect:{block:{}}}"]`, `["tls:{domains:\"*.b.com\"domains:\"a.com\"}","any:{redirect:{block:{}}}"]`, `null`)
}

func TestSize(t *testing.T) {
	providertest.CheckSizes(t, size, map[string]string{"1 1Gi": "1 1Gi", "100m 64Mi": "125m 128Mi", "500m 512Mi": "500m 512Mi"})
}
