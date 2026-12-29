package substrate

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"time"

	"github.com/rakyll/doze/internal/provider"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// controlAPI implements api with the control API, inside one atespace.
type controlAPI struct {
	control  ateapipb.ControlClient
	atespace string
}

func (s *controlAPI) ref(name string) *ateapipb.ObjectRef {
	return &ateapipb.ObjectRef{Atespace: s.atespace, Name: name}
}

// all follows page tokens until a list is complete.
func all[T any](page func(*ateapipb.ListOptions) ([]T, string, error)) (out []T, err error) {
	opts := &ateapipb.ListOptions{}
	for {
		items, next, err := page(opts)
		if err != nil {
			return nil, err
		}
		out = append(out, items...)
		if next == "" {
			return out, nil
		}
		opts.PageToken = next
	}
}

func (s *controlAPI) Actors(ctx context.Context, atespace string) ([]*ateapipb.Actor, error) {
	return all(func(o *ateapipb.ListOptions) ([]*ateapipb.Actor, string, error) {
		r, err := s.control.ListActors(ctx, &ateapipb.ListActorsRequest{Atespace: atespace, Options: o})
		return r.GetActors(), r.GetNextPageToken(), err
	})
}

func (s *controlAPI) Templates(ctx context.Context, atespace string) ([]*ateapipb.ActorTemplate, error) {
	return all(func(o *ateapipb.ListOptions) ([]*ateapipb.ActorTemplate, string, error) {
		r, err := s.control.ListActorTemplates(ctx, &ateapipb.ListActorTemplatesRequest{Atespace: atespace, Options: o})
		return r.GetActorTemplates(), r.GetNextPageToken(), err
	})
}

func (s *controlAPI) Workers(ctx context.Context) ([]*ateapipb.Worker, error) {
	return all(func(o *ateapipb.ListOptions) ([]*ateapipb.Worker, string, error) {
		r, err := s.control.ListWorkers(ctx, &ateapipb.ListWorkersRequest{Options: o})
		return r.GetWorkers(), r.GetNextPageToken(), err
	})
}

func (s *controlAPI) Get(ctx context.Context, name string) (*ateapipb.Actor, error) {
	return s.control.GetActor(ctx, &ateapipb.GetActorRequest{Actor: s.ref(name)})
}

func (s *controlAPI) Create(ctx context.Context, name, template, tag string) error {
	a := &ateapipb.Actor{
		Metadata:      &ateapipb.ResourceMetadata{Atespace: s.atespace, Name: name},
		ActorTemplate: s.ref(template),
	}
	if tag != "" {
		a.SourceTag = s.ref(tag)
	}
	_, err := s.control.CreateActor(ctx, &ateapipb.CreateActorRequest{Actor: a})
	return err
}

func (s *controlAPI) Allow(ctx context.Context, name string, n provider.Network) error {
	_, err := s.control.CreateActorEgressPolicy(ctx, &ateapipb.CreateActorEgressPolicyRequest{Actor: s.ref(name),
		EgressPolicy: &ateapipb.EgressPolicy{Metadata: &ateapipb.ResourceMetadata{Atespace: s.atespace, Name: "default"}, Rules: egressRules(n)}})
	return err
}

// egressRules passes TLS through as it is. An https rule would decrypt it, and
// need the image to trust the cluster's certificate.
func egressRules(n provider.Network) []*ateapipb.EgressRule {
	tls := func(hosts ...string) *ateapipb.EgressRule {
		return &ateapipb.EgressRule{TlsPassthrough: &ateapipb.TlsPassthroughRule{Hostnames: hosts, Ports: &ateapipb.Ports{Numbers: []int32{443}}}}
	}
	if n.Any { // Substrate has nothing but HTTP and TLS
		return []*ateapipb.EgressRule{tls("*"), {Http: &ateapipb.HttpRule{Hostnames: []string{"*"}}}}
	}
	return []*ateapipb.EgressRule{tls(n.Hosts...)}
}

func (s *controlAPI) Tags(ctx context.Context, atespace string) ([]*ateapipb.Tag, error) {
	return all(func(o *ateapipb.ListOptions) ([]*ateapipb.Tag, string, error) {
		r, err := s.control.ListTags(ctx, &ateapipb.ListTagsRequest{Atespace: atespace, Options: o})
		return r.GetTags(), r.GetNextPageToken(), err
	})
}

// CreateTag returns once the tag has its own copy of the actor's snapshot.
func (s *controlAPI) CreateTag(ctx context.Context, actor, tag string) error {
	_, err := s.control.CreateTag(ctx, &ateapipb.CreateTagRequest{Tag: &ateapipb.Tag{
		Metadata:    &ateapipb.ResourceMetadata{Atespace: s.atespace, Name: tag},
		Scope:       ateapipb.TagScope_TAG_SCOPE_ATESPACE,
		SourceActor: s.ref(actor),
	}})
	return err
}

func (s *controlAPI) DeleteTag(ctx context.Context, tag string) error {
	_, err := s.control.DeleteTag(ctx, &ateapipb.DeleteTagRequest{Tag: s.ref(tag)})
	return err
}

func (s *controlAPI) Resume(ctx context.Context, name string) error {
	_, err := s.control.ResumeActor(ctx, &ateapipb.ResumeActorRequest{Actor: s.ref(name)})
	return err
}

// Suspend returns once the snapshot is in durable storage.
func (s *controlAPI) Suspend(ctx context.Context, name string) error {
	_, err := s.control.SuspendActor(ctx, &ateapipb.SuspendActorRequest{Actor: s.ref(name),
		Options: &ateapipb.SuspendOptions{Mode: ateapipb.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS}})
	return err
}

func (s *controlAPI) Revert(ctx context.Context, a *ateapipb.Actor) error {
	_, err := s.control.RevertActor(ctx, &ateapipb.RevertActorRequest{Actor: s.ref(a.GetMetadata().GetName()),
		Options: &ateapipb.RevertActorRequest_Options{Version: a.GetMetadata().GetVersion(), Uid: a.GetMetadata().GetUid()}})
	return err
}

// Delete returns once the actor is gone.
func (s *controlAPI) Delete(ctx context.Context, name string) error {
	_, err := s.control.DeleteActor(ctx, &ateapipb.DeleteActorRequest{Actor: s.ref(name)})
	for err == nil {
		if _, err = s.Get(ctx, name); err == nil {
			select {
			case <-ctx.Done():
				err = ctx.Err()
			case <-time.After(200 * time.Millisecond):
			}
		}
	}
	if status.Code(err) == codes.NotFound {
		return nil
	}
	return err
}

// EnsureTemplate creates the atespace and the ActorTemplate for spec if they
// don't exist yet, and returns the template's name.
func (s *controlAPI) EnsureTemplate(ctx context.Context, spec provider.Spec) (_ string, idle bool, err error) {
	image, err := provider.Pin(ctx, spec.Image)
	if err != nil {
		return "", false, err
	}
	if len(spec.Command) == 0 && provider.OnlyShell(provider.ImageProgram(ctx, image)) {
		idle, spec.Command = true, []string{"sleep", "infinity"}
	}
	_, err = s.control.CreateAtespace(ctx, &ateapipb.CreateAtespaceRequest{Atespace: &ateapipb.Atespace{Metadata: &ateapipb.ResourceMetadata{Name: s.atespace}}})
	if err != nil && status.Code(err) != codes.AlreadyExists {
		return "", false, err
	}
	t := template(s.atespace, image, spec)
	_, err = s.control.CreateActorTemplate(ctx, &ateapipb.CreateActorTemplateRequest{ActorTemplate: t})
	if err != nil && status.Code(err) != codes.AlreadyExists {
		return "", false, err
	}
	return t.GetMetadata().GetName(), idle, nil
}

var keeps = map[string]ateapipb.SnapshotFidelity{
	"memory":    ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
	"rootfs":    ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS,
	"workspace": ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES,
}

// template builds the ActorTemplate for spec, named by a hash of its content so
// that actors with the same settings share one.
func template(atespace, image string, spec provider.Spec) *ateapipb.ActorTemplate {
	cpu, mem := spec.Limits()
	t := &ateapipb.ActorTemplate{
		Metadata: &ateapipb.ResourceMetadata{Atespace: atespace},
		Containers: []*ateapipb.Container{{
			Name:         "main",
			Image:        image,
			Command:      spec.Command,
			VolumeMounts: []*ateapipb.VolumeMount{{Name: "workspace", MountPath: "/workspace"}},
			// What package managers and servers that drop privileges need.
			SecurityContext: &ateapipb.SecurityContext{Capabilities: &ateapipb.Capabilities{Add: []string{"SETUID", "SETGID", "CHOWN"}}},
		}},
		Volumes:        []*ateapipb.Volume{{Name: "workspace", DurableDir: &ateapipb.DurableDirVolumeSource{}}},
		SnapshotConfig: &ateapipb.SnapshotConfig{PreferredFidelity: keeps[spec.Keep]},
		Resources:      &ateapipb.ResourceRequirements{Limits: &ateapipb.Resources{CpuMillicores: cpu, MemoryBytes: mem}},
	}
	return nameByContent(t)
}

func nameByContent(t *ateapipb.ActorTemplate) *ateapipb.ActorTemplate {
	b, _ := proto.MarshalOptions{Deterministic: true}.Marshal(t)
	sum := sha256.Sum256(b)
	t.Metadata.Name = "doze-" + hex.EncodeToString(sum[:8])
	return t
}
