package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"path"
	"strings"
	"time"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// substrate implements api with the control API, inside one atespace.
type substrate struct {
	control  ateapipb.ControlClient
	atespace string
}

func (s *substrate) ref(name string) *ateapipb.ObjectRef {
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

func (s *substrate) Actors(ctx context.Context) ([]*ateapipb.Actor, error) {
	return all(func(o *ateapipb.ListOptions) ([]*ateapipb.Actor, string, error) {
		r, err := s.control.ListActors(ctx, &ateapipb.ListActorsRequest{Atespace: s.atespace, Options: o})
		return r.GetActors(), r.GetNextPageToken(), err
	})
}

func (s *substrate) Templates(ctx context.Context) ([]*ateapipb.ActorTemplate, error) {
	return all(func(o *ateapipb.ListOptions) ([]*ateapipb.ActorTemplate, string, error) {
		r, err := s.control.ListActorTemplates(ctx, &ateapipb.ListActorTemplatesRequest{Atespace: s.atespace, Options: o})
		return r.GetActorTemplates(), r.GetNextPageToken(), err
	})
}

func (s *substrate) Workers(ctx context.Context) ([]*ateapipb.Worker, error) {
	return all(func(o *ateapipb.ListOptions) ([]*ateapipb.Worker, string, error) {
		r, err := s.control.ListWorkers(ctx, &ateapipb.ListWorkersRequest{Options: o})
		return r.GetWorkers(), r.GetNextPageToken(), err
	})
}

func (s *substrate) Get(ctx context.Context, name string) (*ateapipb.Actor, error) {
	return s.control.GetActor(ctx, &ateapipb.GetActorRequest{Actor: s.ref(name)})
}

func (s *substrate) Create(ctx context.Context, name, template, tag string) error {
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

func (s *substrate) Tags(ctx context.Context) ([]*ateapipb.Tag, error) {
	return all(func(o *ateapipb.ListOptions) ([]*ateapipb.Tag, string, error) {
		r, err := s.control.ListTags(ctx, &ateapipb.ListTagsRequest{Atespace: s.atespace, Options: o})
		return r.GetTags(), r.GetNextPageToken(), err
	})
}

// CreateTag returns once the tag has its own copy of the actor's snapshot.
func (s *substrate) CreateTag(ctx context.Context, actor, tag string) error {
	_, err := s.control.CreateTag(ctx, &ateapipb.CreateTagRequest{Tag: &ateapipb.Tag{
		Metadata:    &ateapipb.ResourceMetadata{Atespace: s.atespace, Name: tag},
		Scope:       ateapipb.TagScope_TAG_SCOPE_ATESPACE,
		SourceActor: s.ref(actor),
	}})
	return err
}

func (s *substrate) DeleteTag(ctx context.Context, tag string) error {
	_, err := s.control.DeleteTag(ctx, &ateapipb.DeleteTagRequest{Tag: s.ref(tag)})
	return err
}

func (s *substrate) Resume(ctx context.Context, name string) error {
	_, err := s.control.ResumeActor(ctx, &ateapipb.ResumeActorRequest{Actor: s.ref(name)})
	return err
}

// Suspend returns once the snapshot is in durable storage.
func (s *substrate) Suspend(ctx context.Context, name string) error {
	_, err := s.control.SuspendActor(ctx, &ateapipb.SuspendActorRequest{Actor: s.ref(name),
		Options: &ateapipb.SuspendOptions{Mode: ateapipb.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS}})
	return err
}

func (s *substrate) Revert(ctx context.Context, name string) error {
	_, err := s.control.RevertActor(ctx, &ateapipb.RevertActorRequest{Actor: s.ref(name)})
	return err
}

// Delete returns once the actor is gone.
func (s *substrate) Delete(ctx context.Context, name string) error {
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
func (s *substrate) EnsureTemplate(ctx context.Context, spec createSpec) (_ string, idle bool, err error) {
	image, err := pin(ctx, spec.image)
	if err != nil {
		return "", false, err
	}
	if len(spec.command) == 0 && onlyShell(program(ctx, image)) {
		idle, spec.command = true, []string{"sleep", "infinity"}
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
	"memory":  ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
	"files":   ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS,
	"volumes": ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES,
}

// template builds the ActorTemplate for spec, named by a hash of its content so
// that actors with the same settings share one.
func template(atespace, image string, spec createSpec) *ateapipb.ActorTemplate {
	cpu, mem := spec.limits()
	t := &ateapipb.ActorTemplate{
		Metadata: &ateapipb.ResourceMetadata{Atespace: atespace},
		Containers: []*ateapipb.Container{{
			Name:         "main",
			Image:        image,
			Command:      spec.command,
			VolumeMounts: []*ateapipb.VolumeMount{{Name: "workspace", MountPath: "/workspace"}},
			// What package managers and servers that drop privileges need.
			SecurityContext: &ateapipb.SecurityContext{Capabilities: &ateapipb.Capabilities{Add: []string{"SETUID", "SETGID", "CHOWN"}}},
		}},
		Volumes:        []*ateapipb.Volume{{Name: "workspace", DurableDir: &ateapipb.DurableDirVolumeSource{}}},
		SnapshotConfig: &ateapipb.SnapshotConfig{PreferredFidelity: keeps[spec.keep]},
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

// pin resolves a tag to a digest, which Substrate requires, using the
// credentials docker would use.
func pin(ctx context.Context, image string) (string, error) {
	ref, err := name.ParseReference(image)
	if err != nil {
		return "", err
	}
	if _, ok := ref.(name.Digest); ok {
		return image, nil
	}
	opts := []remote.Option{remote.WithContext(ctx), remote.WithAuthFromKeychain(authn.DefaultKeychain)}
	var digest string
	if head, err := remote.Head(ref, opts...); err == nil {
		digest = head.Digest.String()
	} else if get, err := remote.Get(ref, opts...); err == nil { // some registries refuse HEAD
		digest = get.Digest.String()
	} else {
		return "", fmt.Errorf("looking up image %s: %w", image, err)
	}
	full := ref.Name()
	if rest, ok := strings.CutPrefix(full, "index.docker.io/"); ok {
		full = "docker.io/" + rest
	}
	return full + "@" + digest, nil
}

// program returns what the image runs by default, or nil if that can't be read.
func program(ctx context.Context, image string) []string {
	c, err := imageConfig(ctx, image)
	if err != nil {
		return nil
	}
	return append(c.Entrypoint, c.Cmd...)
}

func imageConfig(ctx context.Context, image string) (c v1.Config, err error) {
	ref, err := name.ParseReference(image)
	if err != nil {
		return c, err
	}
	img, err := remote.Image(ref, remote.WithContext(ctx), remote.WithAuthFromKeychain(authn.DefaultKeychain))
	if err != nil {
		return c, err
	}
	cfg, err := img.ConfigFile()
	if err != nil {
		return c, err
	}
	return cfg.Config, nil
}

// onlyShell reports whether argv is an interactive shell or interpreter, which
// exits at once when there is nobody to type into it.
func onlyShell(argv []string) bool {
	if len(argv) == 0 {
		return false
	}
	switch path.Base(argv[len(argv)-1]) {
	case "sh", "ash", "bash", "dash", "zsh", "python", "python3", "node", "irb", "jshell":
		return true
	}
	return false
}
