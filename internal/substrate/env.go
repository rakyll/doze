package substrate

import (
	"context"
	"slices"
	"strings"

	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// SetEnv moves an actor to a copy of its template with env added, because
// Substrate keeps variables in templates, and templates can't change.
func (s *controlAPI) SetEnv(ctx context.Context, a *ateapipb.Actor, env []string) error {
	old, err := s.control.GetActorTemplate(ctx, &ateapipb.GetActorTemplateRequest{ActorTemplate: a.GetActorTemplate()})
	if err != nil {
		return err
	}
	t := withEnv(old, env)
	_, err = s.control.CreateActorTemplate(ctx, &ateapipb.CreateActorTemplateRequest{ActorTemplate: t})
	if err != nil && status.Code(err) != codes.AlreadyExists {
		return err
	}
	a = proto.CloneOf(a)
	a.ActorTemplate = &ateapipb.ObjectRef{Atespace: t.GetMetadata().GetAtespace(), Name: t.GetMetadata().GetName()}
	_, err = s.control.UpdateActor(ctx, &ateapipb.UpdateActorRequest{Actor: a})
	return err
}

func withEnv(t *ateapipb.ActorTemplate, env []string) *ateapipb.ActorTemplate {
	t = proto.CloneOf(t)
	t.Metadata = &ateapipb.ResourceMetadata{Atespace: t.GetMetadata().GetAtespace()}
	t.Status = nil
	for _, c := range t.GetContainers()[:min(1, len(t.GetContainers()))] { // the one exec uses
		for _, e := range env {
			name, value, _ := strings.Cut(e, "=")
			c.Env = slices.DeleteFunc(c.Env, func(v *ateapipb.EnvVar) bool { return v.GetName() == name })
			c.Env = append(c.Env, &ateapipb.EnvVar{Name: name, Value: value})
		}
		slices.SortFunc(c.Env, func(a, b *ateapipb.EnvVar) int { return strings.Compare(a.GetName(), b.GetName()) })
	}
	return nameByContent(t)
}
