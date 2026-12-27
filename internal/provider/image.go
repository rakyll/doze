package provider

import (
	"context"
	"fmt"
	"path"
	"strings"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/remote"
)

// Pin resolves a tag to a digest, which Substrate requires, using the
// credentials docker would use.
func Pin(ctx context.Context, image string) (string, error) {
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

// ImageProgram returns what the image runs by default, or nil if that can't be read.
func ImageProgram(ctx context.Context, image string) []string {
	c, err := ImageConfig(ctx, image)
	if err != nil {
		return nil
	}
	return append(c.Entrypoint, c.Cmd...)
}

func ImageConfig(ctx context.Context, image string) (c v1.Config, err error) {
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

// OnlyShell reports whether argv is an interactive shell or interpreter, which
// exits at once when there is nobody to type into it.
func OnlyShell(argv []string) bool {
	if len(argv) == 0 {
		return false
	}
	switch path.Base(argv[len(argv)-1]) {
	case "sh", "ash", "bash", "dash", "zsh", "python", "python3", "node", "irb", "jshell":
		return true
	}
	return false
}
