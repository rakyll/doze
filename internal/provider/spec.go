package provider

import (
	"cmp"
	"errors"
	"fmt"
	"path"
	"regexp"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/api/resource"
)

type Spec struct {
	Image, Name, CPU, Memory, Keep string
	Command                        []string
	Count                          int
	From                           string // a tag, instead of an image
	Resume                         bool   // start right after creating
}

func (s Spec) Limits() (cpuMilli, memBytes int64) {
	cpu, _ := resource.ParseQuantity(s.CPU)
	mem, _ := resource.ParseQuantity(s.Memory)
	return cpu.MilliValue(), mem.Value()
}

func FormatCPU(milli int64) string {
	return resource.NewMilliQuantity(milli, resource.DecimalSI).String()
}

func FormatMemory(b int64) string {
	if b >= 1<<30 && b%(1<<30) != 0 {
		return fmt.Sprintf("%.1fGi", float64(b)/(1<<30))
	}
	return resource.NewQuantity(b, resource.BinarySI).String()
}

var label = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$`)

func ValidName(kind, s string) error {
	if !label.MatchString(s) {
		return fmt.Errorf("%s name %q must be 1 to 63 lowercase letters, digits or dashes", kind, s)
	}
	return nil
}

func (s Spec) Validate() error {
	cpu, mem := s.Limits() // zero when they don't parse
	switch {
	case s.Count < 1:
		return errors.New("-n must be at least 1")
	case cpu <= 0:
		return fmt.Errorf("--cpu %q is not a CPU amount; try 500m or 2", s.CPU)
	case mem <= 0:
		return fmt.Errorf("--memory %q is not a memory amount; try 512Mi or 4Gi", s.Memory)
	case !slices.Contains([]string{"memory", "files", "volumes"}, s.Keep):
		return fmt.Errorf("--keep %q must be memory, files or volumes", s.Keep)
	case s.Name != "":
		return ValidName("actor", s.Name)
	}
	return nil
}

var notNameChar = regexp.MustCompile(`[^a-z0-9]+`)

// Names picks actor names. An explicit name is used as is for one actor;
// otherwise actors get the lowest free numbers: golang-1, golang-2.
func (s Spec) Names(taken map[string]bool) []string {
	base := s.Name
	if base == "" {
		ref, _, _ := strings.Cut(cmp.Or(s.From, s.Image), "@")
		ref, _, _ = strings.Cut(path.Base(ref), ":")
		base = strings.Trim(notNameChar.ReplaceAllString(strings.ToLower(ref), "-"), "-")
		base = strings.TrimRight(base[:min(len(base), 50)], "-")
		if base == "" {
			base = "actor"
		}
	} else if s.Count == 1 {
		return []string{base}
	}
	var out []string
	for i := 1; len(out) < s.Count; i++ {
		if n := fmt.Sprintf("%s-%d", base, i); !taken[n] {
			out = append(out, n)
		}
	}
	return out
}

// OnlyKeeps fails unless spec asks for what a provider can save.
func (s Spec) OnlyKeeps(provider, keep string) error {
	switch {
	case s.From != "":
		return fmt.Errorf("%s doesn't support create --from", provider)
	case s.Keep == keep:
		return nil
	case keep == "files":
		return fmt.Errorf("%s can't save running processes, only files, so it needs --keep files; the actor's program then starts over with every resume", provider)
	}
	return fmt.Errorf("%s doesn't support --keep %s, only %s", provider, s.Keep, keep)
}
