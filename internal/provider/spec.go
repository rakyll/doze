package provider

import (
	"cmp"
	"fmt"
	"io"
	"path"
	"regexp"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/api/resource"
)

type Spec struct {
	Image, Name, CPU, Memory string
	Keep                     string // memory, rootfs or workspace
	Command                  []string
	From                     string // a tag, instead of an image
	Resume                   bool   // start right after creating
	Network                  Network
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

// DefaultAtespace is where the names without an atespace are.
const DefaultAtespace = "default"

// FullName is how people write a name: with its atespace, unless that is the
// default one.
func FullName(atespace, name string) string {
	if atespace == DefaultAtespace {
		return name
	}
	return atespace + "/" + name
}

// SplitName is the reverse of FullName. The name is empty in "atespace/".
func SplitName(s string) (atespace, name string, err error) {
	atespace, name, ok := strings.Cut(s, "/")
	if !ok {
		return DefaultAtespace, s, nil
	}
	if strings.Contains(name, "/") {
		return "", "", fmt.Errorf("%q must look like name or atespace/name", s)
	}
	return atespace, name, ValidName("atespace", atespace)
}

// SplitNames takes the atespace off names, which must all have the same one.
func SplitNames(full []string) (atespace string, names []string, err error) {
	for i, s := range full {
		a, name, err := SplitName(s)
		if err != nil {
			return "", nil, err
		}
		if name == "" {
			return "", nil, fmt.Errorf("%q has no name in it", s)
		}
		if i > 0 && a != atespace {
			return "", nil, fmt.Errorf("%s and %s are in different atespaces, %s and %s; a command works in one at a time", full[0], s, atespace, a)
		}
		atespace, names = a, append(names, name)
	}
	return atespace, names, nil
}

func (s Spec) Validate() error {
	cpu, mem := s.Limits() // zero when they don't parse
	switch {
	case cpu <= 0:
		return fmt.Errorf("--cpu %q is not a CPU amount; try 500m or 2", s.CPU)
	case mem <= 0:
		return fmt.Errorf("--memory %q is not a memory amount; try 512Mi or 4Gi", s.Memory)
	case !slices.Contains([]string{"memory", "rootfs", "workspace"}, s.Keep):
		return fmt.Errorf("--keep %q must be memory, rootfs or workspace", s.Keep)
	case s.Name != "":
		return ValidName("actor", s.Name)
	}
	return nil
}

var notNameChar = regexp.MustCompile(`[^a-z0-9]+`)

// ActorName is the name to create the actor with: the explicit one, or else
// one from the image or tag with the lowest free number, such as golang-1.
func (s Spec) ActorName(taken map[string]bool) string {
	if s.Name != "" {
		return s.Name
	}
	ref, _, _ := strings.Cut(cmp.Or(s.From, s.Image), "@")
	ref, _, _ = strings.Cut(path.Base(ref), ":")
	base := strings.Trim(notNameChar.ReplaceAllString(strings.ToLower(ref), "-"), "-")
	base = cmp.Or(strings.TrimRight(base[:min(len(base), 50)], "-"), "actor")
	for i := 1; ; i++ {
		if n := fmt.Sprintf("%s-%d", base, i); !taken[n] {
			return n
		}
	}
}

// Fit adapts spec to a provider that always saves the same, keep, and only has
// some sizes. round returns the nearest size that is no smaller, and log gets a
// message if that is another. It fails if keep is less than what spec asks for.
func (s Spec) Fit(log io.Writer, provider, keep string, round func(cpuMilli, memBytes int64) (int64, int64)) (cpuMilli, memBytes int64, err error) {
	switch {
	case s.From != "":
		return 0, 0, fmt.Errorf("%s doesn't support create --from", provider)
	case s.Keep != keep && !(s.Keep == "rootfs" && keep == "memory"): // which has all files too
		return 0, 0, fmt.Errorf("%s doesn't support --keep %s, only %s", provider, s.Keep, keep)
	}
	cpu, mem := s.Limits()
	cpuMilli, memBytes = round(cpu, mem)
	if cpuMilli != cpu || memBytes != mem {
		fmt.Fprintf(log, "%s has no size with %s CPU and %s of memory, so the actor gets %s CPU and %s.\n", provider,
			FormatCPU(cpu), FormatMemory(mem), FormatCPU(cpuMilli), FormatMemory(memBytes))
	}
	return cpuMilli, memBytes, nil
}

// RoundUp returns the lowest multiple of step that is at least n.
func RoundUp(n, step int64) int64 { return (n + step - 1) / step * step }
