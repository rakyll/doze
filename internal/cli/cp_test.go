package cli

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/rakyll/doze/internal/provider"
)

func TestParseCp(t *testing.T) {
	for args, want := range map[string]CpArgs{
		"x dev:/y":       {Atespace: "default", Actor: "dev", Local: "x", Remote: "/y", Upload: true},
		"dev: .":         {Atespace: "default", Actor: "dev", Local: ".", Remote: "."},
		"x team/dev:/y":  {Atespace: "team", Actor: "dev", Local: "x", Remote: "/y", Upload: true},
		"team/dev:/y x":  {Atespace: "team", Actor: "dev", Local: "x", Remote: "/y"},
		"./t/a:b dev:/y": {Atespace: "default", Actor: "dev", Local: "./t/a:b", Remote: "/y", Upload: true},
		"./a:b dev:-c":   {Atespace: "default", Actor: "dev", Local: "./a:b", Remote: "./-c", Upload: true},
	} {
		if got, err := ParseCp(strings.Fields(args)); err != nil || got != want {
			t.Errorf("%s: %+v %v", args, got, err)
		}
	}
	for _, args := range []string{"x", "x y", "a:x b:y", "x y a:z", "Bad_Name:x y", "a/b/c:x y", "team/:x y", ":x y"} {
		if _, err := ParseCp(strings.Fields(args)); err == nil {
			t.Errorf("accepted %s", args)
		}
	}
}

// local runs commands on this machine.
type local struct{ provider.Provider }

func (local) List(context.Context) ([]provider.Actor, error) {
	return []provider.Actor{{Name: "a", State: provider.StateRunning}}, nil
}

func (local) Get(context.Context, string) (provider.Actor, error) {
	return provider.Actor{Name: "a", State: provider.StateRunning}, nil
}

func (local) Exec(ctx context.Context, _ provider.Actor, _, command []string, stdin io.Reader, out, errOut io.Writer) (*provider.Process, error) {
	cmd := exec.CommandContext(ctx, command[0], command[1:]...)
	cmd.Stdin, cmd.Stdout, cmd.Stderr = stdin, out, errOut
	cmd.WaitDelay = time.Second
	done := make(chan error, 1)
	go func() {
		err := cmd.Run()
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			err = provider.ExitCode(exit.ExitCode())
		}
		done <- err
	}()
	return &provider.Process{Done: done, Signal: func(string) error { return nil }}, nil
}

func TestCpDestinations(t *testing.T) {
	t.Setenv("COPYFILE_DISABLE", "1")
	for _, tc := range []struct{ src, dst, want string }{ // want is a file, or an error in ()
		{"f", "dir", "dir/f"},
		{"f", "dir/", "dir/f"},
		{"f", "new", "new"},
		{"f", "old", "old"},
		{"f", "new/", "(directory)"},
		{"f", "old/", "(directory)"},
		{"f", "no/new", "(no)"},
		{"tree", "dir", "dir/tree/f"},
		{"tree/", "dir", "dir/tree/f"},
		{"tree/.", "dir", "dir/f"},
		{"tree", "new", "new/f"},
		{"tree", "new/", "new/f"},
		{"tree/.", "new", "new/f"},
		{"tree", "old", "(directory)"},
		{"totree", "new", "new/f"},
		{"totree", "dir", "dir/totree/f"},
		{"missing", "dir", "(no such file|copying failed)"},
	} {
		for _, up := range []bool{true, false} {
			tmp := t.TempDir()
			for _, d := range []string{"tree", "dir"} {
				os.Mkdir(filepath.Join(tmp, d), 0o755)
			}
			os.Chmod(filepath.Join(tmp, "dir"), 0o711)
			os.Symlink("tree", filepath.Join(tmp, "totree"))
			for name, data := range map[string]string{"f": "new", "tree/f": "new", "old": "older"} {
				os.WriteFile(filepath.Join(tmp, name), []byte(data), 0o644)
			}
			src, dst := tmp+"/"+tc.src, "a:"+tmp+"/"+tc.dst
			if !up {
				src, dst = "a:"+src, dst[2:]
			}
			args, err := ParseCp([]string{src, dst})
			if err != nil {
				t.Fatal(err)
			}
			var out bytes.Buffer
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			err = (&Commands{Provider: local{}, Out: &out, ErrOut: &out}).Cp(ctx, args)
			cancel()
			if strings.HasPrefix(tc.want, "(") {
				ok := false
				for _, w := range strings.Split(strings.Trim(tc.want, "()"), "|") {
					ok = ok || err != nil && strings.Contains(err.Error(), w)
				}
				if old, _ := os.ReadFile(tmp + "/old"); !ok || string(old) != "older" {
					t.Errorf("%+v up=%v: %v %s", tc, up, err, &out)
				}
				continue
			}
			got, _ := os.ReadFile(filepath.Join(tmp, tc.want))
			if info, _ := os.Stat(tmp + "/dir"); err != nil || string(got) != "new" || info.Mode().Perm() != 0o711 || out.Len() > 0 {
				t.Errorf("%+v up=%v: %v %q %s", tc, up, err, got, &out)
			}
		}
	}
}

func TestUnpackStaysInside(t *testing.T) {
	for name, entries := range map[string][]tar.Header{
		"dots":     {{Name: "../out", Typeflag: tar.TypeReg}},
		"absolute": {{Name: "/tmp/doze-out", Typeflag: tar.TypeReg}},
		"symlink":  {{Name: "l", Linkname: "..", Typeflag: tar.TypeSymlink}, {Name: "l/out", Typeflag: tar.TypeReg}},
		"dir":      {{Name: "l", Linkname: "..", Typeflag: tar.TypeSymlink}, {Name: "l/", Typeflag: tar.TypeDir}, {Name: "l/out", Typeflag: tar.TypeReg}},
		"hardlink": {{Name: "h", Linkname: "../secret", Typeflag: tar.TypeLink}},
	} {
		var b bytes.Buffer
		w := tar.NewWriter(&b)
		for _, h := range append([]tar.Header{{Name: "./", Typeflag: tar.TypeDir, Mode: 0o755}}, entries...) {
			h.Mode = 0o755
			if err := w.WriteHeader(&h); err != nil {
				t.Fatal(err)
			}
		}
		w.Close()
		tmp := t.TempDir()
		os.WriteFile(tmp+"/secret", nil, 0o600)
		err := (&Commands{ErrOut: io.Discard}).unpack(&b, tmp+"/dst")
		if files, _ := os.ReadDir(tmp); err == nil || len(files) != 2 {
			t.Errorf("%s: %v %v", name, err, files)
		}
	}
	// A link that was there before is replaced, not written through.
	tmp := t.TempDir()
	os.WriteFile(tmp+"/secret", []byte("s"), 0o600)
	os.Mkdir(tmp+"/dst", 0o755)
	os.Symlink("../secret", tmp+"/dst/f")
	var b bytes.Buffer
	w := tar.NewWriter(&b)
	w.WriteHeader(&tar.Header{Name: "./", Typeflag: tar.TypeDir, Mode: 0o755})
	w.WriteHeader(&tar.Header{Name: "./f", Typeflag: tar.TypeReg, Mode: 0o644})
	w.Close()
	if err := (&Commands{}).unpack(&b, tmp+"/dst"); err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(tmp + "/secret"); string(got) != "s" {
		t.Error("wrote through a link")
	}
}
