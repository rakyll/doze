package cli

import (
	"archive/tar"
	"bufio"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"

	"github.com/rakyll/doze/internal/provider"
)

// ErrCpArgs is for a copy that isn't between this machine and one actor.
var ErrCpArgs = errors.New("cp copies between this machine and an actor, for example: doze cp main.go dev:/workspace, or doze cp dev:/workspace/out .")

// CpArgs are the two sides of a copy. Exactly one of them is in the actor.
type CpArgs struct {
	Atespace      string
	Actor         string
	Local, Remote string
	Upload        bool
}

func ParseCp(args []string) (CpArgs, error) {
	if len(args) != 2 {
		return CpArgs{}, ErrCpArgs
	}
	from, fromPath, down := splitRemote(args[0])
	to, toPath, up := splitRemote(args[1])
	if up == down || args[0] == "" || args[1] == "" {
		return CpArgs{}, ErrCpArgs
	}
	a := CpArgs{Actor: from, Local: args[1], Remote: fromPath}
	if up {
		a = CpArgs{Actor: to, Local: args[0], Remote: toPath, Upload: true}
	}
	var err error
	if a.Atespace, a.Actor, err = provider.SplitName(a.Actor); err != nil {
		return CpArgs{}, err
	}
	return a, provider.ValidName("actor", a.Actor)
}

// splitRemote takes name:path and atespace/name:path apart. Any other slash
// before the colon makes it a local path, such as ./a:b.
func splitRemote(s string) (name, p string, ok bool) {
	name, p, ok = strings.Cut(s, ":")
	if !ok {
		return "", "", false
	}
	if strings.Contains(name, "/") {
		_, actor, err := provider.SplitName(name)
		if err != nil || provider.ValidName("actor", actor) != nil {
			return "", "", false
		}
	}
	if p == "" {
		p = "."
	}
	if p[0] == '-' {
		p = "./" + p // not a flag
	}
	return name, p, true
}

// lastName is what a copy of p is called inside a directory. It is "." for
// paths such as . and dir/., whose contents go straight into the directory.
func lastName(p string) string {
	if n := path.Base(p); n != "/" && n != ".." {
		return n
	}
	return "."
}

// Cp copies a file or a directory, with the rules of cp -r: into the
// destination if that is a directory, and otherwise to that name.
func (c *Commands) Cp(ctx context.Context, a CpArgs) error {
	if a.Upload {
		return c.upload(ctx, a)
	}
	return c.download(ctx, a)
}

func (c *Commands) upload(ctx context.Context, a CpArgs) error {
	src, err := filepath.EvalSymlinks(a.Local)
	if err != nil {
		return err
	}
	info, err := os.Stat(src)
	if err != nil {
		return err
	}
	if !info.IsDir() && !info.Mode().IsRegular() {
		return fmt.Errorf("%s is not a file or a directory", a.Local)
	}
	to, err := c.running(ctx, a.Actor)
	if err != nil {
		return err
	}

	trimmed := strings.TrimRight(a.Remote, "/")
	if trimmed == "" {
		trimmed = "/"
	}
	dir, name := path.Dir(trimmed), path.Base(trimmed)
	var kind strings.Builder
	if err := c.runIn(ctx, to, []string{"sh", "-c", kindScript, "sh", trimmed, dir}, nil, &kind); err != nil {
		return err
	}
	switch strings.TrimSpace(kind.String()) {
	case "dir":
		dir, name = trimmed, lastName(filepath.ToSlash(a.Local))
	case "file":
		if info.IsDir() || trimmed != a.Remote {
			return fmt.Errorf("%s in %s is not a directory", a.Remote, c.full(a.Actor))
		}
	case "new":
		if !info.IsDir() && trimmed != a.Remote {
			return fmt.Errorf("%s has no directory %s", c.full(a.Actor), a.Remote)
		}
	default:
		return fmt.Errorf("%s has no directory %s", c.full(a.Actor), dir)
	}

	r, w := io.Pipe()
	packed := make(chan error, 1)
	go func() {
		// Some providers take a request for each write, so make them large.
		b := bufio.NewWriterSize(w, 32<<10)
		err := c.pack(b, src, name)
		if err == nil {
			err = b.Flush()
		}
		w.CloseWithError(err)
		packed <- err
	}()
	err = c.runIn(ctx, to, []string{"tar", "-C", dir, "-xof", "-"}, r, c.Out)
	r.Close()
	packErr := <-packed
	if packErr != nil && !errors.Is(packErr, io.ErrClosedPipe) {
		return packErr // the cause of any error in the actor
	}
	if err == nil && packErr != nil {
		err = fmt.Errorf("%s stopped before the copy was complete", c.full(a.Actor))
	}
	return err
}

// pack writes src as a tar archive in which it is called name.
func (c *Commands) pack(w io.Writer, src, name string) error {
	t := tar.NewWriter(w)
	err := filepath.WalkDir(src, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, p)
		if err != nil {
			return err
		}
		as := path.Join(name, filepath.ToSlash(rel))
		if as == "." {
			return nil // the destination itself, which keeps its permissions
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		link := ""
		switch {
		case info.Mode()&fs.ModeSymlink != 0:
			if link, err = os.Readlink(p); err != nil {
				return err
			}
		case !info.IsDir() && !info.Mode().IsRegular():
			fmt.Fprintf(c.ErrOut, "Skipping %s, which is not a file, directory or link\n", p)
			return nil
		}
		var f *os.File
		if info.Mode().IsRegular() {
			if f, err = os.Open(p); err != nil {
				return err
			}
			defer f.Close()
		}
		h := &tar.Header{Name: as, Linkname: link, Mode: int64(info.Mode().Perm()), ModTime: info.ModTime().Truncate(time.Second),
			Format: tar.FormatGNU} // BusyBox cuts long names short in the default format
		switch {
		case f != nil:
			h.Typeflag, h.Size = tar.TypeReg, info.Size()
		case info.IsDir():
			h.Typeflag, h.Name = tar.TypeDir, as+"/"
		default:
			h.Typeflag = tar.TypeSymlink
		}
		if err := t.WriteHeader(h); err != nil || f == nil {
			return err
		}
		if _, err := io.CopyN(t, f, h.Size); err == io.EOF {
			return fmt.Errorf("%s got shorter while it was copied", p)
		} else if err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return err
	}
	return t.Close()
}

func (c *Commands) download(ctx context.Context, a CpArgs) error {
	dst := a.Local
	info, err := os.Stat(dst)
	switch {
	case err == nil && info.IsDir():
		dst = filepath.Join(dst, lastName(a.Remote))
	case err != nil && !errors.Is(err, fs.ErrNotExist):
		return err
	default:
		if _, err := os.Stat(filepath.Dir(filepath.Clean(dst))); err != nil {
			return err
		}
	}
	from, err := c.running(ctx, a.Actor)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	r, w := io.Pipe()
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		w.CloseWithError(c.runIn(ctx, from, []string{"sh", "-c", packScript, "sh", a.Remote}, nil, w))
	}()
	in := base64.NewDecoder(base64.StdEncoding, r)
	if err = c.unpack(in, dst); err == nil {
		_, err = io.Copy(io.Discard, in) // tar may fail after the last file
	}
	r.Close()
	cancel()
	<-ended
	return err
}

// unpack writes an archive from packScript to dst. The actor may be hostile, so
// nothing in the archive can lead to a write outside dst.
func (c *Commands) unpack(r io.Reader, dst string) error {
	t := tar.NewReader(r)
	h, err := t.Next()
	if err == io.EOF {
		return errors.New("the actor sent nothing; copying from it needs sh, tar and base64 in its image")
	} else if err != nil {
		return err
	}
	if h.Typeflag == tar.TypeReg {
		if strings.HasSuffix(dst, string(filepath.Separator)) {
			return fmt.Errorf("%s is not a directory", dst)
		}
		f, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, h.FileInfo().Mode().Perm())
		if err != nil {
			return err
		}
		_, err = io.Copy(f, t)
		return errors.Join(err, f.Close())
	}
	if h.Typeflag != tar.TypeDir {
		return errors.New("that is not a file or a directory")
	}
	if err := os.Mkdir(dst, h.FileInfo().Mode().Perm()|0o700); err != nil && !errors.Is(err, fs.ErrExist) {
		return err
	}
	root, err := os.OpenRoot(dst)
	if err != nil {
		return err
	}
	defer root.Close()
	readOnly := map[string]fs.FileMode{} // directories, closed once they are full
	for {
		h, err := t.Next()
		if err == io.EOF {
			break
		} else if err != nil {
			return err
		}
		name, perm := path.Clean(h.Name), h.FileInfo().Mode().Perm()
		if h.Typeflag == tar.TypeDir {
			err := root.Mkdir(name, perm|0o700)
			if err == nil && perm&0o700 != 0o700 {
				readOnly[name] = perm
			}
			if errors.Is(err, fs.ErrExist) {
				var info fs.FileInfo
				if info, err = root.Stat(name); err == nil && !info.IsDir() {
					err = fmt.Errorf("%s is not a directory", filepath.Join(dst, name))
				}
			}
			if err != nil {
				return err
			}
			continue
		}
		if h.Typeflag != tar.TypeReg && h.Typeflag != tar.TypeSymlink && h.Typeflag != tar.TypeLink {
			fmt.Fprintf(c.ErrOut, "Skipping %q, which is not a file, directory or link\n", name)
			continue
		}
		// Replace what is there, rather than write through a link.
		if info, err := root.Lstat(name); err == nil && !info.IsDir() {
			if err := root.Remove(name); err != nil {
				return err
			}
		}
		switch h.Typeflag {
		case tar.TypeSymlink:
			err = root.Symlink(h.Linkname, name)
		case tar.TypeLink:
			err = root.Link(path.Clean(h.Linkname), name)
		default:
			var f *os.File
			if f, err = root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, perm); err == nil {
				_, err = io.Copy(f, t)
				err = errors.Join(err, f.Close())
			}
		}
		if err != nil {
			return err
		}
	}
	for name, perm := range readOnly {
		if err := root.Chmod(name, perm); err != nil {
			return err
		}
	}
	return nil
}

// runIn runs a command to its end, and stops it if ctx is canceled.
func (c *Commands) runIn(ctx context.Context, a provider.Actor, command []string, stdin io.Reader, out io.Writer) error {
	life, hangUp := context.WithCancel(context.Background())
	defer hangUp()
	p, err := c.Provider.Exec(life, a, nil, command, stdin, out, c.ErrOut)
	if err != nil {
		return err
	}
	select {
	case err = <-p.Done:
	case <-ctx.Done():
		p.Signal("KILL")
		hangUp()
		<-p.Done
		return provider.ExitCode(130)
	}
	// doze exits silently with an ExitCode, which isn't enough here.
	if code := provider.ExitCode(0); errors.As(err, &code) {
		return fmt.Errorf("copying failed in %s (%s from %s)", c.full(a.Name), code, command[0])
	}
	return err
}

// kindScript says what a path is, given its parent too.
const kindScript = `if [ -d "$1" ]; then echo dir; elif [ -e "$1" ]; then echo file; elif [ -d "$2" ]; then echo new; else echo none; fi`

// packScript writes a file, or a directory's contents, as a tar archive. It is
// in base64 because some providers only pass text on. The rest is there to exit
// with tar's code rather than base64's.
const packScript = `p=$1
[ -h "$p" ] && p=$(readlink -f "$p")
[ -e "$p" ] || { echo "$1: no such file or directory" >&2; exit 1; }
if [ -d "$p" ]; then cd "$p" && set -- .; else cd "$(dirname "$p")" && set -- "./$(basename "$p")"; fi || exit 1
exec 4>&1
code=$({ { tar -cf - "$1" 3>&- 4>&-; echo $? >&3; } | base64 >&4; } 3>&1)
exit $code`
