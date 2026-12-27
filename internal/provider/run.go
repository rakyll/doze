package provider

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// Signaler makes a process's signal function out of a way to run another command
// beside it. mark is in the environment of the process, as signalScript needs.
func Signaler(mark string, run func(ctx context.Context, command []string, out io.Writer) error) func(string) error {
	return func(sig string) error {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		var said bytes.Buffer
		err := run(ctx, []string{"sh", "-c", signalScript, "sh", mark, sig}, &said)
		if err != nil && said.Len() > 0 {
			err = fmt.Errorf("%w: %s", err, bytes.TrimSpace(said.Bytes()))
		}
		return err
	}
}

// EnvMap turns NAME=value entries into a map.
func EnvMap(env []string) map[string]string {
	out := map[string]string{}
	for _, v := range env {
		name, value, _ := strings.Cut(v, "=")
		out[name] = value
	}
	return out
}

// Feed sends doze's input to a command until it ends. end reports that no more
// input follows.
func Feed(ctx context.Context, stdin io.Reader, errOut io.Writer, send func(data []byte, end bool) error) {
	try := func(data []byte, end bool) bool {
		err := send(data, end)
		// Not finding the command only means that it ended first.
		if err != nil && ctx.Err() == nil && !HasStatus(err, http.StatusNotFound) {
			fmt.Fprintln(errOut, "doze: could not send input to the command:", err)
		}
		return err == nil
	}
	buf := make([]byte, 32<<10)
	for {
		n, err := stdin.Read(buf)
		if n > 0 && !try(buf[:n], false) {
			send(nil, true) // don't leave the command waiting for the rest
			return
		}
		if err != nil {
			try(nil, true)
			return
		}
	}
}

// ShellQuote writes a command so that a shell runs exactly that.
func ShellQuote(command []string) string {
	quoted := make([]string, len(command))
	for i, a := range command {
		quoted[i] = "'" + strings.ReplaceAll(a, "'", `'\''`) + "'"
	}
	return strings.Join(quoted, " ")
}

// signalScript signals every process that carries a tag in its environment,
// which includes children. Process IDs reported by runsc can't be used: they
// don't match the ones inside the container.
const signalScript = `for p in /proc/[0-9]*; do grep -q "$1" $p/environ 2>/dev/null && kill -$2 ${p#/proc/}; done; true`
