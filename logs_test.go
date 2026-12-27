package main

import (
	"bytes"
	"context"
	"io"
	"strings"
	"testing"
	"time"

	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
)

const uidLabels = `"labels":{"ate.actor.container.name":"main","ate.actor.uid":"u1"}`

func parseAll(t *testing.T, records ...string) string {
	t.Helper()
	var in, out strings.Builder
	for i, r := range records {
		in.WriteString(time.Unix(int64(i+1), 0).UTC().Format(time.RFC3339Nano) + " " + r + "\n")
	}
	r := &logReader{uid: "u1"}
	emit := func(l logLine) { out.WriteString(l.text) }
	r.read(strings.NewReader(in.String()), emit)
	r.read(strings.NewReader(in.String()), emit) // reopening must not repeat anything
	return out.String()
}

func TestLogRecords(t *testing.T) {
	got := parseAll(t,
		`{"level":"INFO","msg":"Handle RPC","actor_uid":"u1"}`,
		`not json u1`,
		`{"labels":{"ate.actor.container.name":"main","ate.actor.uid":"u2"},"message":"someone else","time":"x"}`,
		`{"labels":{"ate.actor.container.name":"_sandbox","ate.actor.uid":"u1"},"message":"sandbox","time":"x"}`,
		`{"labels":{"ate.actor.uid":"u1"},"message":"Actor started","time":"x"}`,
		`{`+uidLabels+`,"message":"I1226 23:52:16.464892    1997 cli.go:282] **************** gVisor ****************","time":"x"}`,
		`{`+uidLabels+`,"message":"I1226 23:52:16.464892    1997 config.go:707] Network: sandbox","time":"x"}`,
		`{`+uidLabels+`,"message":"I1226 23:52:16.464892    1997 cli.go:323] Exiting with status: 0","time":"x"}`,
		`{`+uidLabels+`,"message":"hello","time":"x"}`,
		`{`+uidLabels+`,"message":"I1226 23:52:16.464892    1 mine.go:3] a program that logs like gVisor","time":"x"}`,
		`{`+uidLabels+`,"ate.log.partial":true,"message":"long ","time":"x"}`,
		`{`+uidLabels+`,"message":"line","time":"x"}`,
		`{`+uidLabels+`,"count":12345678901234567890,"message":"j","time":"x"}`,
		`{"ate.actor.exited_container.name":"main","labels":{"ate.actor.uid":"u1"},"message":"Actor container exited","process.exit.code":3,"time":"x"}`,
	)
	want := "hello\nI1226 23:52:16.464892    1 mine.go:3] a program that logs like gVisor\nlong line\n" +
		`{"count":12345678901234567890,"message":"j","time":"x"}` + "\n[program exited with code 3]\n"
	if got != want {
		t.Fatalf("got:\n%s\nwant:\n%s", got, want)
	}
}

func TestLogsMergeWorkersInOrder(t *testing.T) {
	c, f, out := setup(map[string]ateapipb.ActorState{"a": suspended})
	f.pods = []string{"w1", "w2"}
	c.podLogs = func(_ context.Context, p pod, _ time.Time, _ bool) (io.ReadCloser, error) {
		line := func(sec int, s string) string {
			return time.Unix(int64(sec), 0).UTC().Format(time.RFC3339Nano) + ` {"labels":{"ate.actor.container.name":"main","ate.actor.uid":"uid-a"},"message":"` + s + `","time":"x"}` + "\n"
		}
		return io.NopCloser(strings.NewReader(map[string]string{"w1": line(1, "one") + line(3, "three"), "w2": line(2, "two")}[p.name])), nil
	}
	if err := c.logs(t.Context(), "a", false, 2); err != nil || out.String() != "two\nthree\n" {
		t.Fatal(err, out)
	}
}

func TestExitFilter(t *testing.T) {
	for _, tc := range []struct {
		writes []string
		code   int
		want   string
	}{
		{[]string{"oops\n", "command terminated with exit code 7\n"}, 7, "oops\n"},
		{[]string{"no newlinecommand terminated with exit code 7\n"}, 7, "no newline"},
		{[]string{"command terminated with exit code 7\n", "more"}, 0, "command terminated with exit code 7\nmore"},
		{[]string{"command terminated with exit code 7\n"}, 0, "command terminated with exit code 7\n"},
	} {
		var b bytes.Buffer
		f := &exitFilter{w: &b}
		for _, w := range tc.writes {
			f.Write([]byte(w))
		}
		if f.finish(tc.code); b.String() != tc.want {
			t.Errorf("%q: %q", tc.writes, b.String())
		}
	}
}

func TestExecNeverAsksForATerminal(t *testing.T) {
	for _, a := range execArgs(pod{"ns", "p"}, "u", "main", "T=1", []string{"sh"}) {
		if strings.HasPrefix(a, "-") && a != "-root" && strings.Contains(a, "t") {
			t.Fatalf("%q would crash the actor", a)
		}
	}
}
