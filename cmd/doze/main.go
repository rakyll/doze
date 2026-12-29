// Command doze manages resumable sandboxes across different providers.
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/rakyll/doze/internal/cli"
	"github.com/rakyll/doze/internal/e2b"
	"github.com/rakyll/doze/internal/modal"
	"github.com/rakyll/doze/internal/provider"
	"github.com/rakyll/doze/internal/substrate"
	"github.com/rakyll/doze/internal/tensorlake"
	"github.com/rakyll/doze/internal/vercel"
	flag "github.com/spf13/pflag"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
)

const usage = `Manage resumable sandboxes, called actors, on Agent Substrate, E2B, Modal,
Tensorlake and Vercel Sandbox.

  doze create <image> [--cpu 1] [--memory 1Gi] [--name web]
                     [--keep rootfs|memory|workspace] [--network policy.yaml]
                     [--resume] [-- command...]
  doze create --from <tag> [--name web] [--network policy.yaml] [--resume]
  doze ls
  doze capacity [--cpu 1] [--memory 1Gi]   is there room for a new actor?
  doze exec    <name> [--env NAME=value] [-- command...]
  doze cp      <path> <name>:<path>   copy a file or directory to an actor
  doze cp      <name>:<path> <path>   or from it
  doze pause   <name>...
  doze delete  <name>... [--yes]
  doze tag     <name> <tag>     save a paused actor as a tag
  doze tag                      list tags
  doze tag     delete <tag>...  delete tags

create leaves actors paused, unless it has --resume. exec and cp resume a
paused actor first, and leave it running.
capacity exits with 1 if there is no room now. It needs Agent Substrate.
An actor runs its image's own program, or the command after --. Images that only
start a shell, such as alpine or golang, sit idle.
--keep is what a pause saves: rootfs (all files, the default), memory (all files
and running processes) or workspace (only /workspace). Without memory, the
actor's program starts over with every resume.
New actors have no network access. --network takes a YAML file with the hosts
that an actor can connect to, with HTTPS on port 443:
  egress:
    allow:
    - github.com
    - "*.npmjs.org"
"*" on its own allows every host. A policy can't be changed later.
With no command, exec opens a shell.
cp follows the rules of cp -r: it copies into the destination if that is a
directory, and otherwise to that name. dir/. copies what is in dir.
pause and delete accept patterns, such as 'web-*' (quote them).
On Agent Substrate, resuming a crashed actor takes it back to its last snapshot,
losing later changes.

Actors and tags live in an atespace. Outside the one called default, it goes in
front of every name: myatespace/web, 'myatespace/web-*', myatespace/web:/path. A
command works in one atespace at a time, but ls and tag list all of them. create
--name myatespace/ picks a name there. To copy a local file with a colon in its
name, start its path with ./

Every command also takes:
  --context <name>   Kubernetes context (default: the current one)
With exec, put flags before the command.

--env can be repeated, and --env NAME copies the value from your environment.

Actors run on Agent Substrate, unless DOZE_PROVIDER says otherwise:
  DOZE_PROVIDER=e2b         E2B, with E2B_API_KEY
  DOZE_PROVIDER=tensorlake  Tensorlake, with TENSORLAKE_API_KEY
  DOZE_PROVIDER=modal       Modal, with MODAL_TOKEN_ID and MODAL_TOKEN_SECRET
  DOZE_PROVIDER=vercel      Vercel Sandbox, with VERCEL_TOKEN, VERCEL_TEAM_ID and
                            VERCEL_PROJECT_ID; images must be in its registry
E2B and Tensorlake always save memory, even with --keep rootfs. Modal and Vercel
Sandbox can't, so they only have rootfs. None has --keep workspace. All four round
--cpu and --memory up to a size they have, and have no tags. They also
pause actors by themselves after a while: E2B after an hour, Modal after a day,
Vercel Sandbox after 45 minutes, and Tensorlake when idle for as long as your
plan says.

Set SUBSTRATE_ENDPOINT to the control API's host:port to connect to it directly
instead of through a port-forward.
`

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil {
		var code provider.ExitCode
		if errors.As(err, &code) {
			os.Exit(int(code))
		}
		fmt.Fprintln(os.Stderr, "doze:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	if len(args) == 0 || args[0] == "help" || args[0] == "-h" || args[0] == "--help" {
		fmt.Print(usage)
		return nil
	}
	cmd := args[0]
	var kubeContext string
	fs := cli.NewFlags(cmd)
	fs.StringVar(&kubeContext, "context", "", "Kubernetes context (default: the current one)")
	var spec provider.Spec
	var yes, deleteTag bool
	var network string
	var env []string
	switch cmd {
	case "create":
		fs.StringVar(&spec.CPU, "cpu", "1", "CPU limit, such as 500m or 2")
		fs.StringVar(&spec.Memory, "memory", "1Gi", "memory limit, such as 512Mi or 4Gi")
		fs.StringVar(&spec.Keep, "keep", "rootfs", "what survives a pause: memory (all files and running processes), rootfs (all files), or workspace (only /workspace)")
		fs.StringVar(&spec.Name, "name", "", "actor name, or atespace/name (default: from the image)")
		fs.StringVar(&spec.From, "from", "", "start from a tag instead of an image, with its settings")
		fs.StringVar(&network, "network", "", "YAML file with the hosts the actor can connect to (default: none)")
		fs.BoolVar(&spec.Resume, "resume", false, "resume the actor right after creating it")
	case "capacity":
		fs.StringVar(&spec.CPU, "cpu", "1", "CPU limit of the new actor, such as 500m or 2")
		fs.StringVar(&spec.Memory, "memory", "1Gi", "memory limit of the new actor, such as 512Mi or 4Gi")
		spec.Keep = "rootfs"
	case "ls", "cp":
	case "exec":
		fs.StringArrayVarP(&env, "env", "e", nil, "set a variable for the command, as NAME=value")
	case "pause":
	case "delete":
		fs.BoolVarP(&yes, "yes", "y", false, "don't ask before changing what a pattern matched")
	case "tag":
	default:
		return fmt.Errorf("unknown command %q; run doze help", cmd)
	}
	var rest []string
	var err error
	if cmd == "exec" {
		rest, err = cli.ParseExec(fs, args[1:])
	} else {
		err = fs.Parse(args[1:])
		rest = fs.Args()
	}
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if cmd == "tag" && len(rest) > 0 && rest[0] == "delete" {
		deleteTag, rest = true, rest[1:]
	}
	if env, err = cli.ParseEnv(env); err != nil {
		return err
	}
	if i := fs.ArgsLenAtDash(); cmd == "create" && i >= 0 {
		rest, spec.Command = rest[:i], rest[i:]
	}
	var cp cli.CpArgs
	if cmd == "cp" {
		if cp, err = cli.ParseCp(rest); err != nil {
			return err
		}
	}
	switch {
	case cmd == "create" && spec.From != "":
		if len(rest) > 0 || len(spec.Command) > 0 || fs.Changed("cpu") || fs.Changed("memory") || fs.Changed("keep") {
			return errors.New("--from takes the image, command, CPU, memory and --keep from the tag, so they can't be set")
		}
	case cmd == "tag" && deleteTag && len(rest) == 0:
		return errors.New("tag delete needs at least one tag")
	case cmd == "tag" && !deleteTag && len(rest) != 0 && len(rest) != 2:
		return errors.New("tag takes an actor and a tag name, for example: doze tag dev v1")
	case cmd == "create" && len(rest) != 1:
		return errors.New("create takes one image, for example: doze create golang:1.27 --cpu 2 --memory 4Gi")
	case (cmd == "ls" || cmd == "capacity") && len(rest) != 0:
		return fmt.Errorf("%s takes no arguments", cmd)
	case cmd != "create" && cmd != "ls" && cmd != "capacity" && cmd != "tag" && len(rest) == 0:
		return fmt.Errorf("%s needs at least one actor name", cmd)
	}
	atespace := provider.DefaultAtespace
	switch {
	case cmd == "create":
		atespace, err = splitSpec(&spec)
	case cmd == "cp":
		atespace = cp.Atespace
	case cmd == "exec":
		var names []string
		if atespace, names, err = provider.SplitNames(rest[:1]); err == nil {
			rest[0] = names[0]
		}
	case len(rest) > 0:
		atespace, rest, err = provider.SplitNames(rest)
	}
	if err != nil {
		return err
	}
	if cmd == "create" {
		if spec.From == "" {
			spec.Image = rest[0]
		}
		if fs.Changed("network") {
			if spec.Network, err = provider.ReadNetwork(network); err != nil {
				return fmt.Errorf("--network: %w", err)
			}
		}
	}
	if cmd == "create" || cmd == "capacity" {
		if err := spec.Validate(); err != nil {
			return err
		}
	}

	// Canceling this on the way out also ends the port-forward.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	p, where, done, err := newProvider(ctx, atespace, kubeContext)
	if err != nil {
		return err
	}
	defer done()
	c := &cli.Commands{Provider: p, Atespace: atespace, Out: os.Stdout, ErrOut: os.Stderr}
	switch cmd {
	case "create":
		return c.Create(ctx, spec)
	case "ls":
		return c.Ls(ctx)
	case "capacity":
		return c.Capacity(ctx, spec)
	case "exec":
		return c.Exec(ctx, rest[0], env, rest[1:])
	case "cp":
		return c.Cp(ctx, cp)
	case "pause":
		return c.Pause(ctx, rest)
	case "tag":
		switch {
		case deleteTag:
			return c.DeleteTags(ctx, rest)
		case len(rest) == 0:
			return c.ListTags(ctx)
		}
		return c.Tag(ctx, rest[0], rest[1])
	default:
		return c.Delete(ctx, rest, yes, cli.Confirm(where))
	}
}

// splitSpec takes the atespace off the names in spec. An actor is in the same
// one as the tag it is made from.
func splitSpec(spec *provider.Spec) (atespace string, err error) {
	name, from := spec.Name, spec.From
	if atespace, spec.Name, err = provider.SplitName(name); err != nil || from == "" {
		return atespace, err
	}
	tagAtespace, names, err := provider.SplitNames([]string{from})
	if err != nil {
		return "", err
	}
	if name != "" && atespace != tagAtespace {
		return "", fmt.Errorf("--name %s is in the atespace %s, but the tag %s is in %s; an actor must be in its tag's atespace", name, atespace, from, tagAtespace)
	}
	spec.From = names[0]
	return tagAtespace, nil
}

// newProvider sets up the provider that DOZE_PROVIDER names. where says which
// account or cluster that is, for questions.
func newProvider(ctx context.Context, atespace, kubeContext string) (p provider.Provider, where string, done func(), err error) {
	name := os.Getenv("DOZE_PROVIDER")
	if name != "" && name != "substrate" {
		done = func() {}
		switch name {
		case "e2b":
			p, err = e2b.New(atespace, os.Stderr)
		case "modal":
			var m *modal.Provider
			if m, err = modal.New(atespace, os.Stderr); err == nil {
				p, done = m, m.Client.Close
			}
		case "tensorlake":
			p, err = tensorlake.New(atespace, os.Stderr)
		case "vercel":
			p, err = vercel.New(atespace, os.Stderr)
		default:
			return nil, "", nil, fmt.Errorf("DOZE_PROVIDER %q must be substrate, e2b, modal, tensorlake or vercel", name)
		}
		if err == nil && kubeContext != "" {
			err = fmt.Errorf("--context is for Agent Substrate, and DOZE_PROVIDER is %s", name)
		}
		if err != nil {
			return nil, "", nil, err
		}
		return p, p.Name(), done, nil
	}
	k, err := substrate.NewKube(kubeContext)
	if err != nil {
		return nil, "", nil, err
	}
	conn, err := substrate.Connect(ctx, k, os.Getenv("SUBSTRATE_ENDPOINT"))
	if err != nil {
		return nil, "", nil, err
	}
	return substrate.New(ateapipb.NewControlClient(conn), atespace, k), k.Name, func() { conn.Close() }, nil
}
