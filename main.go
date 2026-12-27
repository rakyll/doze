// Command doze creates, suspends, resumes and deletes Agent Substrate actors.
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	flag "github.com/spf13/pflag"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
)

const usage = `Create, suspend, resume and delete actors on Agent Substrate.

  doze create <image> [--cpu 1] [--memory 1Gi] [--name web] [-n 3]
                     [--keep memory|files|volumes] [--resume] [-- command...]
  doze create --from <tag> [--name web] [-n 3] [--resume]
  doze ls
  doze logs    <name> [-f] [--tail 20]
  doze exec    <name> [--env NAME=value] [-- command...]
  doze suspend <name>...
  doze resume  <name>... [--env NAME=value]
  doze revert  <name>... [--yes]
  doze delete  <name>... [--yes]
  doze tag     <name> <tag>     save a suspended actor as a tag
  doze tag                      list tags
  doze tag     delete <tag>...  delete tags
  doze local   start|status|stop|delete   run a cluster on this computer

create leaves actors suspended; resume, or create --resume, starts them. An
actor runs its image's own program, or the command after --. Images that only
start a shell, such as alpine or golang, sit idle.
With no command, exec opens a shell. It resumes a suspended actor first, and
leaves it running.
suspend, resume, revert and delete accept patterns, such as 'web-*' (quote them).
revert rolls actors back to their last snapshot, losing later changes, and
leaves them suspended.

Every command also takes:
  -a, --atespace <name>   where the actors live (default "default")
      --context <name>    Kubernetes context (default: the current one)
With exec, put flags before the command.

--env can be repeated, and --env NAME copies the value from your environment.
With exec it is for that command only. With resume the actor keeps it, but only
actors that have no saved state yet, or keep only volumes, can take it: their
program starts over. The values are stored in the actor's template, where
others with access to the cluster may see them.

Actors run on Agent Substrate, unless DOZE_PROVIDER says otherwise:
  DOZE_PROVIDER=e2b   run them on E2B, with the key in E2B_API_KEY. It has no
                      logs, tags, revert, resume --env or --keep other than
                      memory, and suspends actors by itself after an hour.

Set SUBSTRATE_ENDPOINT to the control API's host:port to connect to it directly
instead of through a port-forward.
`

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil {
		var code exitCode
		if errors.As(err, &code) {
			os.Exit(int(code))
		}
		fmt.Fprintln(os.Stderr, "doze:", err)
		os.Exit(1)
	}
}

// parse reports whether help was asked for, and so printed.
func parse(fs *flag.FlagSet, args []string) (help bool, err error) {
	err = fs.Parse(args)
	if errors.Is(err, flag.ErrHelp) {
		return true, nil
	}
	return false, err
}

func newFlags(cmd string) *flag.FlagSet {
	return flag.NewFlagSet("doze "+cmd, flag.ContinueOnError)
}

func run(ctx context.Context, args []string) error {
	if len(args) == 0 || args[0] == "help" || args[0] == "-h" || args[0] == "--help" {
		fmt.Print(usage)
		return nil
	}
	cmd := args[0]
	if cmd == "local" {
		return runLocal(ctx, args[1:])
	}
	atespace, kubeContext := "default", ""
	fs := newFlags(cmd)
	fs.StringVarP(&atespace, "atespace", "a", atespace, "atespace the actors live in")
	fs.StringVar(&kubeContext, "context", "", "Kubernetes context (default: the current one)")
	var spec createSpec
	var yes, follow, deleteTag bool
	var tail int
	var env []string
	switch cmd {
	case "create":
		fs.StringVar(&spec.cpu, "cpu", "1", "CPU limit, such as 500m or 2")
		fs.StringVar(&spec.memory, "memory", "1Gi", "memory limit, such as 512Mi or 4Gi")
		fs.StringVar(&spec.keep, "keep", "memory", "what survives a suspend: memory (files and running processes), files, or volumes (/workspace only)")
		fs.StringVar(&spec.name, "name", "", "actor name (default: from the image)")
		fs.StringVar(&spec.from, "from", "", "start from a tag instead of an image, with its settings")
		fs.IntVarP(&spec.count, "count", "n", 1, "how many to create")
		fs.BoolVar(&spec.resume, "resume", false, "resume the actors right after creating them")
	case "ls":
	case "logs":
		fs.BoolVarP(&follow, "follow", "f", false, "keep printing new output, through suspends and moves")
		fs.IntVar(&tail, "tail", -1, "only the last lines so far (default: all)")
	case "exec":
		fs.StringArrayVarP(&env, "env", "e", nil, "set a variable for the command, as NAME=value")
	case "suspend":
	case "resume":
		fs.StringArrayVarP(&env, "env", "e", nil, "set a variable for the actor from now on, as NAME=value")
	case "revert", "delete":
		fs.BoolVarP(&yes, "yes", "y", false, "don't ask before changing what a pattern matched")
	case "tag":
	default:
		return fmt.Errorf("unknown command %q; run doze help", cmd)
	}
	var rest []string
	var err error
	if cmd == "exec" {
		rest, err = parseExec(fs, args[1:])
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
	if env, err = parseEnv(env); err != nil {
		return err
	}
	if i := fs.ArgsLenAtDash(); cmd == "create" && i >= 0 {
		rest, spec.command = rest[:i], rest[i:]
	}
	if err := validName("atespace", atespace); err != nil {
		return err
	}
	switch {
	case cmd == "create" && spec.from != "":
		if len(rest) > 0 || len(spec.command) > 0 || fs.Changed("cpu") || fs.Changed("memory") || fs.Changed("keep") {
			return errors.New("--from takes the image, command, CPU, memory and --keep from the tag, so they can't be set")
		}
	case cmd == "tag" && deleteTag && len(rest) == 0:
		return errors.New("tag delete needs at least one tag")
	case cmd == "tag" && !deleteTag && len(rest) != 0 && len(rest) != 2:
		return errors.New("tag takes an actor and a tag name, for example: doze tag dev v1")
	case cmd == "create" && len(rest) != 1:
		return errors.New("create takes one image, for example: doze create golang:1.27 --cpu 2 --memory 4Gi")
	case cmd == "ls" && len(rest) != 0:
		return errors.New("ls takes no arguments")
	case cmd == "logs" && len(rest) != 1:
		return errors.New("logs takes one actor name")
	case cmd != "create" && cmd != "ls" && cmd != "tag" && len(rest) == 0:
		return fmt.Errorf("%s needs at least one actor name", cmd)
	}
	if cmd == "create" {
		if spec.from == "" {
			spec.image = rest[0]
		}
		if err := spec.validate(); err != nil {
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
	c := &commands{provider: p, atespace: atespace, out: os.Stdout, errOut: os.Stderr}
	switch cmd {
	case "create":
		return c.create(ctx, spec)
	case "ls":
		return c.ls(ctx)
	case "logs":
		return c.logs(ctx, rest[0], follow, tail)
	case "exec":
		return c.exec(ctx, rest[0], env, rest[1:])
	case "suspend":
		return c.suspend(ctx, rest)
	case "resume":
		return c.resume(ctx, rest, env)
	case "revert":
		return c.revert(ctx, rest, yes, confirm(where))
	case "tag":
		switch {
		case deleteTag:
			return c.deleteTags(ctx, rest)
		case len(rest) == 0:
			return c.listTags(ctx)
		}
		return c.tag(ctx, rest[0], rest[1])
	default:
		return c.delete(ctx, rest, yes, confirm(where))
	}
}

// newProvider sets up the provider that DOZE_PROVIDER names. where says which
// account or cluster that is, for questions.
func newProvider(ctx context.Context, atespace, kubeContext string) (p provider, where string, done func(), err error) {
	switch name := os.Getenv("DOZE_PROVIDER"); name {
	case "", "substrate":
	case "e2b":
		if kubeContext != "" {
			return nil, "", nil, errors.New("--context is for Agent Substrate, and DOZE_PROVIDER is e2b")
		}
		e, err := newE2B(atespace, os.Stderr)
		return e, "E2B", func() {}, err
	default:
		return nil, "", nil, fmt.Errorf("DOZE_PROVIDER %q must be substrate or e2b", name)
	}
	k, err := newKube(kubeContext)
	if err != nil {
		return nil, "", nil, err
	}
	conn, err := connect(ctx, k, os.Getenv("SUBSTRATE_ENDPOINT"))
	if err != nil {
		return nil, "", nil, err
	}
	return newSubstrateProvider(ateapipb.NewControlClient(conn), atespace, k), k.name, func() { conn.Close() }, nil
}

// confirm asks on the terminal, and refuses when there is nobody to ask.
func confirm(cluster string) func(string) (bool, error) {
	return func(question string) (bool, error) {
		if fi, err := os.Stdin.Stat(); err != nil || fi.Mode()&os.ModeCharDevice == 0 {
			return false, errors.New("this needs --yes when there is no terminal to ask on")
		}
		fmt.Fprintf(os.Stderr, "%s on %s? [y/N] ", question, cluster)
		var answer string
		fmt.Scanln(&answer)
		return answer == "y" || answer == "yes", nil
	}
}
