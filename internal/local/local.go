// Package local runs an Agent Substrate cluster on this computer.
package local

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/rakyll/doze/internal/cli"
	"github.com/rakyll/doze/internal/provider"
	"github.com/rakyll/doze/internal/substrate"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/kind/pkg/cluster"
	kindcmd "sigs.k8s.io/kind/pkg/cmd"
)

const localUsage = `Run Agent Substrate on this computer, for testing. Needs Docker or Podman.

  doze local start              create the cluster, or start it again
  doze local status
  doze local stop   [--force]   suspend running actors and stop the cluster
  doze local delete [--yes]     delete the cluster and every actor in it

start makes the cluster the current one in your kubeconfig, so other commands
use it. Every command also takes:
      --name <name>   for more than one cluster
`

// nodeImage has to be Kubernetes 1.36 or later, for the certificates Substrate
// uses.
const nodeImage = "kindest/node:v1.36.1@sha256:3489c7674813ba5d8b1a9977baea8a6e553784dab7b84759d1014dbd78f7ebd5"

const nodeConfig = `kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
nodes:
- role: control-plane
featureGates:
  ClusterTrustBundle: true
  ClusterTrustBundleProjection: true
  PodCertificateRequest: true
runtimeConfig:
  "certificates.k8s.io/v1beta1": "true"
networking:
  ipFamily: ipv4
kubeadmConfigPatches:
- |
  kind: KubeletConfiguration
  serializeImagePulls: false
  maxParallelImagePulls: 4
`

func Run(ctx context.Context, args []string) error {
	if len(args) == 0 || args[0] == "help" || args[0] == "-h" || args[0] == "--help" {
		fmt.Print(localUsage)
		return nil
	}
	cmd, name := args[0], ""
	var yes, force bool
	fs := cli.NewFlags("local " + cmd)
	fs.StringVar(&name, "name", "", "which local cluster, when there is more than one")
	switch cmd {
	case "start", "status":
	case "stop":
		fs.BoolVar(&force, "force", false, "stop even if running actors can't be suspended, which crashes them")
	case "delete":
		fs.BoolVarP(&yes, "yes", "y", false, "don't ask")
	default:
		return fmt.Errorf("unknown command %q; run doze local help", "local "+cmd)
	}
	if help, err := cli.Parse(fs, args[1:]); help || err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("local %s takes no arguments; choose a cluster with --name", cmd)
	}
	id, err := localName(name)
	if err != nil {
		return err
	}
	l, err := findLocal(ctx, id)
	if err != nil {
		return err
	}
	switch cmd {
	case "start":
		return l.start(ctx)
	case "status":
		return l.status(ctx)
	case "stop":
		return l.stop(ctx, force)
	default:
		return l.delete(yes, cli.Confirm(l.engine))
	}
}

// localName returns the kind cluster for a --name. All start with doze, so that
// doze can't touch the clusters of other tools.
func localName(name string) (string, error) {
	if name == "" {
		return "doze", nil
	}
	if err := provider.ValidName("cluster", name); err != nil {
		return "", err
	}
	if len(name) > 40 {
		return "", errors.New("cluster names can have at most 40 characters")
	}
	return "doze-" + name, nil
}

// kindCluster is a kind cluster: Kubernetes in one container.
type kindCluster struct {
	name   string
	engine string // docker or podman
	kind   *cluster.Provider
	exists bool
	log    io.Writer
}

func (l *kindCluster) context() string { return "kind-" + l.name }

// command returns the doze command a message should suggest.
func (l *kindCluster) command(verb string) string {
	if n, ok := strings.CutPrefix(l.name, "doze-"); ok {
		return "doze local " + verb + " --name " + n
	}
	return "doze local " + verb
}

// findLocal uses whichever of Docker and Podman runs and has the cluster.
func findLocal(ctx context.Context, name string) (*kindCluster, error) {
	var found *kindCluster
	var problem error
	for _, engine := range []string{"docker", "podman"} {
		h, err := inspectHost(ctx, engine)
		if err != nil {
			continue
		}
		option := cluster.ProviderWithDocker()
		if engine == "podman" {
			option = cluster.ProviderWithPodman()
		}
		l := &kindCluster{name: name, engine: engine, log: os.Stderr,
			kind: cluster.NewProvider(option, cluster.ProviderWithLogger(kindcmd.NewLogger()))}
		names, err := l.kind.List()
		if err != nil {
			return nil, fmt.Errorf("listing clusters in %s: %w", engine, err)
		}
		if l.exists = slices.Contains(names, name); l.exists {
			return l, nil
		}
		if err := h.check(); err != nil {
			problem = cmp.Or(problem, err)
		} else if found == nil {
			found = l
		}
	}
	if found != nil {
		return found, nil
	}
	return nil, cmp.Or(problem, errors.New("a local cluster needs Docker or Podman, and neither is running"))
}

type host struct {
	engine, kernel string
	memory         int64
	rootless       bool
}

func inspectHost(ctx context.Context, engine string) (host, error) {
	format := "{{.KernelVersion}}|{{.MemTotal}}|{{.SecurityOptions}}"
	if engine == "podman" {
		format = "{{.Host.Kernel}}|{{.Host.MemTotal}}|rootless={{.Host.Security.Rootless}}"
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	out, err := engineOutput(ctx, engine, "info", "--format", format)
	if err != nil {
		return host{}, err
	}
	return parseHost(engine, out)
}

func parseHost(engine, out string) (host, error) {
	f := strings.Split(strings.TrimSpace(out), "|")
	if len(f) != 3 || f[0] == "" { // docker prints this much when its daemon is off
		return host{}, fmt.Errorf("%s is not running", engine)
	}
	memory, _ := strconv.ParseInt(f[1], 10, 64)
	return host{engine, f[0], memory, strings.Contains(f[2], "name=rootless") || f[2] == "rootless=true"}, nil
}

// check returns why Substrate can't run here. What can't be read passes.
func (h host) check() error {
	if h.rootless {
		return fmt.Errorf("%s is rootless, and Agent Substrate needs it to run as root", h.engine)
	}
	var major, minor int
	if n, _ := fmt.Sscanf(h.kernel, "%d.%d", &major, &minor); n == 2 && (major < 6 || major == 6 && minor < 8) {
		return fmt.Errorf("%s runs Linux %s, and Agent Substrate needs 6.8 or later", h.engine, h.kernel)
	}
	if h.memory > 0 && h.memory < 4<<30 {
		return fmt.Errorf("%s has %s of memory; Agent Substrate needs 4Gi, and 8Gi is better", h.engine, provider.FormatMemory(h.memory))
	}
	return nil
}

func engineOutput(ctx context.Context, engine string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, engine, args...)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil && stderr.Len() > 0 {
		err = fmt.Errorf("%s %s: %s", engine, args[0], bytes.TrimSpace(stderr.Bytes()))
	}
	return string(out), err
}

func (l *kindCluster) nodes() (names []string, err error) {
	nodes, err := l.kind.ListNodes(l.name)
	for _, n := range nodes {
		names = append(names, n.String())
	}
	if err == nil && len(names) == 0 {
		err = fmt.Errorf("cluster %s has no machine", l.name)
	}
	return names, err
}

func (l *kindCluster) running(ctx context.Context) (bool, error) {
	nodes, err := l.nodes()
	if err != nil {
		return false, err
	}
	out, err := engineOutput(ctx, l.engine, append([]string{"inspect", "--format", "{{.State.Running}}"}, nodes...)...)
	return err == nil && !strings.Contains(out, "false"), err
}

func (l *kindCluster) step(format string, args ...any) { fmt.Fprintf(l.log, format+"\n", args...) }

func (l *kindCluster) start(ctx context.Context) error {
	previous := ""
	if k, err := substrate.NewKube(""); err == nil && k.Name != l.context() {
		previous = k.Name
	}
	wasRunning := false
	if l.exists {
		var err error
		if wasRunning, err = l.running(ctx); err != nil {
			return err
		}
	}
	switch {
	case !l.exists:
		if err := l.create(ctx); err != nil {
			return err
		}
	case !wasRunning:
		l.step("Starting cluster %s", l.name)
		nodes, err := l.nodes()
		if err != nil {
			return err
		}
		if _, err := engineOutput(ctx, l.engine, append([]string{"start"}, nodes...)...); err != nil {
			return err
		}
	}
	// This selects the cluster too, and its port may have changed.
	if err := l.kind.ExportKubeConfig(l.name, "", false); err != nil {
		return fmt.Errorf("updating the kubeconfig: %w", err)
	}
	k, err := substrate.NewKube(l.context())
	if err != nil {
		return err
	}
	if err := waitNodes(ctx, k); err != nil {
		return err
	}
	if err := l.tune(ctx); err != nil {
		return err
	}
	in, err := newInstaller(k, l.log)
	if err != nil {
		return err
	}
	version, err := installed(ctx, k)
	if err != nil {
		return err
	}
	if version == substrateVersion() {
		l.step("Checking Agent Substrate %s", version)
		err = in.repair(ctx)
	} else {
		err = in.install(ctx)
	}
	if err != nil {
		return fmt.Errorf("%w\nRun %s to try again", err, l.command("start"))
	}
	if err := waitWorkers(ctx, k, 2*time.Minute); err != nil {
		return fmt.Errorf("Agent Substrate is running but doesn't work: %w\nRun %s to try again, or %s to start over", err, l.command("start"), l.command("delete"))
	}
	fmt.Printf("Ready. The current Kubernetes context is now %s.\n", l.context())
	if previous != "" {
		fmt.Printf("To use the one from before, add --context %s.\n", previous)
	}
	fmt.Println("Try: doze create alpine --name dev && doze exec dev")
	return nil
}

func (l *kindCluster) create(ctx context.Context) error {
	done := make(chan error, 1)
	go func() {
		done <- l.kind.Create(l.name, cluster.CreateWithNodeImage(nodeImage), cluster.CreateWithRawConfig([]byte(nodeConfig)),
			cluster.CreateWithWaitForReady(2*time.Minute), cluster.CreateWithDisplayUsage(false), cluster.CreateWithDisplaySalutation(false))
	}()
	select {
	case err := <-done:
		if err != nil {
			return fmt.Errorf("creating cluster %s: %w", l.name, err)
		}
		return nil
	case <-ctx.Done():
		// kind can't be interrupted, but it fails once its container is gone.
		l.step("\nStopping, and removing the unfinished cluster")
		l.kind.Delete(l.name, "")
		select {
		case <-done:
		case <-time.After(30 * time.Second):
		}
		if err := l.kind.Delete(l.name, ""); err != nil {
			return err
		}
		return ctx.Err()
	}
}

// tune sets what Substrate's network needs. A restart resets it.
func (l *kindCluster) tune(ctx context.Context) error {
	nodes, err := l.nodes()
	if err != nil {
		return err
	}
	for _, n := range nodes {
		if _, err := engineOutput(ctx, l.engine, "exec", n, "sysctl", "-w", "net.ipv4.conf.all.proxy_arp=1", "fs.inotify.max_user_instances=8192"); err != nil {
			return err
		}
	}
	return nil
}

func waitNodes(ctx context.Context, k *substrate.Kube) error {
	err := provider.Poll(ctx, time.Second, 2*time.Minute, func() (bool, error) {
		nodes, err := k.Client.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
		if err != nil {
			return false, err
		}
		for _, n := range nodes.Items {
			if slices.ContainsFunc(n.Status.Conditions, func(c corev1.NodeCondition) bool {
				return c.Type == corev1.NodeReady && c.Status == corev1.ConditionTrue
			}) {
				return true, nil
			}
		}
		return false, errors.New("its machine is not ready")
	})
	if err != nil {
		return fmt.Errorf("starting Kubernetes: %w", err)
	}
	return nil
}

// dial connects to the control API, across all atespaces.
func dial(ctx context.Context, k *substrate.Kube) (*substrate.Control, func(), error) {
	life, hangUp := context.WithCancel(ctx)
	conn, err := substrate.Connect(life, k, "") // SUBSTRATE_ENDPOINT is for some other cluster
	if err != nil {
		hangUp()
		return nil, nil, err
	}
	return &substrate.Control{Control: ateapipb.NewControlClient(conn)}, func() { conn.Close(); hangUp() }, nil
}

func countWorkers(ctx context.Context, k *substrate.Kube) (int, error) {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	s, hangUp, err := dial(ctx, k)
	if err != nil {
		return 0, err
	}
	defer hangUp()
	w, err := s.Workers(ctx)
	return len(w), err
}

func waitWorkers(ctx context.Context, k *substrate.Kube, limit time.Duration) error {
	return provider.Poll(ctx, 2*time.Second, limit, func() (bool, error) {
		n, err := countWorkers(ctx, k)
		if err == nil && n == 0 {
			err = errors.New("it has no workers")
		}
		return err == nil, err
	})
}

func (l *kindCluster) status(ctx context.Context) error {
	if !l.exists {
		fmt.Printf("There is no local cluster. To create one: %s\n", l.command("start"))
		return nil
	}
	up, err := l.running(ctx)
	if err != nil {
		return err
	}
	fmt.Printf("Cluster    %s, in %s\nContext    %s\n", l.name, l.engine, l.context())
	if !up {
		fmt.Printf("State      stopped; to start it: %s\n", l.command("start"))
		return nil
	}
	fmt.Println("State      running")
	k, err := substrate.NewKube(l.context())
	if err != nil {
		return err
	}
	version, err := installed(ctx, k)
	if err != nil {
		return err
	}
	if version == "" {
		fmt.Printf("Substrate  not installed; to finish: %s\n", l.command("start"))
		return nil
	}
	var problems []string
	for _, w := range workloads {
		if err := unready(ctx, k, w); err != nil {
			problems = append(problems, fmt.Sprintf("  %s: %v", w, err))
		}
	}
	n, err := countWorkers(ctx, k)
	if err != nil {
		problems = append(problems, "  "+err.Error())
	}
	if len(problems) > 0 {
		fmt.Printf("Substrate  %s, not healthy; to repair it: %s\n%s\n", version, l.command("start"), strings.Join(problems, "\n"))
		return nil
	}
	fmt.Printf("Substrate  %s, healthy\nWorkers    %d\n", version, n)
	return nil
}

func (l *kindCluster) stop(ctx context.Context, force bool) error {
	if !l.exists {
		return fmt.Errorf("there is no cluster %s", l.name)
	}
	up, err := l.running(ctx)
	if err != nil {
		return err
	}
	if !up {
		fmt.Println("Already stopped.")
		return nil
	}
	if err := l.suspendAll(ctx); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if !force {
			return fmt.Errorf("not stopping, since running actors would crash: %w\nTo stop anyway: %s --force", err, l.command("stop"))
		}
		l.step("Stopping although running actors will crash: %v", err)
	}
	nodes, err := l.nodes()
	if err != nil {
		return err
	}
	l.step("Stopping cluster %s", l.name)
	if _, err := engineOutput(ctx, l.engine, append([]string{"stop"}, nodes...)...); err != nil {
		return err
	}
	fmt.Printf("Stopped. To start it again: %s\n", l.command("start"))
	return nil
}

func (l *kindCluster) suspendAll(ctx context.Context) error {
	k, err := substrate.NewKube(l.context())
	if err != nil {
		return err
	}
	if version, err := installed(ctx, k); err == nil && version == "" {
		return nil // never finished installing, so there is nothing to lose
	}
	s, hangUp, err := dial(ctx, k)
	if err != nil {
		return err
	}
	defer hangUp()
	all, err := s.Actors(ctx)
	if err != nil {
		return err
	}
	for atespace, names := range awake(all) {
		c := &cli.Commands{Provider: substrate.New(s.Control, atespace, k), Atespace: atespace, Out: l.log, ErrOut: l.log}
		l.step("Suspending actors in %s", atespace)
		if err := c.Suspend(ctx, names); err != nil {
			return err
		}
	}
	return nil
}

// awake returns the actors that stopping the machine would crash, by atespace.
func awake(actors []*ateapipb.Actor) map[string][]string {
	out := map[string][]string{}
	for _, a := range actors {
		switch a.GetStatus().GetState() {
		case ateapipb.ActorState_ACTOR_STATE_SUSPENDED, ateapipb.ActorState_ACTOR_STATE_CRASHED:
			continue
		}
		if m := a.GetMetadata(); !substrate.Uuid.MatchString(m.GetName()) {
			out[m.GetAtespace()] = append(out[m.GetAtespace()], m.GetName())
		}
	}
	return out
}

func (l *kindCluster) delete(yes bool, confirm func(string) (bool, error)) error {
	if !l.exists {
		return fmt.Errorf("there is no cluster %s", l.name)
	}
	if !yes {
		ok, err := confirm("Delete cluster " + l.name + " and every actor in it")
		if err != nil {
			return err
		}
		if !ok {
			return errors.New("nothing deleted")
		}
	}
	if err := l.kind.Delete(l.name, ""); err != nil {
		return fmt.Errorf("deleting cluster %s: %w", l.name, err)
	}
	fmt.Println("Deleted.")
	if k, err := substrate.NewKube(""); err != nil || k.Name == "this cluster" {
		fmt.Println("Your kubeconfig has no current context now. Choose one with --context.")
	}
	return nil
}
