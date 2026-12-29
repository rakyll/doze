<div align="center">

<h1><img src="docs/doze.svg" alt="A sleeping dormouse, the doze mascot" width="96" align="absmiddle" /> doze</h1>

**Create, pause and resume remote sandboxes from your terminal.**

A small CLI to manage resumable sandboxes across different providers: [Agent Substrate](https://github.com/agent-substrate/substrate), [E2B](https://e2b.dev), [Modal](https://modal.com), [Tensorlake](https://tensorlake.ai) and [Vercel Sandbox](https://vercel.com/docs/sandbox). It's perfect for autonomous agents with bash access to control the lifecycle of sandboxes without having to write new code.

</div>

Give `doze` a container image and it creates a sandbox from it, called an actor. Run a command in the actor to start it, pause it when you don't need it, and pick up later with its files intact.

## Quick start

```bash
go install github.com/rakyll/doze/cmd/doze@latest
```

Actors run on Agent Substrate by default, on the cluster in your kubeconfig. You can also use [another provider](#providers).

Create an actor, start it, put it to sleep, and wake it up:

```bash
doze create golang:1.27 --name dev --resume
doze exec dev -- go version
doze pause dev
doze exec dev -- go version            # wakes it up first
```

## Usage

```bash
doze create nginx --name web-1         # create an actor
doze create alpine -- sleep 1000       # run your own command
doze create nginx --resume             # create one and start it right away
doze create node:24 --network net.yaml # let it connect to some hosts
doze ls                                # list actors
doze capacity --cpu 2 --memory 4Gi     # is there room for a new actor?
doze exec web-1                        # open a shell, resuming the actor if needed
doze exec web-1 -- ls /workspace       # or run one command
doze exec web-1 --env DEBUG=1 -- env   # with environment variables
doze cp ./site web-1:/workspace        # copy a file or directory to an actor
doze cp web-1:/etc/nginx .             # or from it
doze pause 'web-*'                     # pause everything that matches
doze tag web-1 v1                      # save a paused actor as a tag
doze create --from v1 --name web-2     # create an actor from it
doze tag                               # list tags
doze tag delete v1                     # delete a tag
doze delete 'web-*'                    # delete, after asking
```

`exec` and `cp` start a paused actor, and leave it running. `cp` follows the rules of `cp -r`. It uses `sh` and `tar` in the actor, and `base64` to copy from it, so the image must have them.

Run `doze help` for all the flags.

### Network access

New actors have no network access. To let one connect to some hosts, list them in a file, and pass it to `doze create` with `--network`:

```yaml
egress:
  allow:
    - github.com
    - "*.npmjs.org"
```

- It works with all providers, and allows HTTPS on port 443 to these hosts.
- `*.npmjs.org` doesn't include `npmjs.org` itself. On Agent Substrate, it only covers one level, such as `registry.npmjs.org`.
- `"*"` on its own allows every host. On Agent Substrate, that is still only HTTP on port 80 and TLS on port 443.
- IP addresses, ports and deny lists aren't supported.
- The policy can't be changed after `create`.

Some providers allow a little more: Tensorlake opens every port of these hosts, and E2B also allows plain HTTP to them, and all traffic to the DNS server 8.8.8.8. On E2B, the image's program first starts while its template is built, before the policy applies.

## Providers

Choose a provider with `DOZE_PROVIDER`, and give `doze` its credentials in the environment:

| Provider | `DOZE_PROVIDER` | Credentials | `--keep` | Pauses by itself |
| --- | --- | --- | --- | --- |
| [Agent Substrate](#agent-substrate) | `substrate` (default) | your kubeconfig | `rootfs`, `memory`, `workspace` | never |
| [E2B](#e2b) | `e2b` | `E2B_API_KEY` | `rootfs`, `memory` | after an hour |
| [Tensorlake](#tensorlake) | `tensorlake` | `TENSORLAKE_API_KEY` | `rootfs`, `memory` | when idle, depending on your plan |
| [Modal](#modal) | `modal` | `MODAL_TOKEN_ID`, `MODAL_TOKEN_SECRET` | `rootfs` | after a day |
| [Vercel Sandbox](#vercel-sandbox) | `vercel` | `VERCEL_TOKEN`, `VERCEL_TEAM_ID`, `VERCEL_PROJECT_ID` | `rootfs` | after 45 minutes |

`create`, `ls`, `exec`, `cp`, `pause` and `delete` work with all of them. Tags and `capacity` need Agent Substrate.

`doze create --keep` chooses what a pause saves:

- `rootfs`, the default: all files. The actor's program starts over with every resume.
- `memory`: all files and running processes, which carry on where they were.
- `workspace`: only `/workspace`. The program starts over.

An actor may be paused at any time, so its program should keep what matters in files. `exec` and `cp` wake it up again.

If a provider doesn't have the CPU and memory you ask for, `doze` rounds them up to a size it has, and tells you.

### Agent Substrate

You need a Kubernetes cluster with Agent Substrate on it; see its [installation guide](https://github.com/agent-substrate/substrate/blob/main/docs/guides/operator-install.md). `doze` uses the current context in your kubeconfig, or the one you pass with `--context`:

```bash
doze create golang:1.27 --name dev --resume
doze exec dev -- go version
```

- `exec` and `cp` need gVisor workers.
- Resuming a crashed actor takes it back to its last snapshot.
- `doze capacity` exits with 1 if there is no room for a new actor. It doesn't reserve anything.

#### Atespaces

Actors and tags live in an atespace, which keeps them apart from others. Outside the one called `default`, put the atespace in front of the name:

```bash
doze create nginx --name myatespace/web-1
doze exec myatespace/web-1 -- ls /
doze cp ./site myatespace/web-1:/workspace
doze pause 'myatespace/web-*'
doze tag myatespace/web-1 myatespace/v1
doze ls                                # lists every atespace
```

`doze ls` and `doze tag` list every atespace. Other commands work in one at a time.

#### Connecting directly

`doze` connects through a port-forward. To connect directly, set the control API's address:

```bash
export SUBSTRATE_ENDPOINT=substrate.example.com:443
```

### E2B

Get an API key from the [E2B dashboard](https://e2b.dev/dashboard), then:

```bash
export DOZE_PROVIDER=e2b
export E2B_API_KEY=...
doze create golang:1.27 --name dev --resume
doze exec dev -- go version
```

- A pause always saves memory, even with `--keep rootfs`, so running processes carry on.
- The first `create` from an image builds a template, which takes longer.
- Private images aren't supported.
- Actors get whole CPUs, and at least 128 MiB of memory.
- For a deployment of your own, also set `E2B_DOMAIN`.

### Tensorlake

Get an API key from [Tensorlake Cloud](https://cloud.tensorlake.ai), then:

```bash
export DOZE_PROVIDER=tensorlake
export TENSORLAKE_API_KEY=...
doze create golang:1.27 --name dev --resume
doze exec dev -- go version
```

- A pause always saves memory, even with `--keep rootfs`, so running processes carry on.
- The first `create` from an image imports it, which takes longer.
- Private images aren't supported.
- Actors get 1 to 8 GiB of memory for each CPU.
- `exec` passes output on line by line, as text, so prompts and binary output don't come through well.

### Modal

Create a token in your [Modal settings](https://modal.com/settings/tokens), then:

```bash
export DOZE_PROVIDER=modal
export MODAL_TOKEN_ID=...
export MODAL_TOKEN_SECRET=...
doze create golang:1.27 --name dev --resume
doze exec dev -- go version
```

- Programs run as root, whatever the image says.
- Private images aren't supported.
- `doze` uses Modal's [persistent sandboxes](https://modal.com/docs/guide/sandbox-persistence), which Modal calls alpha.

### Vercel Sandbox

Create an [access token](https://vercel.com/account/settings/tokens) for your team, and find the IDs of the team and of a project in their settings on Vercel. Then:

```bash
export DOZE_PROVIDER=vercel
export VERCEL_TOKEN=...
export VERCEL_TEAM_ID=team_...
export VERCEL_PROJECT_ID=prj_...
doze create vercel/sandbox/node:24 --name dev --resume
doze exec dev -- node --version
```

- Images must be in [Vercel's registry](https://vercel.com/docs/sandbox/concepts/images): one of Vercel's own, as above, or one you pushed there.
- Vercel Sandbox doesn't run an image's own program, so pass one after `--`. Without one, the actor sits idle, which is fine for `exec`.
- Actors get 1 CPU or an even number, and 2 GiB of memory for each.
- `exec` passes output on as text, so binary output doesn't come through well.
