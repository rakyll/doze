<div align="center">

<h1><img src="docs/doze.svg" alt="A sleeping dormouse, the doze mascot" width="96" align="absmiddle" /> doze</h1>

**Suspend and resume remote sandboxes from your terminal.**

A small CLI to manage resumable sandboxes across different providers: [Agent Substrate](https://github.com/agent-substrate/substrate), [E2B](https://e2b.dev), [Modal](https://modal.com), [Tensorlake](https://tensorlake.ai) and [Vercel Sandbox](https://vercel.com/docs/sandbox). It's perfect for autonomous agents to control the lifecycle of sandboxes without having to write new code.

</div>

Give `doze` a container image and it creates a sandbox from it, called an actor. Run a command in the actor to start it, suspend it when you don't need it, and pick up later with its files intact, and its running processes too where the [provider](#providers) can save them.

## Quick start

```bash
go install github.com/rakyll/doze/cmd/doze@latest
```

Actors run on Agent Substrate by default, on the cluster in your kubeconfig. You can also use [another provider](#providers).

Create an actor, start it, put it to sleep, and wake it up:

```bash
doze create golang:1.27 --name dev --resume
doze exec dev -- go version
doze suspend dev
doze exec dev -- go version            # wakes it up first
```

## Usage

```bash
doze create nginx --name web-1         # create an actor
doze create alpine -- sleep 1000       # run your own command
doze create nginx --resume             # create one and start it right away
doze ls                                # list actors
doze logs web-1 -f                     # follow an actor's output
doze exec web-1                        # open a shell, resuming the actor if needed
doze exec web-1 -- ls /workspace       # or run one command
doze exec web-1 --env DEBUG=1 -- env   # with environment variables
doze cp ./site web-1:/workspace        # copy a file or directory to an actor
doze cp web-1:/etc/nginx .             # or from it
doze suspend 'web-*'                   # suspend everything that matches
doze revert web-1                      # roll back to the last snapshot, for example after a crash; exec starts it again
doze tag web-1 v1                      # save a suspended actor as a tag
doze create --from v1 --name web-2     # create an actor from it
doze tag                               # list tags
doze tag delete v1                     # delete a tag
doze delete 'web-*'                    # delete, after asking
```

`exec` and `cp` start a suspended actor, and leave it running. `cp` follows the rules of `cp -r`. It uses `sh` and `tar` in the actor, and `base64` to copy from it, so the image must have them. On Agent Substrate, both need gVisor workers.

By default, a suspend saves memory and files. On Agent Substrate, use `doze create --keep files` to save only files, or `--keep volumes` to save only `/workspace`.

`doze` reaches Agent Substrate through a port-forward. To connect directly, set its address:

```bash
export SUBSTRATE_ENDPOINT=substrate.example.com:443
```

## Providers

Choose a provider with `DOZE_PROVIDER`, and give `doze` its credentials in the environment:

| `DOZE_PROVIDER` | Credentials | A suspend saves | Suspends by itself |
| --- | --- | --- | --- |
| `substrate` (default) | your kubeconfig | memory and files, or less with `--keep` | never |
| `e2b` | `E2B_API_KEY` | memory and files | after an hour |
| `tensorlake` | `TENSORLAKE_API_KEY` | memory and files | when idle, depending on your plan |
| `modal` | `MODAL_TOKEN_ID`, `MODAL_TOKEN_SECRET` | files | after a day |
| `vercel` | `VERCEL_TOKEN`, `VERCEL_TEAM_ID`, `VERCEL_PROJECT_ID` | files | after 45 minutes |

For example:

```bash
export DOZE_PROVIDER=e2b
export E2B_API_KEY=...
doze create golang:1.27 --name dev --resume
```

`create`, `ls`, `exec`, `cp`, `suspend` and `delete` work with all of them. Logs, tags and `revert` need Agent Substrate.

Modal and Vercel Sandbox can't save running processes, so `create` needs `--keep files` there, and the actor's program starts over with every resume.

- **E2B**: the first `create` from an image builds a template, which takes longer. Private images aren't supported. For a deployment of your own, also set `E2B_DOMAIN`.
- **Tensorlake**: the first `create` from an image imports it. Private images aren't supported. Actors need 1 to 8 GiB of memory for each CPU. `exec` passes output on line by line, as text, so prompts and binary output don't come through well.
- **Modal**: uses persistent sandboxes, which Modal calls alpha. Programs run as root, whatever the image says. Private images aren't supported.
- **Vercel Sandbox**: images must be in [Vercel's registry](https://vercel.com/docs/sandbox/concepts/images), such as `vercel/sandbox/node:24`. Vercel Sandbox doesn't run an image's own program, so pass one after `--`. Actors get 2 GiB of memory for each CPU. `exec` passes output on as text.

Run `doze help` for all the flags.
