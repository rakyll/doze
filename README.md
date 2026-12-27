<div align="center">

<h1><img src="docs/doze.svg" alt="A sleeping dormouse, the doze mascot" width="96" align="absmiddle" /> doze</h1>

**Suspend and resume remote sandboxes from your terminal.**

A small CLI to manage resumable sandboxes across different providers: [Agent Substrate](https://github.com/agent-substrate/substrate), [E2B](https://e2b.dev), [Modal](https://modal.com), [Tensorlake](https://tensorlake.ai) and [Vercel](https://vercel.com/docs/sandbox).

</div>

Give `doze` a container image and it creates a sandbox from it, called an actor. Resume the actor to start it, suspend it when you don't need it, and resume it again later with its files intact, and its running processes too where the [provider](#providers) can save them.

## Quick start

```bash
go install github.com/rakyll/doze/cmd/doze@latest
```

Actors run on Agent Substrate by default, on the cluster in your kubeconfig. If you don't have one, `doze` can [run one on your computer](#local-cluster), or you can use [another provider](#providers).

Create an actor, start it, put it to sleep, and wake it up:

```bash
doze create golang:1.27 --name dev
doze resume dev
doze exec dev -- go version
doze suspend dev
doze resume dev
```

## Usage

```bash
doze create nginx --name web -n 3      # create web-1, web-2 and web-3
doze create alpine -- sleep 1000       # run your own command
doze create nginx --resume             # create an actor and start it right away
doze resume 'web-*'                    # start them, or wake them up
doze resume web-1 --env PORT=80        # set variables on an actor's first start
doze ls                                # list actors
doze logs web-1 -f                     # follow an actor's output
doze exec web-1                        # open a shell, resuming the actor if needed (gVisor workers only)
doze exec web-1 -- ls /workspace       # or run one command
doze exec web-1 --env DEBUG=1 -- env   # with environment variables
doze suspend 'web-*'                   # suspend everything that matches
doze revert web-1                      # roll back to the last snapshot, for example after a crash; resume starts it again
doze tag web-1 v1                      # save a suspended actor as a tag
doze create --from v1 -n 3             # create v1-1, v1-2 and v1-3 from it
doze tag                               # list tags
doze tag delete v1                     # delete a tag
doze delete 'web-*'                    # delete, after asking
```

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

`create`, `ls`, `exec`, `suspend`, `resume` and `delete` work with all of them. Logs, tags, `revert` and `resume --env` need Agent Substrate.

Modal and Vercel can't save running processes, so `create` needs `--keep files` there, and the actor's program starts over with every resume.

- **E2B**: the first `create` from an image builds a template, which takes longer. Private images aren't supported. For a deployment of your own, also set `E2B_DOMAIN`.
- **Tensorlake**: the first `create` from an image imports it. Private images aren't supported. Actors need 1 to 8 GiB of memory for each CPU. `exec` passes output on line by line, as text, so prompts and binary output don't come through well.
- **Modal**: uses persistent sandboxes, which Modal calls alpha. Programs run as root, whatever the image says. Private images aren't supported.
- **Vercel**: images must be in [Vercel's registry](https://vercel.com/docs/sandbox/concepts/images), such as `vercel/sandbox/node:24`. Vercel doesn't run an image's own program, so pass one after `--`. Actors get 2 GiB of memory for each CPU. `exec` passes output on as text.

## Local cluster

For testing, `doze` can run Agent Substrate on your computer. All it needs is Docker or Podman, with at least 4 GB of memory (8 GB is better).

```bash
doze local start                       # create the cluster, or start it again
doze local status                      # see whether it is healthy
doze local stop                        # suspend running actors and stop it
doze local delete                      # delete it and every actor in it
```

`start` makes the cluster your current Kubernetes context. The first time, it downloads about 2 GB.

Run `doze help` for all the flags.
