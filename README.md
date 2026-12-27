<div align="center">

<h1><img src="docs/doze.svg" alt="A sleeping dormouse, the doze mascot" width="96" align="absmiddle" /> doze</h1>

**Suspend and resume remote actors from your terminal.**

A small CLI to create, suspend, resume and delete [Agent Substrate](https://github.com/agent-substrate/substrate) actors.

</div>

Give `doze` a container image and it creates an actor from it. Resume the actor to start it, suspend it when you don't need it, and resume it again later with its files and running processes intact.

## Quick start

You'll need an Agent Substrate cluster in your kubeconfig. If you don't have one, `doze` can [run one on your computer](#local-cluster).

```bash
go install github.com/rakyll/doze@latest
```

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

By default, a suspend saves memory and files. Use `doze create --keep files` to save only files, or `--keep volumes` to save only `/workspace`.

`doze` reaches the control plane through a port-forward. To connect directly, set its address:

```bash
export SUBSTRATE_ENDPOINT=substrate.example.com:443
```

## Other providers

Actors run on Agent Substrate by default. To run them on [E2B](https://e2b.dev) instead, set:

```bash
export DOZE_PROVIDER=e2b
export E2B_API_KEY=...
```

`create`, `ls`, `exec`, `suspend`, `resume` and `delete` work the same there. The first `create` from an image takes longer, because E2B builds a template from it. E2B suspends actors by itself after an hour; `exec` and `resume` wake them up. Logs, tags, `revert`, `resume --env`, `--keep files`, `--keep volumes` and private images aren't supported. For an E2B deployment of your own, also set `E2B_DOMAIN`.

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
