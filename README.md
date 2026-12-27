<div align="center">

# doze

**Suspend and resume remote actors from your terminal.**

A small CLI to create, suspend, resume and delete [Agent Substrate](https://github.com/agent-substrate/substrate) actors.

</div>

Give `doze` a container image and it runs it as an actor. Suspend the actor when you don't need it, and resume it later with its files and running processes intact.

## Quick start

You'll need Go and a Kubernetes cluster with Agent Substrate installed and `kubectl` pointed at it.

```bash
go install github.com/rakyll/doze@latest
```

Create an actor, put it to sleep, and wake it up:

```bash
doze create golang:1.27 --name dev
doze exec dev -- go version
doze suspend dev
doze resume dev
```

## Usage

```bash
doze create nginx --name web -n 3      # create web-1, web-2 and web-3
doze create alpine -- sleep 1000       # run your own command
doze ls                                # list actors
doze logs web-1 -f                     # follow an actor's output
doze exec web-1                        # open a shell (gVisor workers only)
doze exec web-1 -- ls /workspace       # or run one command
doze suspend 'web-*'                   # suspend everything that matches
doze resume web-1 --revert             # roll a crashed actor back to its last snapshot
doze delete 'web-*'                    # delete, after asking
```

By default, a suspend saves memory and files. Use `doze create --keep files` to save only files, or `--keep volumes` to save only `/workspace`.

`doze` reaches the control plane through a `kubectl` port-forward. To connect directly, set its address (`kubectl` is still used to sign in):

```bash
export SUBSTRATE_ENDPOINT=substrate.example.com:443
```

Run `doze help` for all the flags.
