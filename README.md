<div align="center">

# lb-blood

**Turn the computers you already own into one big one.**

</div>

<p align="center"><img src="docs/img/hero.svg" alt="24 jobs split across three machines while a training job runs on a Colab GPU; pc goes offline and its jobs move to the others" width="100%"></p>

Type one command. lb-blood pumps it to whichever machine has the most free CPU or GPU, or splits it across all of them. If a machine drops off for a moment, its jobs carry on there; if it stays away, they move to the others.

This is [loadbearer](https://github.com/JustinasLa/loadbearer) with new blood: the same program, rewritten 1:1 in [Blood](https://github.com/anomalyco/blood). Blood is pre-alpha, so if you want the stable one, take the original.

<p align="center"><img src="docs/img/how-it-works.svg" alt="Step 1: you type one command. Step 2: lb-blood picks the best machine, here the one whose GPU is free. Step 3: the output and exit code come back to you." width="100%"></p>

> **The port is still in progress.** The commands below don't work yet; use [loadbearer](https://github.com/JustinasLa/loadbearer) until the first release here.

## Get started

<!-- TODO(lead): confirm the install line works (install.sh in this repo, a published release) -->

```sh
curl -fsSL https://raw.githubusercontent.com/JustinasLa/lb-blood/main/install.sh | sh
lb init                         # pick your machines, start the daemon
lb run --here -- 'blood test'   # this folder's tests, on the freest machine
```

The prebuilt binary is for Linux x86-64 only. <!-- TODO(lead): confirm the platform and its oldest glibc and CPU --> To build it yourself, with Blood v0.0.24 on your `PATH` and clang 18: `./build.sh`. [Install](docs/REFERENCE.md#install)

It uses the same `lb` binary, config and state paths as loadbearer, so don't install both on one machine.

You need one always-on Linux machine to run the daemon, with SSH key login from it to the others. The others need only bash: Linux, or Windows with [Git for Windows](https://gitforwindows.org/). [Requirements](docs/REFERENCE.md#requirements)

<!-- TODO(lead): re-record with lb-blood (TERM in docs/img/gen.py), then drop "recorded with loadbearer" from the alt text -->
<p align="center"><img src="docs/img/terminal.svg" alt="Output of lb hosts, lb shard -n 24, a GPU job on each GPU and a PyTorch job on a Colab T4, recorded with loadbearer" width="100%"></p>

## Day to day

```sh
lb run --here --out 'dist/*' -- 'make dist'   # build elsewhere, get the files back
lb shard -n 40 -- './sim --seed $LB_SHARD'    # 40 copies over every machine
lb run --gpus 1 -- 'python train.py'          # a whole GPU to itself
lb run --gpus 0.5 -- 'python eval.py'         # half a GPU; small jobs share
lb run --requires cargo -- 'cargo check'      # only machines that have cargo
lb hosts                                      # which machines are on, and how busy
```

## Why it's nice

- **Nothing to install** on the other machines.
- **Runs your uncommitted code**, and brings result files back.
- **Stays out of your way**: jobs run at low priority, and busy machines are skipped.
- **GPUs too**, including a [Google Colab runtime](docs/COLAB.md).
- **Survives** sleep, dropped connections and restarts: a job whose connection drops is picked up again on its machine; `lb restart` (after an upgrade or a config change) keeps running jobs and says which ones it picked back up.

## Why not …?

- **loadbearer**: do, if you want the stable one. It's the original, in Rust, with binaries for more platforms.
- **GNU parallel**: two runs can pile onto the same machine. lb keeps one queue for everyone.
- **Slurm, Nomad, Ray**: a cluster with a service on every machine. lb needs only SSH.
- **CI runners**: run after you push. lb runs now, on code you haven't committed.

[More comparisons](docs/REFERENCE.md#compared-with-other-tools)

## Limits

Version 0.1, built for one person's three machines, in a pre-alpha language pinned to v0.0.24: the bleeding edge, literally. It's not multi-user and not a sandbox: anyone who can reach the daemon can run commands as you on all your machines. Read the [security model](docs/SECURITY.md) before sharing it.

Blood's TLS library is unaudited, and `lb` uses it for `https://` daemon URLs. Reach a remote daemon through Tailscale or an SSH tunnel instead, or stay on loopback. [All limits](docs/REFERENCE.md#limitations)

[Reference](docs/REFERENCE.md) · [Security](docs/SECURITY.md) · [Colab](docs/COLAB.md) · [Agent guide](docs/AGENT_GUIDE.md) · [Uninstall](docs/REFERENCE.md#uninstall)
