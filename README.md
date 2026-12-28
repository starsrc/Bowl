<p align="center">
  <a href="https://github.com/starsrc/Bowl">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="./.github/media/logo-dark.png">
      <img src="./.github/media/logo-light.png" alt="Bowl.dev" height="68">
    </picture>
  </a>
</p>

<p align="center">
  <strong>Sandboxes and durable disks for AI.</strong><br/>
  Run code on demand, keep files between calls, and share data across your stack.
</p>

<p align="center">
  English · <a href="./README_ZH.md">中文</a> &nbsp;|&nbsp;
  <a href="#install">Install</a> ·
  <a href="#the-four-primitives">Primitives</a> ·
  <a href="#quick-start">Quick start</a> ·
  <a href="#performance">Performance</a> ·
  <a href="#the-programs">Programs</a> ·
  <a href="#further-reading">Further reading</a> ·
  <a href="#community">Community</a>
</p>

## Why Bowl

AI agents, code runners, and automated workflows need isolated environments they can spin up on demand. Isolation is only half the problem, though: real work needs files that survive across calls, snapshots before trying a risky change, parallel branches for concurrent experiments, and tight control over outbound traffic and exposed services.

Today that usually forces an awkward trade-off. Containers share a kernel and give you thin isolation; traditional VMs are heavy and treat disks as opaque blobs you cannot branch or merge; wiring together a VM runner, network storage, egress proxy, and secret vault yourself turns into a brittle system fast.

Bowl brings those pieces into one self-contained control plane and CLI. Four primitives cover the entire workflow—from pulling an image and booting a sandbox to snapshotting disks, forking branches, injecting secrets at the proxy, and exposing ports.

## The four primitives

Understand these four primitives and you understand the whole system:

| Primitive | What it is | What you do with it |
| --- | --- | --- |
| **Image** | A standard OCI container image, stored with layer deduplication as the read-only starting point for a sandbox root filesystem. | `bowl image pull / ls / tag / prune` |
| **Volume** | A durable disk that outlives any sandbox, with branches, commits, diffs, three-way merges, and quotas—readable and writable directly from the host. | `bowl volume create / branch / commit / diff / merge / fs` |
| **Sandbox** | An isolated runtime booted from a volume's `Latest` state (or pinned read-only to a `--commit`). Destroy and recreate it freely without losing files, or fork a child sandbox onto a new branch. | `bowl sandbox create / exec / fork / rm` |
| **Egress & Ingress** | Default-deny outbound policies with proxy-side secret injection (real credentials never enter the sandbox), plus subdomain routing to exposed ports inside the sandbox. | `bowl egress policy / secret / audit`, `bowl sandbox ingress-token` |

Images set the baseline, volumes hold durable state and history, sandboxes run the work, and egress/ingress control everything crossing the boundary.

## Performance

On a self-hosted nested-KVM baseline (`vm3`, Xeon Gold 6530, `ext4` over `vhost-user-blk`, `8 vCPU / 16 GiB RAM` sandboxes, Linux `6.18.65` guest kernel, Bowl `b4bdc73`, production default `auto_flush=64 MiB/10s` and `pending_delete_grace=30s`), all **7 benchmark suites pass** with `100%` invariant coverage (`26/26` `semantics[]` assertions passing):

- **POSIX & AI-Agent Correctness**: Passes `8,799 / 8,799` assertions in `pjdfstest` with zero failures and zero regressions (`256.37 s` vs. `252.29 s` on raw disk, `1.02×`), and **`35 / 35`** runnable scenarios in Meta's [`facebookresearch/prism`](https://github.com/facebookresearch/prism) (`3` repeats, Sandbox-only) with **`0` violations across `104,113` POSIX semantic checks** (`append_atomic`, `atomic_replace`, `close_to_open`, `fcntl`/`flock` exclusion, `no_estale`, `rename_exclusive`, `visible_within_timeout`), delivering `745.6k stat/s`, `301.5k atomic-append/s`, `3,924.1 ops/s` steady `agent.session`, `519.4 txn/s` multi-rank `swarm.sqlite`, and `1,448.4 MiB/s` PyTorch checkpoint loads.
- **Zero-Copy Storage & Reclamation**: Booting `100` concurrent writable sandboxes from a `1,724.95 MiB` workspace (`174.22 GiB` logical) adds only `5.48 MiB` of disk delta (`56.1 KiB/fork`, `100.68×` zero-copy ratio; `0.0 KiB` / `101.00×` for branches at rest and pinned `--commit` read-only sandboxes), while `50`-way committed partial mutations reach `44.86×–45.84×` zero-copy efficiency with `0.00 MiB` residual deltas, `50`-generation checkpoint chains average `3.95 MiB/checkpoint` (`45.76×`), and pruning `45/51` branches reclaims `89.8%` of `objects/` (`191.42 → 19.60 MiB`) cleanly after the `30 s` grace period.
- **I/O & Metadata Throughput**: Under strict host `O_DIRECT` (`--volume-block-direct-io`) in `fio`, cold 1M reads directly from committed layers hit `2,094.07 MiB/s` (`33.3%` of raw disk) and buffered 1M reads reach `5,205.40 MiB/s` (`90.4%`); in `mdtest` (`np=8`), guest ext4 reaches `5.5M–6.28M stat/s` (`1.90×–3.17×` raw disk) and `9,228.4 ops/s` on durable 4 KiB sync small-file creation (`131.5%`); in `juicefs bench` (`-p 8`), warm big-file reads hit `31.5 GiB/s` (`100.4%`) and stats hit `453.1k files/s` (`94.5%`).
- **O(1) Lifecycle Scaling**: `volume create` takes `178.94 ms` P50, `agent_medium` hot commits take `1,622.37 ms` P50, `80 MiB` live writes become host-visible via background `auto_flush` in `531.30 ms`, and branch creation (`~14–15 ms`), `exec true` (`~21–22 ms`), teardown (`203 ms` RO / `450 ms` RW), and hot commits scale strictly O(1) across `50` commits of history and `200` branches (`15.4×` parallel fork fan-out to `5.68 sandboxes/s` at `K=16` on nested KVM).

See the full 7-suite methodology and report in [English](./tests/benchmark/README.md) or [中文](./tests/benchmark/README_ZH.md).

## Install

On a 64-bit Linux host (`x86_64` or `aarch64`), install Bowl and the `bowl` CLI with a single command:

```bash
curl -fsSL https://raw.githubusercontent.com/starsrc/Bowl/main/install.sh | bash
```

What [`install.sh`](./install.sh) does:

- **Checks hardware & OS compatibility first** — verifies Linux (`>= 4.14`), CPU architecture (`x86_64` / `aarch64`), KVM (`/dev/kvm`), TUN/TAP (`/dev/net/tun`), and eBPF support, failing fast with actionable diagnostics before making any changes.
- **Auto-installs missing dependencies** — uses `apt-get`, `dnf`, or `yum` and official releases to install missing packages (`openssl`, etc.), Firecracker `v1.11.0` + Jailer, a guest `vmlinux` kernel, and local PostgreSQL (skipped if `BOWL_DATABASE_URL` is set).
- **Installs Bowl and the `bowl` CLI** — downloads SHA256-verified prebuilt `bowld`, `bowl`, and `bowl-agent` release binaries into `/usr/local/bin` (falling back to building from source when `BOWL_FROM_SOURCE=1`, `BOWL_SRC_DIR`, or `BOWL_REF` is set), places the guest kernel at `/var/lib/bowl/vmlinux`, prepares `/var/lib/bowl/data`, and writes `/etc/bowl/bowl.yaml` (preserving any existing config).

Pass `--check-only` (`... | bash -s -- --check-only`) to run compatibility checks without installing, or set `BOWL_DATABASE_URL` to use an existing PostgreSQL instance (see [`install.sh`](./install.sh) for all environment overrides).

### Build from source (or mock mode on macOS)

If you prefer building from a local checkout—or want to develop against `--driver mock` on macOS or hosts without KVM:

```bash
go build -o ./bin/bowld ./cmd/bowld
go build -o ./bin/bowl ./cmd/bowl
export BOWL_DATABASE_URL="postgres://bowl:bowl@127.0.0.1:5432/bowl?sslmode=disable"
export BOWL_EGRESS_MASTER_KEY="$(openssl rand -hex 32)"
./bin/bowld --data-dir ./data --driver mock
```

## Quick start

After running the installer, start the daemon (`bowld` automatically loads `/etc/bowl/bowl.yaml`; see [bowl.example.yaml](./bowl.example.yaml) for the full unified configuration):

```bash
sudo bowld
```

In another terminal, verify the daemon is healthy and pull a base image (run `bowl` with `sudo` or as the same user running `bowld`, since `/tmp/bowl/bowld.sock` is `0600`):

```bash
sudo bowl health
sudo bowl image pull alpine:latest
```

Create a durable volume from the image, boot a sandbox, and run a command inside it:

```bash
sudo bowl sandbox create --id demo --image alpine:latest
sudo bowl sandbox exec demo -- uname -a
```

Find the volume ID, seal the branch into an immutable commit (works live even while `demo` is running), then fork a parallel sandbox onto a new branch `exp` without interrupting `demo`:

```bash
sudo bowl volume ls
sudo bowl volume commit <vol-id> -m "initial change"
sudo bowl sandbox fork demo --branch exp --id demo-exp
```

Inspect or edit files on a volume directly from the host without entering a sandbox (writes land in the branch's uncommitted upper layer until you run `bowl volume commit`), or boot a read-only sandbox pinned to a specific immutable commit (omitting `--commit` mounts the branch's `Latest` state = `Lower + Upper`):

```bash
sudo bowl volume fs ls <vol-id> /etc --ref main
sudo bowl sandbox create --volume <vol-id> --commit <commit-id>
```

Clean up when finished. Removing a sandbox synchronously flushes remaining disk writes into the volume branch's uncommitted upper layer so they remain visible on the next `Latest` mount and via `bowl volume fs`; run `bowl volume commit <vol-id>` when you want to seal an immutable commit or before branching/forking:

```bash
sudo bowl sandbox rm demo-exp
sudo bowl sandbox rm demo
```

## The programs

| Program | Where it runs | Directory |
| --- | --- | --- |
| `bowld` | Host daemon (control API, sandbox runtime, egress/ingress proxies) | `cmd/bowld` |
| `bowl` | Host CLI (shares `bowl.yaml` with `bowld`) | `cmd/bowl` |
| `bowl-agent` | Inside each sandbox guest (command execution, live snapshot coordination, ingress bridge) | `cmd/bowl-agent` |

Building from source requires Go `1.26.5` (build the guest agent for Linux rootfs images with `CGO_ENABLED=0 GOOS=linux go build -o ./bin/bowl-agent ./cmd/bowl-agent`). `bowld` uses **PostgreSQL** for metadata (migrations run automatically on startup) and a local `--data-dir` directory for object and block data; SQLite and S3 backends are not built in. Real sandboxes and outbound isolation require **Linux** with KVM (`/dev/kvm`), Firecracker (optional Jailer), and a guest `vmlinux` kernel. On non-Linux hosts, `--driver auto` falls back to `mock` for development, and `bowl volume fs` provides cross-platform file access. The `/v1/` API defaults to a local Unix socket (`/tmp/bowl/bowld.sock`) with no built-in authentication—keep any TCP listener behind a private network or auth proxy. Ingress routes live in memory (restarting `bowld` stops running sandboxes and clears routes), and OCI pulls currently support anonymous registries only.

## Further reading

- [openapi.yaml](./openapi.yaml) — OpenAPI 3.1 specification for the `/v1/` control plane HTTP API
- [bowl.example.yaml](./bowl.example.yaml) — Full unified configuration template for `bowld` and `bowl`
- [Architecture/README.md](./Architecture/README.md) — Internal module dependency graph and boundaries
- [tests/benchmark/README.md](./tests/benchmark/README.md) — Reproducible benchmark suite and full report ([中文版](./tests/benchmark/README_ZH.md))

## Community

Join the [Telegram group](https://t.me/ai_infra_bowl) to discuss design and usage, or open an issue on [GitHub Issues](https://github.com/starsrc/Bowl/issues).

## License

Bowl is open source under the [MIT License](./LICENSE).
