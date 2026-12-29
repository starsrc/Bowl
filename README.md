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
  <a href="#the-three-primitives">Primitives</a> ·
  <a href="#build-and-run">Build &amp; Run</a> ·
  <a href="#quick-start">Quick start</a> ·
  <a href="#the-programs">Programs</a> ·
  <a href="#further-reading">Further reading</a> ·
  <a href="#community">Community</a>
</p>

## Why Bowl

AI agents, code runners, and automated workflows need reproducible environments and durable workspaces they can spin up, branch, diff, and share on demand.

Wiring together container image registries, composable tool layers, read-only rootfs images, and Git-like persistent filesystems by hand turns into a brittle system fast. Bowl brings these storage and environment primitives into one self-contained control plane (`bowld`) and CLI (`bowl`).

## The three primitives

Understand these three primitives and you understand the current Bowl storage & environment plane:

| Primitive | What it is | What you do with it |
| --- | --- | --- |
| **Layer** | A standard OCI 1.1 Artifact or container image (`rootfs`, `tool`, `data`) stored in a content-addressed local OCI blob cache with strict placement, security, and ABI contracts. | `bowl layer pull / ls / inspect / pack / extract / push / export / prune` |
| **Environment (`env`)** | A versioned rootfs recipe composing `rootfs` + `tool` + `data` layers into immutable, zero-copy read-only ext4 images (`prepare`, `activate`, rollback) with merged runtime `PATH`/`ENV`. | `bowl env create / ls / inspect / publish / versions / activate / prepare / prune / rm` |
| **Volume** | A durable, mutable versioned workspace with branches, commits, diffs, path-aware three-way merges, quotas, mount leases, and direct host filesystem access—ready for file-level FUSE mounts. | `bowl volume create / ls / branch / commit / log / diff / merge / fs / quota / mounts` |

Layers distribute immutable building blocks, Environments compose versioned read-only rootfs images, and Volumes hold durable mutable state and history.

## Build and run

Building from source requires Go `1.26.5` and a PostgreSQL instance (`bowld` runs database migrations automatically on startup):

```bash
go build -o ./bin/bowld ./cmd/bowld
go build -o ./bin/bowl ./cmd/bowl
export BOWL_DATABASE_URL="postgres://bowl:bowl@127.0.0.1:5432/bowl?sslmode=disable"
./bin/bowld --data-dir ./data
```

`bowld` automatically loads configuration from `./bowl.yaml`, `$HOME/.config/bowl/bowl.yaml`, or `/etc/bowl/bowl.yaml` (see [bowl.example.yaml](./bowl.example.yaml) for the full unified configuration shared by `bowld` and `bowl`).

## Quick start

In another terminal, verify the daemon is healthy and pull a base OCI layer:

```bash
./bin/bowl health
./bin/bowl layer pull alpine:latest
```

Create a versioned environment recipe (which publishes and activates `v1`) and prepare its read-only ext4 image:

```bash
./bin/bowl env create py-dev --rootfs oci://docker.io/library/alpine:latest
./bin/bowl env prepare py-dev
```

Publish a new version or roll back to any previous version:

```bash
./bin/bowl env publish py-dev --rootfs oci://docker.io/library/alpine:latest --layer local://uv:0.6.12 --activate -m "add uv"
./bin/bowl env versions py-dev
./bin/bowl env activate py-dev 1
```

Create a durable mutable volume, write files directly from the host, commit an immutable snapshot, and branch or merge without copying data:

```bash
./bin/bowl volume create --name workspace
./bin/bowl volume fs write <vol-id> /notes.txt <<< "hello bowl"
./bin/bowl volume commit <vol-id> -m "initial notes"
./bin/bowl volume branch create <vol-id> exp main
./bin/bowl volume fs ls <vol-id> / --ref exp
./bin/bowl volume diff <vol-id> main exp
```

Extract a reusable `bowl.layer/v1` OCI 1.1 Artifact directly from a committed volume (`whole`, `subpath`, or `diff`) and push or export it:

```bash
./bin/bowl layer extract <vol-id> --ref main --mode subpath --subpath /workspace/skills --kind data --name skills --version 1.0.0
./bin/bowl layer export local://skills:1.0.0 ./skills-1.0.0.oci.tar
```

Clean up unused cached layers, environment images, and unpacked blobs:

```bash
./bin/bowl env prune
./bin/bowl layer prune
```

## The programs

| Program | Where it runs | Directory |
| --- | --- | --- |
| `bowld` | Host daemon (control `/v1/` HTTP API, environment image store, OCI layer cache, and versioned volume engine) | `cmd/bowld` |
| `bowl` | Host CLI (shares `bowl.yaml` with `bowld`) | `cmd/bowl` |

`bowld` uses **PostgreSQL** for metadata (`fstree`, `volume`, `layer`, and `env` schemas; migrations run automatically on startup) and a local `--data-dir` directory for immutable objects, OCI layer blobs, and local read-only ext4 metadata caches; SQLite and S3 backends are not built in. The `/v1/` API defaults to a local Unix socket (`/tmp/bowl/bowld.sock`, `0600`) with no built-in authentication—keep any TCP listener behind a private network or auth proxy.

## Further reading

- [Architecture/README.md](./Architecture/README.md) — Internal module dependency graph (strict DAG) and boundaries
- [Architecture/layer-spec.md](./Architecture/layer-spec.md) — Authoritative `bowl.layer/v1` OCI 1.1 Layer specification
- [openapi.yaml](./openapi.yaml) — OpenAPI 3.1 specification for the `/v1/` control plane HTTP API
- [bowl.example.yaml](./bowl.example.yaml) — Full unified configuration template for `bowld` and `bowl`
- [tests/benchmark/README.md](./tests/benchmark/README.md) — Historical benchmark methodology and reports ([中文版](./tests/benchmark/README_ZH.md))

## Community

Join the [Telegram group](https://t.me/ai_infra_bowl) to discuss design and usage, or open an issue on [GitHub Issues](https://github.com/starsrc/Bowl/issues).

## License

Bowl is open source under the [MIT License](./LICENSE).
