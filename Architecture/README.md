# Bowl Module DAG

Single-direction module dependency graph (strict DAG, zero cycles). Each module should be built as a self-contained deep module with a minimal public interface.

```mermaid
flowchart TD
    subgraph Client
        cli["bowl-cli (CLI & Client-Side FUSE)"]
    end

    subgraph Server
        control["control"]
        layer["layer (OCI 1.1 Artifact / ORAS / Blob Cache / Tar Sanitizer / Pack)"]
        objstore["object-store"]
        volume["volume (Mutable Versioned Workspaces)"]

        subgraph EnvDomain["env (Read-Only Rootfs Recipes & Images)"]
            env["env"]
            ext4meta["env/ext4meta"]
        end
    end

    cli --> control
    control --> env
    control --> layer
    control --> volume

    env --> ext4meta
    env --> layer
    env --> objstore
    ext4meta --> objstore

    volume --> objstore
```

| Module | Depends On | Role |
| --- | --- | --- |
| `object-store` | *(none)* | Stateless zero-lock immutable local object store (sharded FS as metadata), atomic chunked Put (4 MiB default), ReadAt & idempotent Delete |
| `volume` | `object-store` | Mutable persistent workspace/data volumes backed by a content-addressed PostgreSQL Merkle directory tree: O(1) zero-copy `fork`/`commit`, live RW commit, O(depth) `Rename`, O(changed) `Diff` and zero-copy 3-way `Merge`, single-writer multi-reader mount leases, real-time quotas, unified path-based FS operations, and synchronous object reclaim |
| `layer` | *(none)* | Pure OCI 1.1 Artifact & container image superset (`bowl.layer/v1`): ORAS v2 Registry Pull/Push, GitHub Releases `.oci.tar`, content-addressed local OCI blob cache, single-layer contract & ABI primitives (`ValidateConfig`/`CheckABICompatibility`), streaming tar sanitization (`StreamTar`), Pack, and read-only blob/ABI metadata primitives (`GetBlobMeta`/`RecordDetectedABI`) for `env` |
| `env/ext4meta` | `object-store` | Deterministic 4 KiB read-only Linux ext4 metadata synthesis and `BEX4` zstd bundle codec mapping files directly to immutable `object-store` extents (zero dependency on `volume`) |
| `env` | `env/ext4meta`, `layer`, `object-store` | Versioned rootfs environment recipes (`create`/`publish`/`activate`/`rollback`), per-blob tar unpack & `BBLM` manifest cache in `object-store` (independent `env.object_refs`), in-memory layer merge with whiteout/conflict/cold-cache ABI gating, and read-only ext4 image synthesis + `ImageCache` / `ReadOnlyImage` (`io.ReaderAt`) |
| `control` | `env`, `layer`, `volume` | Control plane `/v1/` HTTP API for environment recipes/images, layers, volumes, branches, commits, diffs, merges, mount leases, and unified path-based filesystem operations (including `Range` reads and streaming writes) |
| `bowl-cli` | `control` | Host CLI entrypoint (`bowl env`, `bowl layer`, `bowl volume`, `bowl health`, `bowl version`) and client-side Linux FUSE mount daemon (`bowl volume mount` / `umount`) talking exclusively to `bowld` over HTTP/UDS |
