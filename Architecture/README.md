# Bowl Module DAG

Single-direction module dependency graph (strict DAG, zero cycles). Each module should be built as a self-contained deep module with a minimal public interface.

```mermaid
flowchart TD
    subgraph Client
        cli["bowl-cli"]
    end

    subgraph Server
        control["control"]
        layer["layer (OCI 1.1 Artifact / ORAS / Blob Cache / Tar Sanitizer / Pack / Extract)"]
        objstore["object-store"]

        subgraph EnvDomain["env (Read-Only Rootfs Recipes & Images)"]
            env["env"]
            ext4meta["env/ext4meta"]
        end

        subgraph VolumeDomain["volume (Mutable Versioned Workspaces)"]
            volume["volume"]
            fstree["volume/fstree"]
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

    layer --> volume

    volume --> fstree
    volume --> objstore
    fstree --> objstore
```

| Module | Depends On | Role |
| --- | --- | --- |
| `object-store` | *(none)* | Stateless zero-lock immutable local object store (sharded FS as metadata), atomic chunked Put (4 MiB default), ReadAt & idempotent Delete |
| `volume/fstree` | `object-store` | Internal CoW POSIX snapshot tree engine owned by `volume`: O(1) clone, first-class random I/O (`ReadAt`/`WriteAt`/`Truncate`/`PunchHole`) ready for file-level FUSE mounts, simplified batched tree/file writes for `Merge`, tree export, seal, diff, refcounted reclaim |
| `volume` | `volume/fstree`, `object-store` | Mutable persistent workspace/data volumes, commit DAG, branches, uncommitted upper trees, mount leases, real-time quotas, direct host FS access, path-aware 3-way merge, synchronous tree reclaim & lightweight `ExportTree` bridge for `layer.Extract` (zero ext4/block-device stack) |
| `layer` | `volume` | Pure OCI 1.1 Artifact & container image superset (`bowl.layer/v1`): ORAS v2 Registry Pull/Push, GitHub Releases `.oci.tar`, content-addressed local OCI blob cache, stack validation (`ValidateStack`/`CheckABICompatibility`), streaming tar sanitization (`StreamTar`), Pack, Extract (`whole`/`subpath`/`diff`), and read-only blob/ABI metadata primitives (`GetBlobMeta`/`RecordDetectedABI`) for `env` |
| `env/ext4meta` | `object-store` | Deterministic 4 KiB read-only Linux ext4 metadata synthesis and `BEX4` zstd bundle codec mapping files directly to immutable `object-store` extents (zero dependency on `volume`/`fstree`) |
| `env` | `env/ext4meta`, `layer`, `object-store` | Versioned rootfs environment recipes (`create`/`publish`/`activate`/`rollback`), per-blob tar unpack & `BBLM` manifest cache in `object-store` (independent `env.object_refs`), in-memory layer merge with whiteout/conflict/cold-cache ABI gating, and read-only ext4 image synthesis + `ImageCache` / `ReadOnlyImage` (`io.ReaderAt`) |
| `control` | `env`, `layer`, `volume` | Control plane `/v1/` HTTP API for environment recipes/images, layers, volumes, branches, commits, diffs, merges, and direct filesystem operations |
| `bowl-cli` | `control` | Host CLI entrypoint (`bowl env`, `bowl layer`, `bowl volume`, `bowl health`, `bowl version`) |
