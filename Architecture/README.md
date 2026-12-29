# Bowl Module DAG

Single-direction module dependency graph (strict DAG, zero cycles). Each module should be built as a self-contained deep module with a minimal public interface.

```mermaid
flowchart TD
    subgraph Client
        cli["bowl-cli"]
    end

    subgraph Server
        control["control"]
        layer["layer (OCI 1.1 Artifact / ORAS / Blob Cache / Compose / Extract)"]
        objstore["object-store"]

        subgraph VolumeDomain["volume"]
            volume["volume"]
            fstree["volume/fstree"]
            ext4meta["volume/ext4meta"]
            ext4blk["volume/ext4blk"]
        end
    end

    cli --> control
    control --> volume
    control --> layer

    layer --> volume

    volume --> fstree
    volume --> ext4meta
    volume --> ext4blk
    volume --> objstore

    fstree --> objstore
```

| Module | Depends On | Role |
| --- | --- | --- |
| `object-store` | *(none)* | Stateless zero-lock immutable local object store (sharded FS as metadata), atomic chunked Put (4 MiB default), ReadAt & idempotent Delete |
| `volume/fstree` | `object-store` | Internal CoW POSIX snapshot tree engine owned by `volume`: O(1) clone, independent-object batch writes, tree/delta export, seal, diff, refcounted reclaim |
| `volume` | `volume/fstree`, `object-store` | Logical volumes (`data`/`rootfs`), commit DAG, branches, mount leases, synchronous incremental zstd raw & pre-synthesized ext4 metadata caching with independent object refcounting, `ext4blk` CoW block mounts, real-time quotas, diff, merge, synchronous tree reclaim & compose/extract bridge |
| `layer` | `volume` | OCI 1.1 Artifact & container image superset (`bowl.layer/v1`): ORAS v2 Registry Pull/Push, GitHub Releases `.oci.tar`, content-addressed local OCI blob cache, deterministic tar sanitization, Pack, Extract (`whole`/`subpath`/`diff`), and longest-prefix CoW Compose cache (strictly zero shared `object_refs` with `volume/fstree`) |
| `control` | `volume`, `layer` | Control plane `/v1/` HTTP API for volume, layer, branch, commit, diff, merge, and direct filesystem operations |
| `bowl-cli` | `control` | Host CLI entrypoint (`bowl volume`, `bowl layer`, `bowl health`, `bowl version`) |
