# Bowl Module DAG

Single-direction module dependency graph (strict DAG, zero cycles). Each module should be built as a self-contained deep module with a minimal public interface.

```mermaid
flowchart TD
    subgraph Client
        cli["bowl-cli"]
    end

    subgraph Server
        control["control"]
        volume["volume"]
        layer["layer"]
        objstore["object-store"]
    end

    cli --> control

    control --> volume
    control --> layer

    volume --> layer
    volume --> objstore

    layer --> objstore
```

| Module | Depends On | Role |
| --- | --- | --- |
| `object-store` | *(none)* | Stateless zero-lock immutable local object store (sharded FS as metadata), atomic chunked Put (4 MiB default), ReadAt & idempotent Delete |
| `layer` | `object-store` | Pure CoW POSIX snapshots, O(1) clone, independent-object batch writes, tree/delta export, seal, diff, refcounted reclaim |
| `volume` | `layer`, `object-store` | Logical volumes (`data`/`rootfs`), commit DAG, branches, mount leases, synchronous incremental zstd raw & pre-synthesized ext4 metadata caching with independent object refcounting, `ext4blk` CoW block mounts, real-time quotas, diff, merge & synchronous layer reclaim |
| `control` | `volume`, `layer` | Control plane `/v1/` HTTP API for volume, branch, commit, diff, merge, and direct filesystem operations |
| `bowl-cli` | `control` | Host CLI entrypoint |
