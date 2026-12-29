# Bowl Layer Specification (`bowl.layer/v1`)

> **Status:** Authoritative v1 Specification
> **Schema Identifier:** `bowl.layer/v1`
> **Wire Protocol:** OCI Image Specification v1.1.1 & OCI Distribution Specification v1.1.1

The key words "MUST", "MUST NOT", "REQUIRED", "SHALL", "SHOULD", "MAY", and "OPTIONAL" in this document are to be interpreted as described in RFC 2119.

---

## 1. Positioning & Design Principles

`bowl.layer/v1` is **100% standard OCI 1.1 Artifact on the wire** and a **composable superset of OCI container images in semantics**.

- **Wire Compatibility (OCI 1.1 Native):** Every Bowl Layer is serialized as a standard OCI 1.1 Image Manifest (with `artifactType`), OCI Image Index, or OCI Image Layout archive. Bowl Layers can be stored, mirrored, signed, and inspected on any OCI 1.1-compliant registry (`ghcr.io`, Docker Hub, Harbor, GAR, ECR) or offline tarball using standard tools (`oras`, `crane`, `skopeo`) with zero custom registry extensions.
- **Semantic Superset of Container Images:** Any standard OCI or Docker container image is natively accepted as a `rootfs` layer stack without re-packing. On top of a base `rootfs`, Bowl introduces typed, isolated, composable **`tool`** and **`data`** layers governed by strict placement, security, ABI compatibility, and deterministic runtime environment contracts.
- **Strict Separation from `volume/fstree`:**
  - `internal/layer` owns external OCI artifacts, content-addressed OCI blob caching (`<data-dir>/layers/`), validation, packing, extraction, and composition planning.
  - `internal/volume/fstree` is an internal CoW POSIX snapshot tree engine encapsulated inside `internal/volume` (backed by `objectstore`). Its `TreeID` is a private Volume implementation detail and is never exposed in `/v1/` APIs or equated with an OCI Layer.
  - The two domains share **zero** `object_refs` tables and collaborate only through minimal `volume` bridge interfaces (`MaterializeTree`, `ReclaimCachedTree`, `ExportStream`).
- **YAGNI & KISS:** No lifecycle/init hooks, no implicit package-manager side effects, no silent file overwrites for tools, and deterministic composition from content digests alone.

---

## 2. Wire Formats & Media Types

### 2.1 Media Type Registry

| Role | Media Type | Direction |
| --- | --- | --- |
| OCI Image Manifest | `application/vnd.oci.image.manifest.v1+json` | Pull & Push |
| OCI Image Index (multi-arch) | `application/vnd.oci.image.index.v1+json` | Pull & Push |
| OCI Image Config (standard container) | `application/vnd.oci.image.config.v1+json` | Pull (`rootfs`) |
| Bowl Layer Artifact Type (`artifactType`) | `application/vnd.bowl.layer.v1` | Pull & Push |
| Bowl Layer Config (`config.mediaType`) | `application/vnd.bowl.layer.config.v1+json` | Pull & Push |
| Layer Blob (Zstd — Bowl default) | `application/vnd.oci.image.layer.v1.tar+zstd` | Pull & Push |
| Layer Blob (Gzip) | `application/vnd.oci.image.layer.v1.tar+gzip` | Pull & Push |
| Layer Blob (Uncompressed tar) | `application/vnd.oci.image.layer.v1.tar` | Pull |
| OCI Layout Header | `application/vnd.oci.layout.header.v1+json` | Export & Import |

> **Docker v2 Compatibility (Pull-Only):** On pull, Bowl also accepts legacy Docker Schema 2 media types (`application/vnd.docker.distribution.manifest.v2+json`, `application/vnd.docker.distribution.manifest.list.v2+json`, `application/vnd.docker.container.image.v1+json`, `application/vnd.docker.image.rootfs.diff.tar.gzip`) as standard `rootfs` container images. Bowl MUST NOT emit legacy Docker media types on pack, extract, or push.

### 2.2 Reference Schemes

| Scheme | Example | Meaning |
| --- | --- | --- |
| `oci://` | `oci://ubuntu:24.04`, `oci://ghcr.io/starsrc/bowl-tool-uv:0.6.12`, `oci://ghcr.io/org/img@sha256:...` | Remote OCI registry reference. Bare registry refs (e.g. `ghcr.io/org/repo:tag` or `ubuntu:24.04`) normalize to `oci://` with Docker Hub defaults (`docker.io/library/<name>` for single-segment names). |
| `gh://` | `gh://starsrc/bowl-tool-uv@v0.6.12` | GitHub Release hosting an OCI Image Layout `.oci.tar` asset (optionally pinned with `@sha256:<hex>`). |
| `local://` | `local://uv:0.6.12` | Locally packed or extracted artifact stored in the local OCI cache and indexed in `layer.refs`. |
| `sha256:<hex>` | `sha256:9b8f...` | Immutable manifest digest reference in the local cache. |

### 2.3 Standard OCI Container Image (`rootfs`)

A manifest whose `config.mediaType` is `application/vnd.oci.image.config.v1+json` (or Docker v2 image config) and whose `artifactType` is absent is interpreted as a **`rootfs`** artifact:

- `layers[]` are treated as an ordered `rootfs` layer stack (index `0` at the bottom, index `N-1` on top).
- Every layer blob is stored and deduplicated independently by its compressed `sha256` digest in `<data-dir>/layers/blobs/sha256/<hex>`.
- Base runtime metadata is extracted from OCI Image Config (`config.Env`, `config.WorkingDir`, `config.User`); `architecture` and `os` populate `compat.os` and `compat.arch`.
- `compat.abi` is auto-detected on first unpack of the `rootfs` stack (see Section 4.4).

### 2.4 Bowl OCI 1.1 Artifact Manifest (`tool`, `data`, custom `rootfs`)

A Bowl Layer is serialized as a standard OCI 1.1 Image Manifest with `artifactType` set to `application/vnd.bowl.layer.v1`:

```json
{
  "schemaVersion": 2,
  "mediaType": "application/vnd.oci.image.manifest.v1+json",
  "artifactType": "application/vnd.bowl.layer.v1",
  "config": {
    "mediaType": "application/vnd.bowl.layer.config.v1+json",
    "digest": "sha256:4a7c9e0b1d2f3a4b5c6d7e8f9a0b1c2d3e4f5a6b7c8d9e0f1a2b3c4d5e6f7a8b",
    "size": 412
  },
  "layers": [
    {
      "mediaType": "application/vnd.oci.image.layer.v1.tar+zstd",
      "digest": "sha256:8f1e2d3c4b5a69788796a5b4c3d2e1f00f1e2d3c4b5a69788796a5b4c3d2e1f0",
      "size": 14820391
    }
  ],
  "annotations": {
    "org.opencontainers.image.title": "uv",
    "org.opencontainers.image.version": "0.6.12",
    "org.opencontainers.image.source": "https://github.com/starsrc/bowl-tool-uv",
    "org.opencontainers.image.created": "2026-12-29T07:30:00Z"
  }
}
```

Normative rules:
1. `schemaVersion` MUST be `2` and `mediaType` MUST be `application/vnd.oci.image.manifest.v1+json`.
2. `artifactType` MUST be `application/vnd.bowl.layer.v1`.
3. `config.mediaType` MUST be `application/vnd.bowl.layer.config.v1+json` and point to a valid `bowl.layer/v1` Config JSON blob (Section 3.1).
4. `layers` MUST contain at least one descriptor; each descriptor's `mediaType` MUST be `application/vnd.oci.image.layer.v1.tar+zstd` (default produced by `pack`/`extract`) or `application/vnd.oci.image.layer.v1.tar+gzip` (or `.tar` on pull).
5. `annotations["org.opencontainers.image.created"]` SHOULD be set explicitly in RFC 3339 UTC format (matching `provenance.created_at`) so manifest digests are reproducible across repeated builds.

### 2.5 Multi-Arch OCI Image Index

Multi-architecture `rootfs` images and `tool` layers natively use a standard OCI Image Index (`application/vnd.oci.image.index.v1+json`):

```json
{
  "schemaVersion": 2,
  "mediaType": "application/vnd.oci.image.index.v1+json",
  "manifests": [
    {
      "mediaType": "application/vnd.oci.image.manifest.v1+json",
      "artifactType": "application/vnd.bowl.layer.v1",
      "digest": "sha256:1111...",
      "size": 684,
      "platform": { "os": "linux", "architecture": "amd64" }
    },
    {
      "mediaType": "application/vnd.oci.image.manifest.v1+json",
      "artifactType": "application/vnd.bowl.layer.v1",
      "digest": "sha256:2222...",
      "size": 684,
      "platform": { "os": "linux", "architecture": "arm64" }
    }
  ]
}
```

- On pull, Bowl resolves an Index by matching the requested target `platform` (`os`, `architecture`, and optional `variant`).
- Architecture-independent layers (`kind: data` or `compat.arch: any`) MAY be published as a single Image Manifest without an enclosing Index.

### 2.6 GitHub Releases & Offline Portable Archive (`.oci.tar`)

For registry-free distribution (GitHub Releases, air-gapped hosts, CI artifacts), Bowl exports and imports standard **OCI Image Layout v1.0.0** tar archives with the `.oci.tar` suffix:

```text
uv-0.6.12-linux-amd64.oci.tar
├── oci-layout                         # {"imageLayoutVersion":"1.0.0"}
├── index.json                         # Entrypoint descriptor(s) with org.opencontainers.image.ref.name
└── blobs/
    └── sha256/
        ├── <manifest-digest>
        ├── <config-digest>
        └── <layer-tar-zstd-digest>
```

Normative rules:
1. `oci-layout` MUST specify `"imageLayoutVersion": "1.0.0"`.
2. `index.json` MUST reference at least one manifest or index descriptor present under `blobs/sha256/`.
3. When importing from `.oci.tar` or pulling from `gh://<owner>/<repo>@<tag>`, Bowl MUST verify every blob's `sha256` digest and byte `size` against its descriptor before committing it to the local OCI blob cache. Any mismatch MUST fail with an integrity error (`ErrIntegrityMismatch`).
4. When a `gh://` reference includes an explicit digest pin, the root manifest/index digest MUST match the pin.

---

## 3. Schemas

### 3.1 `bowl.layer/v1` Config JSON Schema

Media type: `application/vnd.bowl.layer.config.v1+json` (UTF-8 JSON object, maximum 1 MiB).

#### Canonical Example

```json
{
  "schema": "bowl.layer/v1",
  "kind": "tool",
  "name": "uv",
  "version": "0.6.12",
  "prefix": "/opt/bowl/tools/uv",
  "compat": {
    "os": "linux",
    "arch": "amd64",
    "abi": "static"
  },
  "runtime": {
    "path": ["/opt/bowl/tools/uv/bin"],
    "env": {
      "UV_CACHE_DIR": "/tmp/uv-cache"
    }
  },
  "provenance": {
    "source": "extract",
    "from_volume": "vol_01j9abc...",
    "from_commit": "cmt_01j9def...",
    "extract_mode": "subpath",
    "subpath": "/opt/bowl/tools/uv",
    "created_at": "2026-12-29T07:30:00Z"
  }
}
```

#### Field Specification

| Field | Type | Required | Constraints & Semantics |
| --- | --- | --- | --- |
| `schema` | `string` | Yes | MUST equal `"bowl.layer/v1"`. Unknown versions MUST be rejected. |
| `kind` | `string` | Yes | Enum: `"rootfs"`, `"tool"`, `"data"`. |
| `name` | `string` | Yes | Matches `^[a-z0-9][a-z0-9._-]{0,63}$`. MUST NOT contain `/` or `..`. |
| `version` | `string` | Yes | Non-empty printable ASCII string (`<= 128` bytes), e.g. `"0.6.12"`. |
| `prefix` | `string` | Yes | Canonical absolute POSIX path (no trailing `/`, except `"/"`; no `.` or `..` segments). Must satisfy kind placement contract (Section 4.1). |
| `compat` | `object` | Yes | Platform & ABI compatibility block. |
| `compat.os` | `string` | Yes | Target OS (`"linux"` or `"any"`). For `data`, defaults to `"any"`. |
| `compat.arch` | `string` | Yes | Target CPU architecture (`"amd64"`, `"arm64"`, or `"any"`). For `data`, defaults to `"any"`. |
| `compat.abi` | `string` | Conditional | Enum: `"static"`, `"glibc"`, `"musl"`, `"any"`. REQUIRED for `tool`; for `data`, defaults to and MUST be `"any"`; for `rootfs`, optional (omitted or `"any"` triggers dynamic-linker auto-detection on unpack). |
| `runtime` | `object` | No | Declarative runtime environment adjustments (MUST be omitted or empty for `data`). |
| `runtime.path` | `string[]` | No | Absolute directories prepended to `PATH`. Allowed for `rootfs` and `tool`. Entries MUST be clean absolute paths; for `tool`, each entry MUST equal `prefix` or reside beneath `prefix`. |
| `runtime.env` | `map<string,string>` | No | Key-value environment variables. Keys MUST match `^[A-Za-z_][A-Za-z0-9_]*$`. For `tool`, key `"PATH"` is FORBIDDEN (use `runtime.path`). |
| `runtime.workdir` | `string` | No | Default working directory. Allowed ONLY for `rootfs`; MUST be omitted for `tool` and `data`. |
| `runtime.user` | `string` | No | Default user (`uid[:gid]` or username). Allowed ONLY for `rootfs`; MUST be omitted for `tool` and `data`. |
| `provenance` | `object` | No | Optional audit/build lineage metadata. |
| `provenance.source` | `string` | No | Enum: `"pack"`, `"extract"`, `"import"`. |
| `provenance.from_volume` | `string` | No | Source Volume ID when `source == "extract"`. |
| `provenance.from_commit` | `string` | No | Source Commit ID when `source == "extract"`. |
| `provenance.from_base_commit` | `string` | No | Base Commit ID when `extract_mode == "diff"`. |
| `provenance.extract_mode` | `string` | No | Enum: `"whole"`, `"subpath"`, `"diff"`. |
| `provenance.subpath` | `string` | No | Extracted subpath when `extract_mode == "subpath"`. |
| `provenance.created_at` | `string` | No | RFC 3339 UTC timestamp (e.g. `"2026-12-29T07:30:00Z"`). |

Unknown top-level fields SHOULD be rejected during strict validation of `bowl.layer/v1` to catch manifest typos early.

---

### 3.2 `bowl-layer.yaml` DIY Manifest Schema

`bowl-layer.yaml` is the concise human-authored manifest used with `bowl layer pack`.

#### Tool Layer Example

```yaml
schema: bowl.layer/v1
kind: tool
name: uv
version: 0.6.12
prefix: /opt/bowl/tools/uv        # optional for tool; defaults to /opt/bowl/tools/<name>
root: ./dist                      # optional; defaults to "." (files staged relative to prefix)
compat:
  os: linux
  arch: amd64
  abi: static                     # static | glibc | musl | any
runtime:
  path:
    - /opt/bowl/tools/uv/bin
  env:
    UV_CACHE_DIR: /tmp/uv-cache
annotations:
  org.opencontainers.image.source: https://github.com/starsrc/bowl-tool-uv
```

#### Data Layer Example

```yaml
schema: bowl.layer/v1
kind: data
name: company-skills
version: 1.2.0
prefix: /workspace/skills
root: ./skills
```

#### Field Specification

| Field | Type | Default | Notes |
| --- | --- | --- | --- |
| `schema` | `string` | *(required)* | MUST be `"bowl.layer/v1"`. |
| `kind` | `string` | *(required)* | `"rootfs"`, `"tool"`, or `"data"`. |
| `name` | `string` | *(required)* | Valid layer name (`^[a-z0-9][a-z0-9._-]{0,63}$`). |
| `version` | `string` | *(required)* | Layer version string. |
| `prefix` | `string` | `/opt/bowl/tools/<name>` for `tool`; `/` for `rootfs`; *(required for `data`)* | Target mount prefix. Validated against Section 4.1. |
| `root` | `string` | `"."` | Local directory (relative to `bowl-layer.yaml`) whose contents are packed into `prefix`. The `bowl-layer.yaml` file itself is automatically excluded when `root` is `"."`. |
| `compression` | `string` | `"zstd"` | `"zstd"` (`tar+zstd`) or `"gzip"` (`tar+gzip`). |
| `compat` | `object` | `{os: "any", arch: "any", abi: "any"}` for `data`; required `os`/`arch`/`abi` for `tool` | Copied directly into `bowl.layer/v1` Config. |
| `runtime` | `object` | empty | Copied into Config; validated against kind rules. |
| `annotations` | `map<string,string>` | empty | Merged into OCI Manifest `annotations`. `org.opencontainers.image.title` and `version` default to `name` and `version`. |

#### Supported Authoring Workflows

1. **`bowl layer pack` (DIY Directory):** Place binaries/files under a directory with `bowl-layer.yaml` and run `bowl layer pack .`. Bowl sanitizes entries, rebases paths under `prefix`, emits a deterministic `tar+zstd` blob, and writes a `bowl.layer/v1` OCI 1.1 Artifact into the local cache.
2. **`bowl layer extract` (From Live Volume):** Install or build artifacts inside a Bowl sandbox Volume, commit, and run `bowl layer extract` in `whole`, `subpath`, or `diff` mode (Section 5.3).
3. **Standard `FROM scratch` Dockerfile:** Build a standard OCI artifact/image containing files strictly under `/opt/bowl/tools/<name>` (or data prefix), then tag/push or wrap with `bowl.layer/v1` metadata.

---

## 4. Hard Contracts (`rootfs`, `tool`, `data`)

All contracts below are enforced deterministically at **Pack**, **Extract**, **Pull/Import Verification**, and **Compose** time. Violations MUST fail fast with structured errors rather than silently degrading.

### 4.1 Contract Summary Matrix

| Contract | `rootfs` (incl. standard OCI images) | `tool` | `data` |
| --- | --- | --- | --- |
| **Stack position** | Contiguous bottom segment only (`[base rootfs, rootfs delta...]`); no `rootfs` layer MAY appear after any `tool` or `data` layer | Stacked above the `rootfs` segment in declared order | Stacked above the `rootfs` segment (or standalone for `data` volumes) |
| **Allowed `prefix` / `mount_path`** | Fixed `/` | Default `/opt/bowl/tools/<name>`; whitelist ONLY: `/opt/<subpath>` or `/usr/local/bowl/<subpath>`. **Forbidden system dirs rejected.** | Explicit non-system `prefix` required; Compose MAY override via `mount_path` (same forbidden system dir rules). |
| **OCI Whiteouts (`.wh.*`)** | Allowed (`.wh.<name>` and `.wh..wh..opq`) | **FORBIDDEN** | **FORBIDDEN** by default (`strict`, `overwrite`); allowed ONLY with `strategy: patch` (confined to `mount_path`). |
| **Path collisions** | Upper overwrites lower (standard OCI) | **Conflict is error** (overwrite not permitted) | `strict` (default: conflict is error), `overwrite` (replace colliding paths), or `patch` (overwrite + whiteout). |
| **Security sanitization** | Reject `..` escape & out-of-bounds hardlinks | Reject `..` escape, out-of-bounds hardlinks, paths outside `prefix`, **`setuid`/`setgid`**, and **char/block devices**. | Reject `..` escape, out-of-bounds hardlinks, paths outside `prefix`, **`setuid`/`setgid`**, and **char/block devices**. |
| **ABI check (`compat.abi`)** | Explicit config or auto-detected (`glibc` / `musl` / `unknown`) | `static \| glibc \| musl \| any`; cross-checked against `rootfs` ABI | Default `any` |
| **Runtime (`runtime`)** | Provides base `PATH`, `ENV`, `WORKDIR`, `USER` | **No init scripts**; `path` prepended to `PATH`; cross-layer `env` conflict is error unless explicitly overridden at Compose. | MUST NOT modify runtime environment. |

### 4.2 Placement & Path Rules

1. **Tool Prefix Whitelist:** A `tool` layer's `prefix` MUST match one of:
   - `/opt/<segment>[/<segment>...]` (strictly beneath `/opt`, never `/opt` itself), OR
   - `/usr/local/bowl/<segment>[/<segment>...]` (strictly beneath `/usr/local/bowl`, never `/usr/local/bowl` itself).
   Default when omitted in `bowl-layer.yaml`: `/opt/bowl/tools/<name>`.
2. **Forbidden System Directories:** Neither `tool` nor `data` layers (via `prefix` or Compose `mount_path`) MAY target or reside inside the following system paths:
   - `/`, `/bin`, `/sbin`, `/usr` (except `/usr/local/bowl/...` for `tool`/`data`), `/lib`, `/lib32`, `/lib64`, `/libx32`, `/etc`, `/var`, `/proc`, `/sys`, `/dev`, `/run`, `/boot`, `/root`, `/tmp`.
3. **Tar Entry Containment:**
   - Every entry inside a `tool` or `data` tar blob MUST normalize to a path equal to `prefix` or strictly beneath `prefix` (except shared parent directory headers along the path from `/` to `prefix`, which are ignored/merged as directory scaffolding).
   - Any entry outside `prefix` MUST fail validation.
   - When a `data` layer is composed with an overridden `mount_path`, entries are deterministically remapped from `config.prefix` to `mount_path` prior to tree application.
4. **Shared Ancestor Directories:** Existing directory entries that form ancestor paths (e.g. `/opt`, `/opt/bowl`, `/opt/bowl/tools`) or identical directory-to-directory merges do NOT count as conflicts, provided neither side is a non-directory (file/symlink). File-vs-file, file-vs-dir, dir-vs-file, or symlink collisions MUST raise a conflict error under `tool` and `data (strategy: strict)`.

### 4.3 Tar & Filesystem Security Sanitization

During `pack`, `extract`, and `compose` stream processing:

1. **Path Traversal:** Any tar entry path containing `..` after lexical splitting, NUL bytes, or escaping `/` MUST be rejected immediately.
2. **Hardlink Containment:** Hardlink (`TypeLink`) target paths MUST normalize cleanly within the layer's allowed prefix (and `/` for `rootfs`) and reference an existing non-directory entry already materialized in the tree. Out-of-bounds hardlinks MUST be rejected.
3. **Symlinks:** Symlinks (`TypeSymlink`) are stored as pure virtual POSIX symlink metadata inside `volume/fstree` (never dereferenced on the host filesystem).
4. **Privilege Bits & Device Nodes (`tool` and `data`):**
   - Any entry with `setuid` (`04000`) or `setgid` (`02000`) mode bits MUST be rejected.
   - Any character device (`TypeChar`) or block device (`TypeBlock`) entry MUST be rejected.
5. **Whiteout Restrictions:**
   - `.wh.<name>` (delete single entry) and `.wh..wh..opq` (opaque directory clearing lower entries) are valid ONLY in `rootfs` layers and `data` layers explicitly mounted with `strategy: patch`.
   - Any `.wh.*` entry encountered in a `tool` layer or in a `data` layer with `strategy: strict` or `overwrite` MUST be rejected.
   - In `data (strategy: patch)`, whiteouts MUST NOT target paths outside the layer's effective `mount_path`.
6. **Deterministic Tar Generation (`pack` & `extract`):** Entries MUST be written in canonical lexicographical path order with normalized header format (PAX/USTAR) so identical file trees produce identical `sha256` layer digests.

### 4.4 Platform & ABI Compatibility Cross-Check

At Compose time, every layer in the stack is cross-checked against the target platform and the base `rootfs`:

1. **OS & Arch:** If a layer declares `compat.os` other than `"any"`, it MUST match the target `os` (and `rootfs` `os`). If `compat.arch` is other than `"any"`, it MUST match the target `arch` (and `rootfs` `arch`).
2. **`rootfs` ABI Detection:**
   - If the `rootfs` is a Bowl Layer with an explicit `compat.abi` in `{"glibc", "musl", "static"}`, that value is authoritative.
   - For standard OCI images—or Bowl `rootfs` layers with `compat.abi` omitted or set to `"any"`—Bowl detects the libc ABI during `rootfs` unpack and persists `detected_abi` in `layer.blobs` / `layer.artifacts`:
     - Presence of `/lib/ld-musl-*.so*` or `/usr/lib/ld-musl-*.so*` → `musl`
     - Presence of `/lib*/ld-linux*.so*` or `/usr/lib*/ld-linux*.so*` → `glibc`
     - Otherwise → `unknown` (e.g. `scratch` or static-only distroless)
3. **ABI Compatibility Matrix:**

| `tool.compat.abi` | `rootfs` = `glibc` | `rootfs` = `musl` | `rootfs` = `unknown` / `static` |
| --- | --- | --- | --- |
| `static` | Allow | Allow | Allow |
| `any` | Allow | Allow | Allow |
| `glibc` | Allow | **Reject** | **Reject** |
| `musl` | **Reject** | Allow | **Reject** |

### 4.5 Runtime Environment Merging (`runtime`)

Composition produces a deterministic `RuntimeConfig` (`PATH`, `ENV`, `WORKDIR`, `USER`) returned on the created Volume:

1. **No Init Scripts:** `tool` and `data` layers MUST NOT define startup scripts, entrypoint wrappers, or lifecycle hooks.
2. **Base Values:** `rootfs` initializes `WORKDIR`, `USER`, base `ENV`, and base `PATH` (defaulting to `/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin` if unset in the OCI image config).
3. **`PATH` Prepending:** Collecting `tool` layers in declared stack order `[tool_1, tool_2, ..., tool_k]`, their `runtime.path` entries are prepended ahead of `rootfs`'s `PATH`:
   ```text
   effective PATH = dedup( tool_1.path..., tool_2.path..., ..., tool_k.path..., rootfs.PATH... )
   ```
   Deduplication preserves the **first** occurrence. Example: `--layer uv --layer python` yields `/opt/bowl/tools/uv/bin:/opt/bowl/tools/python/bin:/usr/local/bin:/usr/bin:/bin`.
4. **`ENV` Conflict Detection & Override:**
   - `tool` layers MUST NOT set `PATH` inside `runtime.env`.
   - For all other keys, if two `tool` layers define the same key with different values—or a `tool` layer defines a key already set to a different value by `rootfs`—Compose MUST return an `ENV` conflict error.
   - Callers resolve conflicts explicitly via `ComposeSpec.EnvOverrides[key] = value`, which supersedes colliding layer values deterministically.
   - Setting identical `key=value` across layers is idempotent and permitted.
5. **`data` Layers:** MUST NOT declare `runtime.path`, `runtime.env`, `runtime.workdir`, or `runtime.user`.

---

## 5. Lifecycle Architecture

```mermaid
flowchart LR
    Reg["OCI Registry / ghcr.io<br/>& GitHub Releases (.oci.tar)"]
    Cache["Local OCI Blob Cache<br/><data-dir>/layers/blobs/sha256/<hex><br/>+ PG layer.*"]
    Compose["Compose Engine<br/>(Longest-Prefix CoW Cache<br/>+ Singleflight)"]
    Vol["Volume / fstree<br/>(objectstore + ext4meta)"]
    DIY["Local Dir +<br/>bowl-layer.yaml"]

    Reg -- "Pull (digest-verified,<br/>skip cached blobs)" --> Cache
    Cache -- "Push (zero-recompress)<br/>/ Export (.oci.tar)" --> Reg
    DIY -- "Pack (sanitize +<br/>deterministic tar+zstd)" --> Cache
    Cache -- "Compose (O(1) Clone<br/>+ delta unpack)" --> Compose
    Compose -- "MaterializeTree /<br/>Cache Hit TreeID" --> Vol
    Vol -- "Extract<br/>(whole | subpath | diff)" --> Cache
```

### 5.1 Pull (Content-Addressed Local OCI Blob Cache)

- **Storage Layout:** `<data-dir>/layers/blobs/sha256/<hex>` stores immutable manifests, configs, and compressed layer blobs verbatim (exact wire bytes, zero transcoding).
- **Metadata Tables (PostgreSQL `layer` schema):**
  - `layer.artifacts`: immutable manifest/config metadata indexed by manifest `digest` (`kind`, `name`, `version`, `prefix`, `compat`, `runtime`, `layer_digests`, `media_type`, `artifact_type`).
  - `layer.blobs`: local blob inventory (`digest`, `media_type`, `size`, `diff_id`, `detected_abi`).
  - `layer.refs`: mutable logical references (`oci://...`, `gh://...`, `local://...`) → manifest `digest`.
- **Pull Flow:**
  1. Resolve reference (`oci://` via OCI Distribution v1.1 API, or `gh://` via GitHub Releases `.oci.tar`).
  2. If the root descriptor is an OCI Image Index / Docker Manifest List, select the manifest matching the target `os/arch[/variant]`.
  3. Fetch manifest & config; inspect descriptor graph.
  4. For every blob already present in `<data-dir>/layers/blobs/sha256/<hex>`, skip network download automatically (cross-image & cross-artifact deduplication).
  5. Stream missing blobs through atomic ingest files with strict `sha256` digest & size verification, rename read-only into `blobs/sha256/<hex>`, and record rows in `layer.blobs`, `layer.artifacts`, and `layer.refs`.

### 5.2 Compose (Incremental Longest-Prefix CoW Cache)

Composition materializes a `ComposeSpec` (optional `rootfs` + ordered `layers[]` with optional `mount_path`, `strategy`, and `env_overrides`) into a sealed `volume.TreeID` + merged `RuntimeConfig`:

1. **Resolve & Validate:** Expand the `ComposeSpec` into a canonical sequence of blob steps `S[0..N-1]`—expanding the contiguous bottom `rootfs` segment (`base rootfs` multi-layer blobs followed by any `rootfs` delta blobs) first, then each `tool`/`data` blob—validate all static contracts (Section 4: stack ordering, placement, OS/arch, runtime merging, and ABI cross-check whenever `rootfs` ABI is already known from config or cached `detected_abi`), and compute the merged `RuntimeConfig`.
2. **Prefix `stack_digest` Calculation:** For every prefix `0..k`, compute a deterministic SHA-256 `stack_digest` chaining only filesystem-affecting inputs:
   - previous prefix `stack_digest` (or empty seed for `k = 0`),
   - blob `digest`,
   - layer `kind`,
   - effective `mount_path` (remapped prefix),
   - conflict `strategy` (`rootfs_oci` | `strict` | `overwrite` | `patch`).

   Because `EnvOverrides` do not alter the filesystem tree, they are excluded from `stack_digest`: sandboxes sharing the same layer files with different `EnvOverrides` still share the same cached `TreeID` and `ext4meta` cache while receiving their merged `RuntimeConfig` (with base layer `runtime_json` cached alongside the entry).
3. **Longest-Prefix Cache Probe (`layer.compose_cache`) & Cold-Cache ABI Gate:** Query `layer.compose_cache` from `k = N-1` down to `0` for the longest existing sealed `volume.TreeID`:
   - **Full Hit (`k = N-1`):** Return cached `(TreeID, Usage, RuntimeConfig)` immediately. Volume creation performs an `O(1)` CoW clone and reuses pre-synthesized `ext4meta` (`volume.tree_cache_entries`) with zero tar decompression.
   - **Partial Hit (`0 <= k < N-1`, e.g. cached `rootfs` segment):** Acquire a per-`stack_digest` singleflight lock (`keyedLocker[stackDigest]`), re-check cache, then call `volume.MaterializeTree(ctx, hitTreeID, applyRemaining)` to `O(1)` clone from `hitTreeID`, stream-unpack only steps `k+1..N-1` through `tar_sanitize` into batched tree writes (`ApplyTreeOpsBatch` + `WriteFilesBatch`), seal the resulting tree, and store the new `compose_cache` checkpoint.
   - **Full Miss:** Materialize from an empty tree, checkpointing `compose_cache` at the **end of the `rootfs` segment** (so all tool combinations sharing the same base OS + optional `rootfs` deltas unpack the base segment only once) and at the **final stack top `N-1`**.
   - **Cold-Cache `rootfs` ABI Check:** When `rootfs` is a cold standard OCI image (or Bowl `rootfs` with omitted/`"any"` `compat.abi`) whose `detected_abi` is not yet cached, Compose materializes and checkpoints the `rootfs` segment first, records `detected_abi`, and executes the ABI cross-check against all `tool` layers (Section 4.4) **before** unpacking or applying any `tool` layer. If incompatible, Compose fails immediately without materializing the `tool` layers (keeping the valid `rootfs` checkpoint cached for reuse).
4. **Concurrency Deduplication:** Singleflight locking keyed by `stack_digest` ensures concurrent sandbox launches requesting the same stack perform only one unpack.

### 5.3 Extract (`whole` | `subpath` | `diff`)

Bowl creates new `bowl.layer/v1` OCI 1.1 Artifacts directly from committed Volumes via `volume.ExportStream`:

| Mode | Input | Default Output Kind | Behavior |
| --- | --- | --- | --- |
| `whole` | `(volume, commitRef)` | `rootfs` | Streams the entire committed POSIX tree rooted at `/` into a deterministic `tar+zstd` blob. |
| `subpath` | `(volume, commitRef, subpath)` | `tool` or `data` | Streams only the subtree at `subpath` (validated against `tool`/`data` prefix & security rules) into a deterministic `tar+zstd` blob. |
| `diff` | `(volume, baseRef, targetRef)` | `rootfs` delta or `data` (`patch`) | Computes `baseRef..targetRef` changes and streams added/modified entries plus OCI whiteouts (`.wh.<name>`, `.wh..wh..opq`) for deletions/replacements. |

Every extracted artifact records `provenance` (`source: "extract"`, `from_volume`, `from_commit`, optional `from_base_commit`, `extract_mode`, `subpath`, `created_at`), writes the blob, config, and OCI 1.1 Artifact Manifest into `<data-dir>/layers/blobs/sha256/`, and registers a `local://<name>:<version>` reference.

### 5.4 Push & Export

- **Push (`bowl layer push <localRef> <targetRef>`):** Copies the exact manifest, config, and layer blobs from the local OCI blob cache to any OCI 1.1 registry using `oras.Copy` with zero recompression and digest preservation. Authentication automatically reuses Docker credential configuration (`$DOCKER_CONFIG/config.json` or `~/.docker/config.json`) and native credential helpers, or explicit credentials.
- **Export (`bowl layer export <ref> <dest.oci.tar>`):** Packages the artifact's manifest (or Index), config, and layer blobs into a self-contained standard OCI Image Layout `.oci.tar` archive suitable for GitHub Releases or offline import.

### 5.5 Prune & Garbage Collection

Because `internal/layer` and `internal/volume/fstree` maintain strictly separate storage domains, pruning is clean and free of cross-module refcount hazards:

1. **Ref Removal (`DELETE /v1/layers/{ref}`):** Removes the logical reference from `layer.refs`. Blobs remain intact while referenced by any other ref or active artifact.
2. **Blob GC (`POST /v1/layers/prune`):** Computes the reachable digest set from all live `layer.refs` → `layer.artifacts` → `config`/`layers` descriptors, deletes unreachable `layer.artifacts` and `layer.blobs` rows, and unlinks unreferenced files under `<data-dir>/layers/blobs/sha256/`.
3. **Compose Cache Eviction:** When pruning or enforcing cache quotas, `internal/layer` evicts stale/LRU `layer.compose_cache` entries and invokes `volume.ReclaimCachedTree(ctx, treeID)` so `internal/volume` synchronously reclaims the cached `fstree` snapshot and its `ext4meta` cache through its own refcount machinery.
