CREATE SCHEMA IF NOT EXISTS volume;

CREATE TABLE IF NOT EXISTS volume.volumes (
    id              TEXT PRIMARY KEY,
    name            TEXT NOT NULL DEFAULT '',
    default_branch  TEXT NOT NULL,
    max_bytes       BIGINT NOT NULL DEFAULT 0 CHECK (max_bytes >= 0),
    max_files       BIGINT NOT NULL DEFAULT 0 CHECK (max_files >= 0),
    created_at_ns   BIGINT NOT NULL,
    updated_at_ns   BIGINT NOT NULL,
    kind            TEXT NOT NULL DEFAULT 'data' CHECK (kind IN ('data', 'rootfs')),
    image_ref       TEXT NOT NULL DEFAULT '',
    layer_refs      TEXT[] NOT NULL DEFAULT '{}',
    runtime_json    JSONB NOT NULL DEFAULT '{}'::jsonb
);

CREATE TABLE IF NOT EXISTS volume.commits (
    id              TEXT PRIMARY KEY,
    volume_id       TEXT NOT NULL REFERENCES volume.volumes(id) ON DELETE CASCADE,
    tree_id         TEXT NOT NULL UNIQUE,
    parent_ids      TEXT[] NOT NULL DEFAULT '{}',
    merged_subpath  TEXT NOT NULL DEFAULT '',
    message         TEXT NOT NULL DEFAULT '',
    author          TEXT NOT NULL DEFAULT '',
    snapshot_bytes  BIGINT NOT NULL DEFAULT 0 CHECK (snapshot_bytes >= 0),
    snapshot_files  BIGINT NOT NULL DEFAULT 0 CHECK (snapshot_files >= 0),
    created_at_ns   BIGINT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_commits_volume_id ON volume.commits (volume_id);

CREATE TABLE IF NOT EXISTS volume.branches (
    volume_id       TEXT NOT NULL REFERENCES volume.volumes(id) ON DELETE CASCADE,
    name            TEXT NOT NULL,
    commit_id       TEXT NOT NULL REFERENCES volume.commits(id),
    created_at_ns   BIGINT NOT NULL,
    updated_at_ns   BIGINT NOT NULL,
    PRIMARY KEY (volume_id, name)
);
CREATE INDEX IF NOT EXISTS idx_branches_commit_id ON volume.branches (commit_id);

CREATE TABLE IF NOT EXISTS volume.mounts (
    id              TEXT PRIMARY KEY,
    volume_id       TEXT NOT NULL REFERENCES volume.volumes(id) ON DELETE RESTRICT,
    branch          TEXT NOT NULL,
    mode            TEXT NOT NULL CHECK (mode IN ('ro', 'rw')),
    holder_id       TEXT NOT NULL,
    created_at_ns   BIGINT NOT NULL,
    heartbeat_at_ns BIGINT NOT NULL,
    expires_at_ns   BIGINT NOT NULL,
    FOREIGN KEY (volume_id, branch) REFERENCES volume.branches(volume_id, name) ON DELETE RESTRICT
);
CREATE UNIQUE INDEX IF NOT EXISTS volume_mounts_unique_rw_branch
    ON volume.mounts (volume_id, branch)
    WHERE mode = 'rw';
CREATE INDEX IF NOT EXISTS volume_mounts_expires_at_idx
    ON volume.mounts (expires_at_ns);

CREATE TABLE IF NOT EXISTS volume.tree_cache_entries (
    tree_id                     TEXT PRIMARY KEY,
    parent_tree_id              TEXT NOT NULL DEFAULT '',
    format_version              INT NOT NULL DEFAULT 1,
    ext4_disk_size_bytes        BIGINT NOT NULL CHECK (ext4_disk_size_bytes > 0),
    raw_meta_extents            JSONB NOT NULL,
    raw_meta_bytes              BIGINT NOT NULL CHECK (raw_meta_bytes >= 0),
    raw_meta_compressed_bytes   BIGINT NOT NULL CHECK (raw_meta_compressed_bytes >= 0),
    ext4_meta_extents           JSONB NOT NULL,
    ext4_meta_bytes             BIGINT NOT NULL CHECK (ext4_meta_bytes >= 0),
    ext4_meta_compressed_bytes  BIGINT NOT NULL CHECK (ext4_meta_compressed_bytes >= 0),
    inode_count                 BIGINT NOT NULL DEFAULT 0 CHECK (inode_count >= 0),
    created_at_ns               BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS volume.tree_cache_object_refs (
    object_key  TEXT PRIMARY KEY,
    ref_count   BIGINT NOT NULL CHECK (ref_count > 0)
);

CREATE TABLE IF NOT EXISTS volume.tree_cache_pending_object_deletes (
    object_key      TEXT PRIMARY KEY,
    created_at_ns   BIGINT NOT NULL
);
