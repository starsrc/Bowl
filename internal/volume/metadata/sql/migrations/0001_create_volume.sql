CREATE SCHEMA IF NOT EXISTS volume;

CREATE TABLE IF NOT EXISTS volume.tree_nodes (
    hash          TEXT PRIMARY KEY,
    ref_count     BIGINT NOT NULL CHECK (ref_count > 0),
    subtree_bytes BIGINT NOT NULL DEFAULT 0 CHECK (subtree_bytes >= 0),
    subtree_files BIGINT NOT NULL DEFAULT 0 CHECK (subtree_files >= 0),
    entries       JSONB NOT NULL,
    child_hashes  TEXT[] NOT NULL DEFAULT '{}',
    object_keys   TEXT[] NOT NULL DEFAULT '{}'
);

CREATE TABLE IF NOT EXISTS volume.volumes (
    id             TEXT PRIMARY KEY,
    name           TEXT NOT NULL DEFAULT '',
    default_branch TEXT NOT NULL DEFAULT 'main',
    max_bytes      BIGINT NOT NULL DEFAULT 0 CHECK (max_bytes >= 0),
    max_files      BIGINT NOT NULL DEFAULT 0 CHECK (max_files >= 0),
    created_at_ns  BIGINT NOT NULL,
    updated_at_ns  BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS volume.commits (
    id            TEXT PRIMARY KEY,
    volume_id     TEXT NOT NULL REFERENCES volume.volumes(id) ON DELETE CASCADE,
    root_hash     TEXT NOT NULL REFERENCES volume.tree_nodes(hash),
    parent_ids    TEXT[] NOT NULL DEFAULT '{}',
    message       TEXT NOT NULL DEFAULT '',
    author        TEXT NOT NULL DEFAULT '',
    created_at_ns BIGINT NOT NULL
);

CREATE INDEX IF NOT EXISTS volume_commits_volume_id_idx ON volume.commits(volume_id);

CREATE TABLE IF NOT EXISTS volume.branches (
    volume_id      TEXT NOT NULL REFERENCES volume.volumes(id) ON DELETE CASCADE,
    name           TEXT NOT NULL,
    commit_id      TEXT NOT NULL REFERENCES volume.commits(id),
    work_root_hash TEXT NOT NULL REFERENCES volume.tree_nodes(hash),
    created_at_ns  BIGINT NOT NULL,
    updated_at_ns  BIGINT NOT NULL,
    PRIMARY KEY (volume_id, name)
);

CREATE TABLE IF NOT EXISTS volume.mounts (
    id            TEXT PRIMARY KEY,
    volume_id     TEXT NOT NULL REFERENCES volume.volumes(id) ON DELETE RESTRICT,
    branch        TEXT,
    commit_id     TEXT REFERENCES volume.commits(id) ON DELETE RESTRICT,
    mode          TEXT NOT NULL CHECK (mode IN ('ro', 'rw')),
    mountpoint    TEXT NOT NULL DEFAULT '',
    created_at_ns BIGINT NOT NULL,
    heartbeat_ns  BIGINT NOT NULL,
    expires_at_ns BIGINT NOT NULL,
    CHECK ((branch IS NOT NULL) <> (commit_id IS NOT NULL)),
    CHECK (mode = 'ro' OR branch IS NOT NULL)
);

CREATE UNIQUE INDEX IF NOT EXISTS volume_mounts_unique_rw_branch
    ON volume.mounts(volume_id, branch)
    WHERE mode = 'rw';

CREATE TABLE IF NOT EXISTS volume.object_refs (
    object_key TEXT PRIMARY KEY,
    ref_count  BIGINT NOT NULL CHECK (ref_count > 0)
);
