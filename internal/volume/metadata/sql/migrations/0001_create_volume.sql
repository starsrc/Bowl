CREATE SCHEMA IF NOT EXISTS volume;

CREATE TABLE IF NOT EXISTS volume.volumes (
    id              TEXT PRIMARY KEY,
    name            TEXT NOT NULL DEFAULT '',
    default_branch  TEXT NOT NULL,
    max_bytes       BIGINT NOT NULL DEFAULT 0 CHECK (max_bytes >= 0),
    max_files       BIGINT NOT NULL DEFAULT 0 CHECK (max_files >= 0),
    created_at_ns   BIGINT NOT NULL,
    updated_at_ns   BIGINT NOT NULL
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
    upper_tree_id   TEXT NOT NULL DEFAULT '',
    upper_bytes     BIGINT NOT NULL DEFAULT 0 CHECK (upper_bytes >= 0),
    upper_files     BIGINT NOT NULL DEFAULT 0 CHECK (upper_files >= 0),
    PRIMARY KEY (volume_id, name)
);
CREATE INDEX IF NOT EXISTS idx_branches_commit_id ON volume.branches (commit_id);
CREATE UNIQUE INDEX IF NOT EXISTS idx_branches_upper_tree_id
    ON volume.branches (upper_tree_id)
    WHERE upper_tree_id <> '';

CREATE TABLE IF NOT EXISTS volume.mounts (
    id              TEXT PRIMARY KEY,
    volume_id       TEXT NOT NULL REFERENCES volume.volumes(id) ON DELETE RESTRICT,
    branch          TEXT,
    commit_id       TEXT REFERENCES volume.commits(id) ON DELETE RESTRICT,
    mode            TEXT NOT NULL CHECK (mode IN ('ro', 'rw')),
    holder_id       TEXT NOT NULL,
    created_at_ns   BIGINT NOT NULL,
    heartbeat_at_ns BIGINT NOT NULL,
    expires_at_ns   BIGINT NOT NULL,
    pinned_tree_id  TEXT NOT NULL DEFAULT '',
    FOREIGN KEY (volume_id, branch) REFERENCES volume.branches(volume_id, name) ON DELETE RESTRICT
);
CREATE UNIQUE INDEX IF NOT EXISTS volume_mounts_unique_rw_branch
    ON volume.mounts (volume_id, branch)
    WHERE mode = 'rw';
CREATE INDEX IF NOT EXISTS volume_mounts_expires_at_idx
    ON volume.mounts (expires_at_ns);
CREATE INDEX IF NOT EXISTS idx_mounts_pinned_tree_id
    ON volume.mounts (pinned_tree_id)
    WHERE pinned_tree_id <> '';
