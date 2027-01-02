CREATE SCHEMA IF NOT EXISTS vfs;

CREATE TABLE IF NOT EXISTS vfs.workspaces (
    id             TEXT PRIMARY KEY,
    base_root_hash TEXT NOT NULL DEFAULT '',
    next_ino       BIGINT NOT NULL DEFAULT 2 CHECK (next_ino >= 2),
    used_bytes     BIGINT NOT NULL DEFAULT 0 CHECK (used_bytes >= 0),
    used_files     BIGINT NOT NULL DEFAULT 0 CHECK (used_files >= 0),
    max_bytes      BIGINT NOT NULL DEFAULT 0 CHECK (max_bytes >= 0),
    max_files      BIGINT NOT NULL DEFAULT 0 CHECK (max_files >= 0),
    dirty          BOOLEAN NOT NULL DEFAULT FALSE,
    created_at_ns  BIGINT NOT NULL,
    updated_at_ns  BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS vfs.inodes (
    workspace_id   TEXT NOT NULL REFERENCES vfs.workspaces(id) ON DELETE CASCADE,
    ino            BIGINT NOT NULL,
    kind           SMALLINT NOT NULL CHECK (kind IN (1, 2, 3)),
    mode           INTEGER NOT NULL,
    uid            INTEGER NOT NULL DEFAULT 0,
    gid            INTEGER NOT NULL DEFAULT 0,
    nlink          INTEGER NOT NULL DEFAULT 1 CHECK (nlink >= 0),
    size           BIGINT NOT NULL DEFAULT 0 CHECK (size >= 0),
    mtime_ns       BIGINT NOT NULL,
    ctime_ns       BIGINT NOT NULL,
    symlink_target TEXT NOT NULL DEFAULT '',
    content_hash   TEXT NOT NULL DEFAULT '',
    extents        JSONB NOT NULL DEFAULT '[]',
    base_node_hash TEXT NOT NULL DEFAULT '',
    expanded       BOOLEAN NOT NULL DEFAULT TRUE,
    dirty          BOOLEAN NOT NULL DEFAULT FALSE,
    PRIMARY KEY (workspace_id, ino)
);

CREATE TABLE IF NOT EXISTS vfs.dentries (
    workspace_id TEXT NOT NULL,
    parent_ino   BIGINT NOT NULL,
    name         TEXT NOT NULL,
    child_ino    BIGINT NOT NULL,
    kind         SMALLINT NOT NULL,
    PRIMARY KEY (workspace_id, parent_ino, name),
    FOREIGN KEY (workspace_id, parent_ino) REFERENCES vfs.inodes(workspace_id, ino) ON DELETE CASCADE,
    FOREIGN KEY (workspace_id, child_ino)  REFERENCES vfs.inodes(workspace_id, ino)
);

CREATE INDEX IF NOT EXISTS vfs_dentries_child_idx ON vfs.dentries(workspace_id, child_ino);

CREATE TABLE IF NOT EXISTS vfs.xattrs (
    workspace_id TEXT NOT NULL,
    ino          BIGINT NOT NULL,
    name         TEXT NOT NULL,
    value        BYTEA NOT NULL,
    PRIMARY KEY (workspace_id, ino, name),
    FOREIGN KEY (workspace_id, ino) REFERENCES vfs.inodes(workspace_id, ino) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS vfs.sessions (
    id            TEXT PRIMARY KEY,
    workspace_id  TEXT NOT NULL REFERENCES vfs.workspaces(id) ON DELETE CASCADE,
    expires_at_ns BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS vfs.flocks (
    workspace_id TEXT NOT NULL,
    ino          BIGINT NOT NULL,
    session_id   TEXT NOT NULL REFERENCES vfs.sessions(id) ON DELETE CASCADE,
    owner        BIGINT NOT NULL,
    lock_type    SMALLINT NOT NULL CHECK (lock_type IN (1, 2)),
    PRIMARY KEY (workspace_id, ino, session_id, owner),
    FOREIGN KEY (workspace_id, ino) REFERENCES vfs.inodes(workspace_id, ino) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS vfs.plocks (
    workspace_id TEXT NOT NULL,
    ino          BIGINT NOT NULL,
    session_id   TEXT NOT NULL REFERENCES vfs.sessions(id) ON DELETE CASCADE,
    owner        BIGINT NOT NULL,
    pid          INTEGER NOT NULL,
    lock_type    SMALLINT NOT NULL CHECK (lock_type IN (1, 2)),
    start_off    BIGINT NOT NULL,
    end_off      BIGINT NOT NULL,
    PRIMARY KEY (workspace_id, ino, session_id, owner, start_off, end_off),
    FOREIGN KEY (workspace_id, ino) REFERENCES vfs.inodes(workspace_id, ino) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS vfs.open_files (
    session_id   TEXT NOT NULL REFERENCES vfs.sessions(id) ON DELETE CASCADE,
    workspace_id TEXT NOT NULL,
    ino          BIGINT NOT NULL,
    open_count   INTEGER NOT NULL DEFAULT 1 CHECK (open_count > 0),
    PRIMARY KEY (session_id, ino),
    FOREIGN KEY (workspace_id, ino) REFERENCES vfs.inodes(workspace_id, ino) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS vfs_open_files_ino_idx ON vfs.open_files(workspace_id, ino);

CREATE TABLE IF NOT EXISTS vfs.sustained (
    session_id   TEXT NOT NULL REFERENCES vfs.sessions(id) ON DELETE CASCADE,
    workspace_id TEXT NOT NULL,
    ino          BIGINT NOT NULL,
    PRIMARY KEY (session_id, ino)
);

CREATE TABLE IF NOT EXISTS vfs.object_refs (
    object_key TEXT PRIMARY KEY,
    ref_count  BIGINT NOT NULL CHECK (ref_count > 0)
);

CREATE TABLE IF NOT EXISTS vfs.deleted_objects (
    object_key      TEXT PRIMARY KEY,
    delete_after_ns BIGINT NOT NULL
);

CREATE INDEX IF NOT EXISTS vfs_deleted_objects_due_idx ON vfs.deleted_objects(delete_after_ns);
