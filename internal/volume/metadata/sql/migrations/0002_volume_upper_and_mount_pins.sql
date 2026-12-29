ALTER TABLE volume.branches
    ADD COLUMN upper_tree_id  TEXT NOT NULL DEFAULT '',
    ADD COLUMN upper_bytes    BIGINT NOT NULL DEFAULT 0 CHECK (upper_bytes >= 0),
    ADD COLUMN upper_files    BIGINT NOT NULL DEFAULT 0 CHECK (upper_files >= 0);

CREATE UNIQUE INDEX IF NOT EXISTS idx_branches_upper_tree_id
    ON volume.branches (upper_tree_id)
    WHERE upper_tree_id <> '';

ALTER TABLE volume.mounts
    ALTER COLUMN branch DROP NOT NULL,
    ADD COLUMN commit_id        TEXT REFERENCES volume.commits(id) ON DELETE RESTRICT,
    ADD COLUMN pinned_tree_id   TEXT NOT NULL DEFAULT '',
    ADD COLUMN staging_tree_id  TEXT NOT NULL DEFAULT '';

CREATE INDEX IF NOT EXISTS idx_mounts_pinned_tree_id
    ON volume.mounts (pinned_tree_id)
    WHERE pinned_tree_id <> '';
