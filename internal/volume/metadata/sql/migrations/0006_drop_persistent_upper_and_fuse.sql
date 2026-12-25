ALTER TABLE volume.mounts
    DROP COLUMN IF EXISTS subpath;

DROP INDEX IF EXISTS volume.idx_branches_upper_layer_id;

ALTER TABLE volume.branches
    DROP COLUMN IF EXISTS upper_layer_id,
    DROP COLUMN IF EXISTS upper_bytes,
    DROP COLUMN IF EXISTS upper_files,
    DROP COLUMN IF EXISTS upper_dirty;
