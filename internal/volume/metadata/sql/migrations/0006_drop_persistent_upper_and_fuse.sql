DELETE FROM volume.mounts WHERE holder_kind = 'fuse';

ALTER TABLE volume.mounts
    DROP CONSTRAINT IF EXISTS mounts_holder_kind_check,
    ADD CONSTRAINT mounts_holder_kind_check CHECK (holder_kind IN ('sandbox')),
    DROP COLUMN IF EXISTS subpath;

DROP INDEX IF EXISTS volume.idx_branches_upper_layer_id;

ALTER TABLE volume.branches
    DROP COLUMN IF EXISTS upper_layer_id,
    DROP COLUMN IF EXISTS upper_bytes,
    DROP COLUMN IF EXISTS upper_files,
    DROP COLUMN IF EXISTS upper_dirty;
