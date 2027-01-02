ALTER TABLE volume.branches
    ADD COLUMN IF NOT EXISTS workspace_id TEXT REFERENCES vfs.workspaces(id);

ALTER TABLE volume.mounts
    ADD COLUMN IF NOT EXISTS workspace_id TEXT REFERENCES vfs.workspaces(id);

INSERT INTO vfs.object_refs (object_key, ref_count)
SELECT object_key, ref_count
FROM volume.object_refs
ON CONFLICT (object_key) DO UPDATE
SET ref_count = vfs.object_refs.ref_count + EXCLUDED.ref_count;

DROP TABLE IF EXISTS volume.object_refs;
