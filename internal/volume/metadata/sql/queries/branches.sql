-- name: InsertBranch :one
INSERT INTO volume.branches (
    volume_id, name, commit_id, created_at_ns, updated_at_ns
) VALUES (
    $1, $2, $3, $4, $5
)
RETURNING volume_id, name, commit_id, created_at_ns, updated_at_ns;

-- name: GetBranch :one
SELECT volume_id, name, commit_id, created_at_ns, updated_at_ns
FROM volume.branches
WHERE volume_id = $1 AND name = $2;

-- GetBranchForUpdate acquires a row lock on a branch. Callers must hold
-- GetVolumeForUpdate first when taking both volume and branch locks.
-- name: GetBranchForUpdate :one
SELECT volume_id, name, commit_id, created_at_ns, updated_at_ns
FROM volume.branches
WHERE volume_id = $1 AND name = $2
FOR UPDATE;

-- name: ListBranches :many
SELECT volume_id, name, commit_id, created_at_ns, updated_at_ns
FROM volume.branches
WHERE volume_id = $1
ORDER BY name ASC;

-- UpdateBranchHead unconditionally advances a branch head (non-CAS). Callers
-- must lock the branch with GetBranchForUpdate and verify the expected parent
-- commit inside the same transaction before calling this query.
-- name: UpdateBranchHead :one
UPDATE volume.branches
SET commit_id = $3,
    updated_at_ns = $4
WHERE volume_id = $1 AND name = $2
RETURNING volume_id, name, commit_id, created_at_ns, updated_at_ns;

-- name: DeleteBranch :execrows
DELETE FROM volume.branches
WHERE volume_id = $1 AND name = $2;
