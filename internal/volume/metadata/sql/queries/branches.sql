-- name: InsertBranch :one
INSERT INTO volume.branches (
    volume_id, name, commit_id, created_at_ns, updated_at_ns
) VALUES (
    $1, $2, $3, $4, $5
)
RETURNING volume_id, name, commit_id, created_at_ns, updated_at_ns, upper_layer_id, upper_bytes, upper_files;

-- name: GetBranch :one
SELECT volume_id, name, commit_id, created_at_ns, updated_at_ns, upper_layer_id, upper_bytes, upper_files
FROM volume.branches
WHERE volume_id = $1 AND name = $2;

-- GetBranchForUpdate acquires a row lock on a branch. Callers must hold
-- GetVolumeForUpdate first when taking both volume and branch locks.
-- name: GetBranchForUpdate :one
SELECT volume_id, name, commit_id, created_at_ns, updated_at_ns, upper_layer_id, upper_bytes, upper_files
FROM volume.branches
WHERE volume_id = $1 AND name = $2
FOR UPDATE;

-- name: ListBranches :many
SELECT volume_id, name, commit_id, created_at_ns, updated_at_ns, upper_layer_id, upper_bytes, upper_files
FROM volume.branches
WHERE volume_id = $1
ORDER BY name ASC;

-- UpdateBranchHead unconditionally advances a branch head (non-CAS) and clears
-- any uncommitted upper layer. Callers must lock the branch with
-- GetBranchForUpdate and verify the expected parent commit inside the same
-- transaction before calling this query.
-- name: UpdateBranchHead :one
UPDATE volume.branches
SET commit_id = $3,
    upper_layer_id = '',
    upper_bytes = 0,
    upper_files = 0,
    updated_at_ns = $4
WHERE volume_id = $1 AND name = $2
RETURNING volume_id, name, commit_id, created_at_ns, updated_at_ns, upper_layer_id, upper_bytes, upper_files;

-- name: SwapBranchUpper :one
UPDATE volume.branches
SET upper_layer_id = $3,
    upper_bytes = $4,
    upper_files = $5,
    updated_at_ns = $6
WHERE volume_id = $1 AND name = $2
RETURNING volume_id, name, commit_id, created_at_ns, updated_at_ns, upper_layer_id, upper_bytes, upper_files;

-- name: ClearBranchUpper :one
UPDATE volume.branches
SET upper_layer_id = '',
    upper_bytes = 0,
    upper_files = 0,
    updated_at_ns = $3
WHERE volume_id = $1 AND name = $2
RETURNING volume_id, name, commit_id, created_at_ns, updated_at_ns, upper_layer_id, upper_bytes, upper_files;

-- name: DeleteBranch :execrows
DELETE FROM volume.branches
WHERE volume_id = $1 AND name = $2;
