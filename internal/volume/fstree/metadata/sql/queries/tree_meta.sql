-- name: InsertTree :exec
INSERT INTO fstree.trees (
    id, state, inode_tree_root, next_ino, created_at_ns, sealed_at_ns
) VALUES (
    $1, $2, $3, $4, $5, $6
);

-- name: GetTree :one
SELECT id, state, inode_tree_root, next_ino, created_at_ns, sealed_at_ns
FROM fstree.trees
WHERE id = $1;

-- name: GetTreeForUpdate :one
SELECT id, state, inode_tree_root, next_ino, created_at_ns, sealed_at_ns
FROM fstree.trees
WHERE id = $1
FOR UPDATE;

-- name: GetTreeForShare :one
SELECT id, state, inode_tree_root, next_ino, created_at_ns, sealed_at_ns
FROM fstree.trees
WHERE id = $1
FOR SHARE;

-- name: UpdateTreeRoot :exec
UPDATE fstree.trees
SET inode_tree_root = $2, next_ino = $3
WHERE id = $1;

-- name: SealTree :one
UPDATE fstree.trees
SET state = 'sealed', sealed_at_ns = sqlc.arg(sealed_at_ns)::BIGINT
WHERE id = sqlc.arg(id)
RETURNING id, state, inode_tree_root, next_ino, created_at_ns, sealed_at_ns;

-- name: DeleteTree :exec
DELETE FROM fstree.trees
WHERE id = $1;
