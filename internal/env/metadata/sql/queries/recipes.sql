-- name: InsertRecipe :one
INSERT INTO env.recipes (
    id,
    name,
    description,
    latest_version,
    active_version,
    created_at_ns,
    updated_at_ns
) VALUES (
    sqlc.arg(id),
    sqlc.arg(name),
    sqlc.arg(description),
    0,
    0,
    sqlc.arg(created_at_ns),
    sqlc.arg(updated_at_ns)
)
RETURNING
    id,
    name,
    description,
    latest_version,
    active_version,
    created_at_ns,
    updated_at_ns;

-- name: GetRecipeByIDOrName :one
SELECT
    id,
    name,
    description,
    latest_version,
    active_version,
    created_at_ns,
    updated_at_ns
FROM env.recipes
WHERE id = $1 OR name = $1
LIMIT 1;

-- name: GetRecipeByIDOrNameForUpdate :one
SELECT
    id,
    name,
    description,
    latest_version,
    active_version,
    created_at_ns,
    updated_at_ns
FROM env.recipes
WHERE id = $1 OR name = $1
LIMIT 1
FOR UPDATE;

-- name: ListRecipes :many
SELECT
    id,
    name,
    description,
    latest_version,
    active_version,
    created_at_ns,
    updated_at_ns
FROM env.recipes
ORDER BY created_at_ns ASC, id ASC;

-- name: UpdateRecipeVersions :one
UPDATE env.recipes
SET latest_version = sqlc.arg(latest_version),
    active_version = sqlc.arg(active_version),
    updated_at_ns = sqlc.arg(updated_at_ns)
WHERE id = sqlc.arg(id)
RETURNING
    id,
    name,
    description,
    latest_version,
    active_version,
    created_at_ns,
    updated_at_ns;

-- name: UpdateRecipeActiveVersion :one
UPDATE env.recipes
SET active_version = sqlc.arg(active_version),
    updated_at_ns = sqlc.arg(updated_at_ns)
WHERE id = sqlc.arg(id)
RETURNING
    id,
    name,
    description,
    latest_version,
    active_version,
    created_at_ns,
    updated_at_ns;

-- name: DeleteRecipe :execrows
DELETE FROM env.recipes
WHERE id = $1;

-- name: InsertRecipeVersion :one
INSERT INTO env.recipe_versions (
    recipe_id,
    version,
    spec_json,
    artifact_digests,
    stack_digest,
    runtime_json,
    detected_abi,
    message,
    author,
    created_at_ns
) VALUES (
    sqlc.arg(recipe_id),
    sqlc.arg(version),
    sqlc.arg(spec_json),
    sqlc.arg(artifact_digests),
    sqlc.arg(stack_digest),
    sqlc.arg(runtime_json),
    sqlc.arg(detected_abi),
    sqlc.arg(message),
    sqlc.arg(author),
    sqlc.arg(created_at_ns)
)
RETURNING
    recipe_id,
    version,
    spec_json,
    artifact_digests,
    stack_digest,
    runtime_json,
    detected_abi,
    message,
    author,
    created_at_ns;

-- name: GetRecipeVersion :one
SELECT
    recipe_id,
    version,
    spec_json,
    artifact_digests,
    stack_digest,
    runtime_json,
    detected_abi,
    message,
    author,
    created_at_ns
FROM env.recipe_versions
WHERE recipe_id = sqlc.arg(recipe_id) AND version = sqlc.arg(version);

-- name: ListRecipeVersions :many
SELECT
    recipe_id,
    version,
    spec_json,
    artifact_digests,
    stack_digest,
    runtime_json,
    detected_abi,
    message,
    author,
    created_at_ns
FROM env.recipe_versions
WHERE recipe_id = $1
ORDER BY version ASC;

-- name: UpdateRecipeVersionDetectedABI :exec
UPDATE env.recipe_versions
SET detected_abi = sqlc.arg(detected_abi)
WHERE recipe_id = sqlc.arg(recipe_id)
  AND version = sqlc.arg(version)
  AND detected_abi = '';

-- name: ListReferencedStackDigests :many
SELECT DISTINCT stack_digest
FROM env.recipe_versions;
