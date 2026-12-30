-- name: UpsertBackupComponent :exec
INSERT INTO backup_component (
    project_slug, component, repository_name, application_name, environment_name,
    version, commit_sha, variant, node, backed_up, source, reason,
    nothing_to_back_up, latest_release_differs, latest_version, declaration_error,
    plan_updated_at
)
VALUES (
    $1, $2, $3, $4, $5,
    $6, $7, $8, $9, $10, $11, $12,
    $13, $14, $15, $16,
    $17
)
ON CONFLICT (project_slug, component) DO UPDATE SET
    repository_name = EXCLUDED.repository_name,
    application_name = EXCLUDED.application_name,
    environment_name = EXCLUDED.environment_name,
    version = EXCLUDED.version,
    commit_sha = EXCLUDED.commit_sha,
    variant = EXCLUDED.variant,
    node = EXCLUDED.node,
    backed_up = EXCLUDED.backed_up,
    source = EXCLUDED.source,
    reason = EXCLUDED.reason,
    nothing_to_back_up = EXCLUDED.nothing_to_back_up,
    latest_release_differs = EXCLUDED.latest_release_differs,
    latest_version = EXCLUDED.latest_version,
    declaration_error = EXCLUDED.declaration_error,
    plan_updated_at = EXCLUDED.plan_updated_at;

-- name: DeleteStaleBackupComponents :exec
DELETE FROM backup_component
WHERE plan_updated_at < $1;

-- name: UpsertBackupItem :exec
INSERT INTO backup_item (
    project_slug, component, kind, name, resource_name, container_path, host_path,
    node, backed_up, source, reason,
    copies_daily, copies_weekly, copies_monthly, copies_yearly,
    excluded_tables
)
VALUES (
    $1, $2, $3, $4, $5, $6, $7,
    $8, $9, $10, $11,
    $12, $13, $14, $15,
    $16
)
ON CONFLICT (project_slug, component, kind, name) DO UPDATE SET
    resource_name = EXCLUDED.resource_name,
    container_path = EXCLUDED.container_path,
    host_path = EXCLUDED.host_path,
    node = EXCLUDED.node,
    backed_up = EXCLUDED.backed_up,
    source = EXCLUDED.source,
    reason = EXCLUDED.reason,
    copies_daily = EXCLUDED.copies_daily,
    copies_weekly = EXCLUDED.copies_weekly,
    copies_monthly = EXCLUDED.copies_monthly,
    copies_yearly = EXCLUDED.copies_yearly,
    excluded_tables = EXCLUDED.excluded_tables;

-- name: DeleteRemovedBackupItems :exec
DELETE FROM backup_item
WHERE project_slug = $1
  AND component = $2
  AND NOT (kind || ':' || name = ANY(sqlc.arg(keep_keys)::text[]));

-- name: UpdateBackupItemDataSize :exec
UPDATE backup_item
SET data_bytes = $5,
    excluded_tables = $6
WHERE project_slug = $1 AND component = $2 AND kind = $3 AND name = $4;

-- name: UpdateBackupItemOutcome :exec
UPDATE backup_item
SET last_succeeded_at = CASE WHEN sqlc.arg(succeeded)::boolean THEN sqlc.arg(at)::timestamptz ELSE last_succeeded_at END,
    last_failed_at = CASE WHEN NOT sqlc.arg(succeeded)::boolean THEN sqlc.arg(at)::timestamptz ELSE last_failed_at END,
    last_error = sqlc.arg(last_error)
WHERE project_slug = $1 AND component = $2 AND kind = $3 AND name = $4;

-- name: UpdateBackupComponentOutcome :exec
UPDATE backup_component
SET last_succeeded_at = CASE WHEN sqlc.arg(succeeded)::boolean THEN sqlc.arg(at)::timestamptz ELSE last_succeeded_at END,
    last_failed_at = CASE WHEN NOT sqlc.arg(succeeded)::boolean THEN sqlc.arg(at)::timestamptz ELSE last_failed_at END,
    last_error = sqlc.arg(last_error)
WHERE project_slug = $1 AND component = $2;

-- name: UpdateBackupItemStats :exec
UPDATE backup_item
SET backup_bytes = $5,
    snapshot_count = $6
WHERE project_slug = $1 AND component = $2 AND kind = $3 AND name = $4;

-- name: RecomputeBackupComponentTotals :exec
UPDATE backup_component c
SET data_bytes = COALESCE((
        SELECT SUM(i.data_bytes)
        FROM backup_item i
        WHERE i.project_slug = c.project_slug AND i.component = c.component AND i.backed_up
    ), 0),
    backup_bytes = COALESCE((
        SELECT SUM(i.backup_bytes)
        FROM backup_item i
        WHERE i.project_slug = c.project_slug AND i.component = c.component
    ), 0);

-- name: InsertBackupSnapshot :exec
INSERT INTO backup_snapshot (
    snapshot_id, run_id, project_slug, component, kind, item_name,
    created_at, copies_daily, copies_weekly, copies_monthly, copies_yearly,
    retain_until, size_bytes, exclusive_bytes
)
VALUES (
    $1, $2, $3, $4, $5, $6,
    $7, $8, $9, $10, $11,
    $12, $13, $14
)
ON CONFLICT (snapshot_id) DO UPDATE SET
    size_bytes = EXCLUDED.size_bytes,
    exclusive_bytes = EXCLUDED.exclusive_bytes;

-- name: ListActiveBackupSnapshots :many
SELECT snapshot_id, run_id, project_slug, component, kind, item_name,
       created_at, copies_daily, copies_weekly, copies_monthly, copies_yearly,
       retain_until, size_bytes, exclusive_bytes, deleted_at
FROM backup_snapshot
WHERE deleted_at IS NULL
ORDER BY created_at DESC;

-- name: ListActiveBackupSnapshotsByComponent :many
SELECT snapshot_id, run_id, project_slug, component, kind, item_name,
       created_at, copies_daily, copies_weekly, copies_monthly, copies_yearly,
       retain_until, size_bytes, exclusive_bytes, deleted_at
FROM backup_snapshot
WHERE deleted_at IS NULL
  AND project_slug = $1
  AND component = $2
ORDER BY created_at DESC
LIMIT $3;

-- name: MarkBackupSnapshotsDeleted :exec
UPDATE backup_snapshot
SET deleted_at = sqlc.arg(deleted_at)::timestamptz
WHERE snapshot_id = ANY(sqlc.arg(snapshot_ids)::text[]);

-- name: UpsertBackupRepoStats :exec
INSERT INTO backup_repo_stats (id, repository, total_bytes, snapshot_count, measured_at)
VALUES (1, $1, $2, $3, $4)
ON CONFLICT (id) DO UPDATE SET
    repository = EXCLUDED.repository,
    total_bytes = EXCLUDED.total_bytes,
    snapshot_count = EXCLUDED.snapshot_count,
    measured_at = EXCLUDED.measured_at;

-- name: GetBackupRepoStats :one
SELECT id, repository, total_bytes, snapshot_count, measured_at
FROM backup_repo_stats
WHERE id = 1;

-- name: InsertBackupRestoreTest :exec
INSERT INTO backup_restore_test (
    id, run_id, project_slug, component, item_kind, item_name,
    snapshot_id, status, verified_tables, excluded_tables_empty, detail, tested_at
)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12);

-- name: GetLatestBackupRestoreTestByComponent :one
SELECT id, run_id, project_slug, component, item_kind, item_name,
       snapshot_id, status, verified_tables, excluded_tables_empty, detail, tested_at
FROM backup_restore_test
WHERE project_slug = $1 AND component = $2
ORDER BY tested_at DESC
LIMIT 1;

-- name: ListBackupComponents :many
SELECT project_slug, component, repository_name, application_name, environment_name,
       version, commit_sha, variant, node, backed_up, source, reason,
       nothing_to_back_up, latest_release_differs, latest_version, declaration_error,
       data_bytes, backup_bytes, last_succeeded_at, last_failed_at, last_error, plan_updated_at
FROM backup_component
ORDER BY backup_bytes DESC, data_bytes DESC, project_slug ASC, component ASC;

-- name: GetBackupComponentByRepoOrName :one
SELECT project_slug, component, repository_name, application_name, environment_name,
       version, commit_sha, variant, node, backed_up, source, reason,
       nothing_to_back_up, latest_release_differs, latest_version, declaration_error,
       data_bytes, backup_bytes, last_succeeded_at, last_failed_at, last_error, plan_updated_at
FROM backup_component
WHERE project_slug = $1 AND (component = $2 OR repository_name = $2)
LIMIT 1;

-- name: ListAllBackupItems :many
SELECT project_slug, component, kind, name, resource_name, container_path, host_path,
       node, backed_up, source, reason,
       copies_daily, copies_weekly, copies_monthly, copies_yearly,
       data_bytes, backup_bytes, snapshot_count,
       last_succeeded_at, last_failed_at, last_error, excluded_tables
FROM backup_item
ORDER BY project_slug ASC, component ASC, kind ASC, name ASC;

-- name: ListBackupItemsByComponent :many
SELECT project_slug, component, kind, name, resource_name, container_path, host_path,
       node, backed_up, source, reason,
       copies_daily, copies_weekly, copies_monthly, copies_yearly,
       data_bytes, backup_bytes, snapshot_count,
       last_succeeded_at, last_failed_at, last_error, excluded_tables
FROM backup_item
WHERE project_slug = $1 AND component = $2
ORDER BY kind ASC, name ASC;
