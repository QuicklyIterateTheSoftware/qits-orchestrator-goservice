-- name: FindActiveRunByKind :one
SELECT id, kind, trigger, dry_run, status, started_at, finished_at, summary
FROM op_run
WHERE kind = $1 AND status = 'RUNNING'
ORDER BY started_at DESC
LIMIT 1;

-- name: FindInterruptedRunByKind :one
SELECT r.id, r.kind, r.trigger, r.dry_run, r.status, r.started_at, r.finished_at, r.summary
FROM op_run r
WHERE r.kind = $1 AND r.status = 'INTERRUPTED'
  AND NOT EXISTS (
    SELECT 1 FROM op_run later
    WHERE later.kind = r.kind AND later.dry_run = r.dry_run AND later.started_at > r.started_at
  )
ORDER BY r.started_at DESC
LIMIT 1;

-- name: InsertRun :exec
INSERT INTO op_run (id, kind, trigger, dry_run, status, started_at, finished_at, summary)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8);

-- name: InsertStep :exec
INSERT INTO op_step (
    id, run_id, seq, step_id, name, target, depends_on, status,
    started_at, finished_at, http_status, request_method, request_url,
    request_body, response_body, error, summary
)
VALUES (
    $1, $2, $3, $4, $5, $6, $7, $8,
    $9, $10, $11, $12, $13,
    $14, $15, $16, $17
);

-- name: AbandonRun :exec
UPDATE op_run
SET status = 'FAILED', summary = $2
WHERE id = $1;

-- name: AbandonRunningSteps :exec
UPDATE op_step
SET status = 'FAILED', error = $2
WHERE run_id = $1 AND status = 'RUNNING';

-- name: AbandonPendingSteps :exec
UPDATE op_step
SET status = 'SKIPPED', error = $2
WHERE run_id = $1 AND status = 'PENDING';

-- name: MarkStepRunning :execrows
UPDATE op_step
SET status = 'RUNNING', started_at = $3
WHERE run_id = $1 AND step_id = $2;

-- name: MarkStepFinished :execrows
UPDATE op_step
SET status = $3,
    finished_at = $4,
    summary = $5,
    error = $6,
    request_method = $7,
    request_url = $8,
    request_body = $9,
    http_status = $10,
    response_body = $11
WHERE run_id = $1 AND step_id = $2;

-- name: CloseRun :exec
UPDATE op_run
SET status = $2, summary = $3, finished_at = $4
WHERE id = $1;

-- name: GetRun :one
SELECT id, kind, trigger, dry_run, status, started_at, finished_at, summary
FROM op_run
WHERE id = $1;

-- name: ListRunsByKind :many
SELECT id, kind, trigger, dry_run, status, started_at, finished_at, summary
FROM op_run
WHERE kind = $1
ORDER BY started_at DESC
LIMIT $2;

-- name: ListStepsByRun :many
SELECT id, run_id, seq, step_id, name, target, depends_on, status,
       started_at, finished_at, http_status, request_method, request_url,
       request_body, response_body, error, summary
FROM op_step
WHERE run_id = $1
ORDER BY seq ASC;

-- name: GetStepByRunAndStepID :one
SELECT id, run_id, seq, step_id, name, target, depends_on, status,
       started_at, finished_at, http_status, request_method, request_url,
       request_body, response_body, error, summary
FROM op_step
WHERE run_id = $1 AND step_id = $2;

-- name: DeleteStepsByRunKind :exec
DELETE FROM op_step
WHERE run_id IN (SELECT id FROM op_run WHERE kind = $1);

-- name: DeleteRunsByKind :exec
DELETE FROM op_run
WHERE kind = $1;
