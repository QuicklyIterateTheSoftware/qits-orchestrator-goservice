-- qits-5386: every step kept its request and response body for ever, and op_step grew to 1.3 GB.
-- internal/store/purge.go deletes what is old from now on, but that leaves the table's file as
-- large as it is. So this builds the table anew, without what that purge would delete by its
-- default settings (3 days of bodies, 30 days of runs, the newest 20 runs of each kind). The
-- table, its columns, constraints and indexes are the same, by name too: the version before
-- works on it.

-- A start that cannot have a lock fails, and nothing has changed; the platform starts it again.
SET LOCAL lock_timeout = '10s';

-- Another instance may still run: it reads on, and what it writes waits and then goes into the new
-- table.
LOCK TABLE op_step IN SHARE ROW EXCLUSIVE MODE;

DELETE FROM op_run r
USING (
    SELECT id, row_number() OVER (PARTITION BY kind ORDER BY started_at DESC, id DESC) AS place
    FROM op_run
) newest
WHERE newest.id = r.id
  AND newest.place > 20
  AND r.status <> 'RUNNING'
  AND r.started_at < now() - interval '30 days'
  -- An interrupted run that no later one made up for is still to be run again.
  AND NOT (r.status = 'INTERRUPTED' AND NOT EXISTS (
    SELECT 1 FROM op_run later
    WHERE later.kind = r.kind AND later.dry_run = r.dry_run AND later.started_at > r.started_at
  ));

CREATE TABLE op_step_new (LIKE op_step INCLUDING ALL EXCLUDING INDEXES);

-- CASE reads only the bodies it keeps; the others stay unread in the old table's TOAST.
INSERT INTO op_step_new (
    id, run_id, seq, step_id, name, target, depends_on, status,
    started_at, finished_at, http_status, request_method, request_url,
    request_body, response_body, error, summary
)
SELECT s.id, s.run_id, s.seq, s.step_id, s.name, s.target, s.depends_on, s.status,
       s.started_at, s.finished_at, s.http_status, s.request_method, s.request_url,
       CASE WHEN r.status = 'RUNNING' OR r.started_at >= now() - interval '3 days' THEN s.request_body END,
       CASE WHEN r.status = 'RUNNING' OR r.started_at >= now() - interval '3 days' THEN s.response_body END,
       s.error, s.summary
FROM op_step s
JOIN op_run r ON r.id = s.run_id;

DROP TABLE op_step;
ALTER TABLE op_step_new RENAME TO op_step;
ALTER TABLE op_step ADD PRIMARY KEY (id);
CREATE INDEX idx_op_step_run_seq ON op_step (run_id, seq);
