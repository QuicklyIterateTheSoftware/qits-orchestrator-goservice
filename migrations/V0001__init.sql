-- The whole schema of qits-orchestrator: the audit log of technical process runs.
-- Preserves 100% compatibility with the Flyway V1__init.sql schema in qits_orchestrator.

CREATE TABLE op_run (
    id uuid NOT NULL,
    kind varchar(64) NOT NULL,
    trigger varchar(32) NOT NULL,
    dry_run boolean NOT NULL,
    status varchar(32) NOT NULL,
    started_at timestamptz NOT NULL,
    finished_at timestamptz,
    summary text,
    PRIMARY KEY (id)
);

CREATE INDEX idx_op_run_kind_started_at ON op_run (kind, started_at DESC);

CREATE TABLE op_step (
    id uuid NOT NULL,
    run_id uuid NOT NULL,
    seq integer NOT NULL,
    step_id varchar(128) NOT NULL,
    name varchar(255) NOT NULL,
    target varchar(64) NOT NULL,
    depends_on text,
    status varchar(32) NOT NULL,
    started_at timestamptz,
    finished_at timestamptz,
    http_status integer,
    request_method varchar(16),
    request_url text,
    request_body text,
    response_body text,
    error text,
    summary text,
    PRIMARY KEY (id)
);

CREATE INDEX idx_op_step_run_seq ON op_step (run_id, seq);
