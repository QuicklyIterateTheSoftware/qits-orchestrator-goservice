-- Backup orchestration state: resolved backup plans, per-item sizes/status,
-- immutable creation-time snapshot retention floors, repo-wide shared-once stats,
-- and weekly restore-test outcomes (qits-6000).

CREATE TABLE backup_component (
    project_slug varchar(128) NOT NULL,
    component varchar(128) NOT NULL,
    repository_name varchar(255) NOT NULL,
    application_name varchar(255) NOT NULL,
    environment_name varchar(128) NOT NULL,
    version varchar(128) NOT NULL,
    commit_sha varchar(128) NOT NULL,
    variant varchar(128),
    node varchar(128) NOT NULL DEFAULT '',
    backed_up boolean NOT NULL,
    source varchar(32) NOT NULL,
    reason text,
    nothing_to_back_up boolean NOT NULL,
    latest_release_differs boolean NOT NULL,
    latest_version varchar(128),
    declaration_error text,
    data_bytes bigint NOT NULL DEFAULT 0,
    backup_bytes bigint NOT NULL DEFAULT 0,
    last_succeeded_at timestamptz,
    last_failed_at timestamptz,
    last_error text,
    plan_updated_at timestamptz NOT NULL,
    PRIMARY KEY (project_slug, component)
);

CREATE TABLE backup_item (
    project_slug varchar(128) NOT NULL,
    component varchar(128) NOT NULL,
    kind varchar(16) NOT NULL,
    name varchar(255) NOT NULL,
    resource_name varchar(255),
    container_path text,
    host_path text,
    node varchar(128) NOT NULL DEFAULT '',
    backed_up boolean NOT NULL,
    source varchar(32) NOT NULL,
    reason text,
    copies_daily integer,
    copies_weekly integer,
    copies_monthly integer,
    copies_yearly integer,
    data_bytes bigint NOT NULL DEFAULT 0,
    backup_bytes bigint NOT NULL DEFAULT 0,
    snapshot_count integer NOT NULL DEFAULT 0,
    last_succeeded_at timestamptz,
    last_failed_at timestamptz,
    last_error text,
    excluded_tables jsonb NOT NULL DEFAULT '[]'::jsonb,
    PRIMARY KEY (project_slug, component, kind, name),
    FOREIGN KEY (project_slug, component)
        REFERENCES backup_component (project_slug, component)
        ON DELETE CASCADE
);

CREATE TABLE backup_snapshot (
    snapshot_id varchar(128) NOT NULL,
    run_id uuid NOT NULL,
    project_slug varchar(128) NOT NULL,
    component varchar(128) NOT NULL,
    kind varchar(16) NOT NULL,
    item_name varchar(255) NOT NULL,
    created_at timestamptz NOT NULL,
    copies_daily integer,
    copies_weekly integer,
    copies_monthly integer,
    copies_yearly integer,
    retain_until timestamptz NOT NULL,
    size_bytes bigint NOT NULL DEFAULT 0,
    exclusive_bytes bigint NOT NULL DEFAULT 0,
    deleted_at timestamptz,
    PRIMARY KEY (snapshot_id)
);

CREATE INDEX idx_backup_snapshot_item_active
    ON backup_snapshot (project_slug, component, kind, item_name, created_at DESC)
    WHERE deleted_at IS NULL;

CREATE TABLE backup_repo_stats (
    id smallint NOT NULL DEFAULT 1 CHECK (id = 1),
    repository text NOT NULL,
    total_bytes bigint NOT NULL DEFAULT 0,
    snapshot_count integer NOT NULL DEFAULT 0,
    measured_at timestamptz NOT NULL,
    PRIMARY KEY (id)
);

CREATE TABLE backup_restore_test (
    id uuid NOT NULL,
    run_id uuid NOT NULL,
    project_slug varchar(128) NOT NULL,
    component varchar(128) NOT NULL,
    item_kind varchar(16) NOT NULL,
    item_name varchar(255) NOT NULL,
    snapshot_id varchar(128) NOT NULL,
    status varchar(32) NOT NULL,
    verified_tables integer NOT NULL DEFAULT 0,
    excluded_tables_empty boolean NOT NULL DEFAULT true,
    detail text,
    tested_at timestamptz NOT NULL,
    PRIMARY KEY (id)
);

CREATE INDEX idx_backup_restore_test_component_tested_at
    ON backup_restore_test (project_slug, component, tested_at DESC);
