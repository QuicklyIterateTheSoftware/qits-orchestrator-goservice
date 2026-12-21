package migrations_test

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/pgtest"
	"qits.wohlben.eu/qits-orchestrator-goservice/migrations"
)

var migSeq atomic.Int64

func TestMain(m *testing.M) {
	os.Exit(pgtest.Run(m))
}

func openEmptyDB(t *testing.T) *db.Pool {
	t.Helper()
	ctx := context.Background()
	adminDSN := pgtest.DSN(t)
	dbName := fmt.Sprintf("orch_mig_%d_%d", os.Getpid(), migSeq.Add(1))
	conn, err := pgx.Connect(ctx, adminDSN)
	if err != nil {
		t.Fatalf("connect admin postgres: %v", err)
	}
	if _, err := conn.Exec(ctx, "CREATE DATABASE "+dbName); err != nil {
		_ = conn.Close(ctx)
		t.Fatalf("create db %s: %v", dbName, err)
	}
	_ = conn.Close(ctx)

	u, err := url.Parse(adminDSN)
	if err != nil {
		t.Fatalf("parse admin dsn: %v", err)
	}
	u.Path = "/" + dbName
	poolCfg, err := pgxpool.ParseConfig(u.String())
	if err != nil {
		t.Fatalf("parse pool config: %v", err)
	}
	pool, err := db.Open(ctx, poolCfg)
	if err != nil {
		t.Fatalf("open pool: %v", err)
	}
	t.Cleanup(func() {
		pool.Close()
		// Drop it, so the package's databases do not hold /dev/shm until the server stops.
		if c, err := pgx.Connect(ctx, adminDSN); err == nil {
			_, _ = c.Exec(ctx, "DROP DATABASE IF EXISTS "+dbName+" WITH (FORCE)")
			_ = c.Close(ctx)
		}
	})
	return pool
}

func TestApplyFreshAndAdoptV1LegacyFlywaySchema(t *testing.T) {
	ctx := context.Background()

	// Fresh DB: Apply creates schema_migrations and op_run / op_step.
	poolFresh := openEmptyDB(t)
	n, err := migrations.Apply(ctx, poolFresh)
	if err != nil || n != 1 {
		t.Fatalf("Apply fresh = (%d, %v), want (1, nil)", n, err)
	}
	// Re-applying is a clean no-op.
	n2, err := migrations.Apply(ctx, poolFresh)
	if err != nil || n2 != 0 {
		t.Fatalf("Apply repeat = (%d, %v), want (0, nil)", n2, err)
	}

	// Legacy Flyway DB: op_run already exists without schema_migrations -> AdoptV1 seeds V1 so Apply skips V0001.
	poolLegacy := openEmptyDB(t)
	if _, err := poolLegacy.Exec(ctx, `CREATE TABLE public.op_run (id uuid PRIMARY KEY)`); err != nil {
		t.Fatalf("seed legacy op_run: %v", err)
	}
	applied, err := migrations.Apply(ctx, poolLegacy)
	if err != nil {
		t.Fatalf("Apply on legacy Flyway schema failed: %v", err)
	}
	if applied != 0 {
		t.Fatalf("expected 0 migrations applied after V1 adoption, got %d", applied)
	}
}
