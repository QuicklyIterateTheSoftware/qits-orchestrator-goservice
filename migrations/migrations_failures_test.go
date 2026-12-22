package migrations_test

import (
	"context"
	"io/fs"
	"strings"
	"testing"
	"testing/fstest"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/testkit"
	"qits.wohlben.eu/qits-orchestrator-goservice/migrations"
)

// TestAdoptV1 covers every path of the Flyway adoption: nothing to adopt, a
// probe or a load that fails, a script set with no V0001, and the writes to
// schema_migrations refused.
func TestAdoptV1(t *testing.T) {
	v2Only := fstest.MapFS{"V0002__later.sql": {Data: []byte("SELECT 1;")}}
	badName := fstest.MapFS{"V1__init.sql": {Data: []byte("SELECT 1;")}}
	cases := []struct {
		name      string
		setup     []string
		ctx       func() context.Context
		fsys      fstest.MapFS
		probe     string
		wantErr   string
		wantSeeds int
		readOnly  bool // reconnect read-only once set up
	}{
		{name: "probe table absent: nothing seeded", probe: "public.op_run", wantSeeds: -1},
		{name: "probe fails", probe: "public.op_run", ctx: cancelled, wantErr: "probe public.op_run"},
		{name: "scripts unreadable", probe: "public.op_run", fsys: badName,
			setup: []string{`CREATE TABLE op_run (id uuid)`}, wantErr: "load migrations for adoption"},
		{name: "no V0001 among the scripts", probe: "public.op_run", fsys: v2Only,
			setup: []string{`CREATE TABLE op_run (id uuid)`}, wantSeeds: -1},
		{name: "schema_migrations cannot be created", probe: "public.op_run",
			setup: []string{`CREATE TABLE op_run (id uuid)`}, readOnly: true,
			wantErr: "ensure schema_migrations for adoption"},
		{name: "V0001 cannot be seeded", probe: "public.op_run",
			setup:   []string{`CREATE TABLE op_run (id uuid)`, `CREATE TABLE schema_migrations (version BIGINT PRIMARY KEY)`},
			wantErr: "seed V0001 in schema_migrations"},
		{name: "seeded once, idempotent", probe: "public.op_run",
			setup:     []string{`CREATE TABLE op_run (id uuid)`},
			wantSeeds: 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pool := testkit.OpenEmptyDB(t)
			for _, stmt := range tc.setup {
				if _, err := pool.Exec(context.Background(), stmt); err != nil {
					t.Fatalf("%s: %v", stmt, err)
				}
			}
			if tc.readOnly {
				if _, err := pool.Exec(context.Background(), "DO $$ BEGIN EXECUTE format('ALTER DATABASE %I SET default_transaction_read_only = on', current_database()); END $$"); err != nil {
					t.Fatal(err)
				}
				pool.Reset()
			}
			ctx := context.Background()
			if tc.ctx != nil {
				ctx = tc.ctx()
			}
			var fsys fs.FS = migrations.FS
			if tc.fsys != nil {
				fsys = tc.fsys
			}
			err := migrations.AdoptV1(ctx, pool, fsys, tc.probe)
			if err == nil && tc.wantSeeds > 0 {
				// A second adoption is a no-op: ON CONFLICT keeps the one row.
				err = migrations.AdoptV1(ctx, pool, fsys, tc.probe)
			}
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("err = %v, want one containing %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			var exists bool
			_ = pool.QueryRow(context.Background(), "SELECT to_regclass('schema_migrations') IS NOT NULL").Scan(&exists)
			if tc.wantSeeds < 0 {
				if exists {
					t.Fatal("schema_migrations was created with nothing to adopt")
				}
				return
			}
			var n int
			var name string
			if err := pool.QueryRow(context.Background(), "SELECT count(*), max(name) FROM schema_migrations WHERE version = 1").Scan(&n, &name); err != nil {
				t.Fatal(err)
			}
			if n != tc.wantSeeds || name != "init" {
				t.Fatalf("schema_migrations holds %d V1 rows named %q, want %d named init", n, name, tc.wantSeeds)
			}
		})
	}
}

func TestApplyFailsWhenAdoptionFails(t *testing.T) {
	pool := testkit.OpenEmptyDB(t)
	if _, err := migrations.Apply(cancelled(), pool); err == nil || !strings.Contains(err.Error(), "probe public.op_run") {
		t.Fatalf("Apply with a dead context = %v, want the probe error", err)
	}
}

func cancelled() context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return ctx
}
