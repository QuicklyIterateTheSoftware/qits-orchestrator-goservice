package migrations

import (
	"context"
	"embed"
	"fmt"
	"io/fs"

	"qits.wohlben.eu/qits-integrations-golib/db"
)

//go:embed *.sql
var FS embed.FS

// Apply adopts an existing Flyway-created qits_orchestrator schema (if present)
// and runs all pending embedded SQL migrations against pool.
func Apply(ctx context.Context, pool *db.Pool) (int, error) {
	if err := AdoptV1(ctx, pool, FS, "public.op_run"); err != nil {
		return 0, err
	}
	return db.Migrate(ctx, pool, FS, db.MigrateOptions{})
}

// AdoptV1 seeds schema_migrations with version 1 from fsys when probeTable
// already exists (e.g., an existing Java Flyway database transferred via
// renamed_from) so db.Migrate skips V0001 cleanly and applies V0002+.
func AdoptV1(ctx context.Context, pool *db.Pool, fsys fs.FS, probeTable string) error {
	var exists bool
	if err := pool.QueryRow(ctx, "SELECT to_regclass($1) IS NOT NULL", probeTable).Scan(&exists); err != nil {
		return fmt.Errorf("probe %s: %w", probeTable, err)
	}
	if !exists {
		return nil
	}
	migs, err := db.Load(fsys)
	if err != nil {
		return fmt.Errorf("load migrations for adoption: %w", err)
	}
	var v1 *db.Migration
	for i := range migs {
		if migs[i].Version == 1 {
			v1 = &migs[i]
			break
		}
	}
	if v1 == nil {
		return nil
	}
	if _, err := pool.Exec(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (
		version BIGINT PRIMARY KEY,
		name TEXT NOT NULL,
		sha256 TEXT NOT NULL,
		applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
	)`); err != nil {
		return fmt.Errorf("ensure schema_migrations for adoption: %w", err)
	}
	if _, err := pool.Exec(ctx,
		`INSERT INTO schema_migrations (version, name, sha256) VALUES ($1, $2, $3) ON CONFLICT (version) DO NOTHING`,
		v1.Version, v1.Name, v1.SHA256,
	); err != nil {
		return fmt.Errorf("seed V0001 in schema_migrations: %w", err)
	}
	return nil
}
