package migrations_test

import (
	"context"
	"testing"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/testkit"
	"qits.wohlben.eu/qits-orchestrator-goservice/migrations"
)

func TestMain(m *testing.M) { testkit.Main(m) }

func TestApplyFreshAndAdoptV1LegacyFlywaySchema(t *testing.T) {
	ctx := context.Background()

	// Fresh DB: Apply creates schema_migrations and op_run / op_step.
	poolFresh := testkit.OpenEmptyDB(t)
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
	poolLegacy := testkit.OpenEmptyDB(t)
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
