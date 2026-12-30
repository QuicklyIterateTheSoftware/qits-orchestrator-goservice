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
	if err != nil || n != 3 {
		t.Fatalf("Apply fresh = (%d, %v), want (3, nil)", n, err)
	}
	// Re-applying is a clean no-op.
	n2, err := migrations.Apply(ctx, poolFresh)
	if err != nil || n2 != 0 {
		t.Fatalf("Apply repeat = (%d, %v), want (0, nil)", n2, err)
	}

	// Legacy Flyway DB: op_run already exists without schema_migrations -> AdoptV1 seeds V1 so Apply skips V0001.
	poolLegacy := testkit.OpenEmptyDB(t)
	v1, err := migrations.FS.ReadFile("V0001__init.sql") // what Flyway's V1 made
	if err != nil {
		t.Fatal(err)
	}
	if _, err := poolLegacy.Exec(ctx, string(v1)); err != nil {
		t.Fatalf("seed legacy schema: %v", err)
	}
	applied, err := migrations.Apply(ctx, poolLegacy)
	if err != nil {
		t.Fatalf("Apply on legacy Flyway schema failed: %v", err)
	}
	if applied != 2 {
		t.Fatalf("expected V0002 and V0003 to be applied after V1 adoption, got %d", applied)
	}
}
