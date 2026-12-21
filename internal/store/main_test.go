package store_test

import (
	"context"
	"testing"

	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/testkit"
)

// The tests live in store_test because testkit imports store; they still
// credit this package, being in its directory.
func TestMain(m *testing.M) { testkit.Main(m) }

// execAll runs each statement on pool, failing the test on the first error.
// It shapes a test database (drops a constraint, adds a trigger) so a query
// fails the way the case needs.
func execAll(t *testing.T, pool *db.Pool, stmts ...string) {
	t.Helper()
	for _, stmt := range stmts {
		if _, err := pool.Exec(context.Background(), stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
}

// cancelled is a context that is already done, so the pool refuses at once.
func cancelled() context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return ctx
}

func ptr[T any](v T) *T { return &v }
