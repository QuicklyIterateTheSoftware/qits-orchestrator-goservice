package restoretest_test

import (
	"context"
	"testing"
	"time"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/backup"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/restoretest"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/store"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/testkit"
)

func TestMain(m *testing.M) { testkit.Main(m) }

func TestRestoreTestProcess_RecordsVerifiedOutcome(t *testing.T) {
	pool := testkit.OpenDB(t)
	bs := store.NewBackupStore(pool)
	ctx := context.Background()
	now := time.Date(2026, 12, 30, 4, 0, 0, 0, time.UTC)

	if err := bs.RecordSnapshot(ctx, store.InsertBackupSnapshotParams{
		SnapshotID:     "snap-db-1",
		RunID:          "00000000-0000-4000-8000-000000000001",
		ProjectSlug:    "qits",
		Component:      "qits-release",
		Kind:           backup.ItemKindDatabase,
		ItemName:       "qits_release",
		CreatedAt:      now.Add(-2 * time.Hour),
		RetainUntil:    now.Add(7 * 24 * time.Hour),
		SizeBytes:      4096,
		ExclusiveBytes: 4096,
	}); err != nil {
		t.Fatalf("seed snapshot: %v", err)
	}

	proc := restoretest.New(config.ShippedDefaults("").RestoreTest, bs, &testkit.FakeBackupRunner{})
	proc.Now = func() time.Time { return now }
	rc := process.NewRunContext("00000000-0000-4000-8000-000000000002", false, testkit.NewFakePeers())

	for _, s := range proc.Steps() {
		res := s.Body(ctx, rc)
		if res.Status != process.StatusSucceeded {
			t.Fatalf("step %s = %s (err=%v)", s.ID, res.Status, res.Error)
		}
	}

	got, err := bs.LatestRestoreTestByComponent(ctx, "qits", "qits-release")
	if err != nil {
		t.Fatalf("read restore test: %v", err)
	}
	if got == nil || got.Status != string(process.StatusSucceeded) || got.SnapshotID != "snap-db-1" || got.VerifiedTables != 3 || !got.ExcludedTablesEmpty {
		t.Fatalf("unexpected restore test row: %+v", got)
	}
}
