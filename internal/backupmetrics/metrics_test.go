package backupmetrics

import (
	"context"
	"testing"
	"time"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/backup"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/restoretest"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/store"
)

type fakeRunReader struct {
	finished  map[string]*store.OpRun
	succeeded map[string]*store.OpRun
}

func (f *fakeRunReader) LatestFinishedNonDryRun(_ context.Context, kind string) (*store.OpRun, error) {
	return f.finished[kind], nil
}

func (f *fakeRunReader) LatestSucceededNonDryRun(_ context.Context, kind string) (*store.OpRun, error) {
	return f.succeeded[kind], nil
}

func TestEvaluate_HealthyFailedMissedAndDiskShortfall(t *testing.T) {
	cfg := config.ShippedDefaults("")
	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	startedAt := now.Add(-10 * time.Hour)
	recent := now.Add(-2 * time.Hour)
	staleBackup := now.Add(-48 * time.Hour)
	shortfall := &ShortfallState{}

	// 1. Healthy: both succeeded recently -> all 0.
	r := &fakeRunReader{
		finished: map[string]*store.OpRun{
			backup.Kind:      {Status: string(process.StatusSucceeded), StartedAt: recent, FinishedAt: &recent},
			restoretest.Kind: {Status: string(process.StatusSucceeded), StartedAt: recent, FinishedAt: &recent},
		},
		succeeded: map[string]*store.OpRun{
			backup.Kind:      {Status: string(process.StatusSucceeded), StartedAt: recent, FinishedAt: &recent},
			restoretest.Kind: {Status: string(process.StatusSucceeded), StartedAt: recent, FinishedAt: &recent},
		},
	}
	snap := Evaluate(context.Background(), r, cfg.Backup, cfg.RestoreTest, shortfall, startedAt, now)
	if snap != (Snapshot{}) {
		t.Fatalf("healthy snap = %+v, want all 0", snap)
	}

	// 2. Restore-test at 32 days (< 33d = interval + grace) is NOT missed yet; disk shortfall flips gauge to 1.
	day32 := now.Add(-32 * 24 * time.Hour)
	r.succeeded[restoretest.Kind] = &store.OpRun{Status: string(process.StatusSucceeded), StartedAt: day32, FinishedAt: &day32}
	shortfall.Set(true)
	snap = Evaluate(context.Background(), r, cfg.Backup, cfg.RestoreTest, shortfall, startedAt, now)
	if snap.RestoreTestMissed != 0 || snap.RestoreTestDiskShortfall != 1 {
		t.Fatalf("day 32 + shortfall snap = %+v", snap)
	}

	// 3. Restore-test at 34 days (> 33d) IS missed, and clearing shortfall resets gauge to 0.
	day34 := now.Add(-34 * 24 * time.Hour)
	r.succeeded[restoretest.Kind] = &store.OpRun{Status: string(process.StatusSucceeded), StartedAt: day34, FinishedAt: &day34}
	shortfall.Set(false)
	snap = Evaluate(context.Background(), r, cfg.Backup, cfg.RestoreTest, shortfall, startedAt, now)
	if snap.RestoreTestMissed != 1 || snap.RestoreTestDiskShortfall != 0 {
		t.Fatalf("day 34 snap = %+v", snap)
	}

	// 4. Failed backup and missed backup (last succeeded 48h ago > 36h).
	r.finished[backup.Kind] = &store.OpRun{Status: string(process.StatusFailed), StartedAt: recent, FinishedAt: &recent}
	r.succeeded[backup.Kind] = &store.OpRun{Status: string(process.StatusSucceeded), StartedAt: staleBackup, FinishedAt: &staleBackup}
	r.succeeded[restoretest.Kind] = &store.OpRun{Status: string(process.StatusSucceeded), StartedAt: recent, FinishedAt: &recent}
	snap = Evaluate(context.Background(), r, cfg.Backup, cfg.RestoreTest, shortfall, startedAt, now)
	if snap.BackupLastFailed != 1 || snap.BackupMissed != 1 || snap.RestoreTestLastFailed != 0 || snap.RestoreTestMissed != 0 {
		t.Fatalf("failed+missed backup snap = %+v", snap)
	}

	// 5. Recovery: a new succeeded backup clears both gauges back to 0.
	r.finished[backup.Kind] = &store.OpRun{Status: string(process.StatusSucceeded), StartedAt: recent, FinishedAt: &recent}
	r.succeeded[backup.Kind] = &store.OpRun{Status: string(process.StatusSucceeded), StartedAt: recent, FinishedAt: &recent}
	snap = Evaluate(context.Background(), r, cfg.Backup, cfg.RestoreTest, shortfall, startedAt, now)
	if snap != (Snapshot{}) {
		t.Fatalf("recovered snap = %+v, want all 0", snap)
	}
}
