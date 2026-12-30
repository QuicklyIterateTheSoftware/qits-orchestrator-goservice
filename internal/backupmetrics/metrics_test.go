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

func TestEvaluate_HealthyFailedAndMissed(t *testing.T) {
	cfg := config.ShippedDefaults("")
	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	startedAt := now.Add(-10 * time.Hour)
	recent := now.Add(-2 * time.Hour)
	stale := now.Add(-48 * time.Hour)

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
	snap := Evaluate(context.Background(), r, cfg.Backup, cfg.RestoreTest, startedAt, now)
	if snap != (Snapshot{}) {
		t.Fatalf("healthy snap = %+v, want all 0", snap)
	}

	// 2. Failed backup and missed backup (last succeeded 48h ago > 36h).
	r.finished[backup.Kind] = &store.OpRun{Status: string(process.StatusFailed), StartedAt: recent, FinishedAt: &recent}
	r.succeeded[backup.Kind] = &store.OpRun{Status: string(process.StatusSucceeded), StartedAt: stale, FinishedAt: &stale}
	snap = Evaluate(context.Background(), r, cfg.Backup, cfg.RestoreTest, startedAt, now)
	if snap.BackupLastFailed != 1 || snap.BackupMissed != 1 || snap.RestoreTestLastFailed != 0 || snap.RestoreTestMissed != 0 {
		t.Fatalf("failed+missed backup snap = %+v", snap)
	}

	// 3. Recovery: a new succeeded backup clears both gauges back to 0.
	r.finished[backup.Kind] = &store.OpRun{Status: string(process.StatusSucceeded), StartedAt: recent, FinishedAt: &recent}
	r.succeeded[backup.Kind] = &store.OpRun{Status: string(process.StatusSucceeded), StartedAt: recent, FinishedAt: &recent}
	snap = Evaluate(context.Background(), r, cfg.Backup, cfg.RestoreTest, startedAt, now)
	if snap != (Snapshot{}) {
		t.Fatalf("recovered snap = %+v, want all 0", snap)
	}
}
