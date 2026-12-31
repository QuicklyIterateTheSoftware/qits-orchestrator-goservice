// Package backupmetrics exposes OpenTelemetry observable gauges evaluated by
// qits-observability (.config/qits/observability.yml) so a failed, missed, or
// disk-blocked backup or restore-test opens and resolves a work issue (qits-6000, qits-6063).
package backupmetrics

import (
	"context"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/backup"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/restoretest"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/store"
)

const (
	MetricBackupLastFailed         = "qits.backup.last.failed"
	MetricBackupMissed             = "qits.backup.missed"
	MetricRestoreTestLastFailed    = "qits.backup.restore_test.last.failed"
	MetricRestoreTestMissed        = "qits.backup.restore_test.missed"
	MetricRestoreTestDiskShortfall = "qits.backup.restore_test.disk_shortfall"
)

// RunReader is the narrow subset of store.RunStore needed for backup alerting gauges.
type RunReader interface {
	LatestFinishedNonDryRun(ctx context.Context, kind string) (*store.OpRun, error)
	LatestSucceededNonDryRun(ctx context.Context, kind string) (*store.OpRun, error)
}

// ShortfallState holds the live 0/1 state of qits.backup.restore_test.disk_shortfall.
type ShortfallState struct {
	v atomic.Int64
}

// Set updates the disk shortfall state (true -> 1, false -> 0).
func (s *ShortfallState) Set(shortfall bool) {
	if s == nil {
		return
	}
	if shortfall {
		s.v.Store(1)
	} else {
		s.v.Store(0)
	}
}

// Value returns 1 if a disk shortfall is active, else 0.
func (s *ShortfallState) Value() int64 {
	if s == nil {
		return 0
	}
	return s.v.Load()
}

// Snapshot holds the five evaluated gauge values (0 or 1).
type Snapshot struct {
	BackupLastFailed         int64
	BackupMissed             int64
	RestoreTestLastFailed    int64
	RestoreTestMissed        int64
	RestoreTestDiskShortfall int64
}

// Evaluate computes the alert gauges from the latest non-dry runs and live shortfall state at time now.
func Evaluate(ctx context.Context, runs RunReader, backupCfg config.BackupConfig, restoreCfg config.RestoreTestConfig, shortfall *ShortfallState, startedAt, now time.Time) Snapshot {
	var snap Snapshot
	if restoreCfg.Enabled {
		snap.RestoreTestDiskShortfall = shortfall.Value()
	}
	if runs == nil {
		return snap
	}
	snap.BackupLastFailed, snap.BackupMissed = evaluateKind(ctx, runs, backup.Kind, backupCfg.Enabled, backupCfg.MissedAfter, startedAt, now)
	snap.RestoreTestLastFailed, snap.RestoreTestMissed = evaluateKind(ctx, runs, restoretest.Kind, restoreCfg.Enabled, restoreCfg.MissedAfter, startedAt, now)
	return snap
}

func evaluateKind(ctx context.Context, runs RunReader, kind string, enabled bool, missedAfter time.Duration, startedAt, now time.Time) (lastFailed, missed int64) {
	if !enabled {
		return 0, 0
	}
	latest, err := runs.LatestFinishedNonDryRun(ctx, kind)
	if err == nil && latest != nil && latest.Status == string(process.StatusFailed) {
		lastFailed = 1
	}
	if missedAfter <= 0 {
		return lastFailed, 0
	}
	succeeded, err := runs.LatestSucceededNonDryRun(ctx, kind)
	if err != nil {
		return lastFailed, 0
	}
	if succeeded != nil {
		ref := succeeded.StartedAt
		if succeeded.FinishedAt != nil {
			ref = *succeeded.FinishedAt
		}
		if now.Sub(ref) > missedAfter {
			missed = 1
		}
	} else if now.Sub(startedAt) > missedAfter {
		missed = 1
	}
	return lastFailed, missed
}

// Register installs the five OTel observable gauges on the global meter provider.
func Register(runs RunReader, backupCfg config.BackupConfig, restoreCfg config.RestoreTestConfig, shortfall *ShortfallState, startedAt time.Time) (metric.Registration, error) {
	meter := otel.Meter("qits-orchestrator/backup")
	gBackupFailed, err := meter.Int64ObservableGauge(MetricBackupLastFailed,
		metric.WithUnit("1"),
		metric.WithDescription("1 when the latest non-dry backup run failed, 0 otherwise"))
	if err != nil {
		return nil, err
	}
	gBackupMissed, err := meter.Int64ObservableGauge(MetricBackupMissed,
		metric.WithUnit("1"),
		metric.WithDescription("1 when no non-dry backup succeeded within the expected window, 0 otherwise"))
	if err != nil {
		return nil, err
	}
	gRestoreFailed, err := meter.Int64ObservableGauge(MetricRestoreTestLastFailed,
		metric.WithUnit("1"),
		metric.WithDescription("1 when the latest non-dry restore-test run failed, 0 otherwise"))
	if err != nil {
		return nil, err
	}
	gRestoreMissed, err := meter.Int64ObservableGauge(MetricRestoreTestMissed,
		metric.WithUnit("1"),
		metric.WithDescription("1 when no non-dry restore-test succeeded within the expected window, 0 otherwise"))
	if err != nil {
		return nil, err
	}
	gRestoreShortfall, err := meter.Int64ObservableGauge(MetricRestoreTestDiskShortfall,
		metric.WithUnit("1"),
		metric.WithDescription("1 when no eligible restore-test node has enough free disk space above its reserve, 0 otherwise"))
	if err != nil {
		return nil, err
	}

	return meter.RegisterCallback(func(ctx context.Context, o metric.Observer) error {
		qCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		snap := Evaluate(qCtx, runs, backupCfg, restoreCfg, shortfall, startedAt, time.Now().UTC())
		o.ObserveInt64(gBackupFailed, snap.BackupLastFailed)
		o.ObserveInt64(gBackupMissed, snap.BackupMissed)
		o.ObserveInt64(gRestoreFailed, snap.RestoreTestLastFailed)
		o.ObserveInt64(gRestoreMissed, snap.RestoreTestMissed)
		o.ObserveInt64(gRestoreShortfall, snap.RestoreTestDiskShortfall)
		return nil
	}, gBackupFailed, gBackupMissed, gRestoreFailed, gRestoreMissed, gRestoreShortfall)
}
