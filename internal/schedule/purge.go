package schedule

import (
	"context"
	"log/slog"
	"time"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/store"
)

// firstPurgeAfter leaves the start itself, and the instance a deployment replaces, alone.
const firstPurgeAfter = time.Minute

// Purger deletes old runs (implemented by store.RunStore).
type Purger interface {
	Purge(ctx context.Context, keep config.KeepConfig, now time.Time) (store.Purged, error)
}

// RunPurge deletes old runs and their bodies (qits-5386), a minute after the start and then every
// keep.PurgeInterval, until ctx is cancelled.
func RunPurge(ctx context.Context, keep config.KeepConfig, runs Purger, log *slog.Logger) {
	timer := time.NewTimer(firstPurgeAfter)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		RunPurgeOnce(ctx, keep, runs, log)
		timer.Reset(keep.PurgeInterval)
	}
}

// RunPurgeOnce makes one pass.
func RunPurgeOnce(ctx context.Context, keep config.KeepConfig, runs Purger, log *slog.Logger) {
	purged, err := runs.Purge(ctx, keep, time.Now())
	if purged != (store.Purged{}) {
		log.Info("Deleted old runs and step bodies.", "runs", purged.Runs, "stepsWithoutBodies", purged.Bodies)
	}
	if err != nil && ctx.Err() == nil {
		log.Warn("could not delete all old runs; the next pass tries again", "error", err)
	}
}
