package schedule

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/backup"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/gc"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/restoretest"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/sbomcheck"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/scan"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/store"
)

// interruptedEvery is how often RunInterrupted looks. Looking once at the start would miss the
// usual case: a deployment starts the new process first, and only then stops the old one.
const interruptedEvery = 30 * time.Second

// InterruptedRuns finds a run nothing has made up for yet (implemented by store.RunStore).
type InterruptedRuns interface {
	InterruptedRun(ctx context.Context, kind string) (*store.OpRun, error)
}

// RunInterrupted runs again what the shutdown of an earlier process cut short (qits-4829), until
// ctx is cancelled. A run still RUNNING, of this process or another, is never touched.
func RunInterrupted(ctx context.Context, cfg config.Config, runs InterruptedRuns, starter Starter, trigger *GcDeployTrigger, log *slog.Logger) {
	ticker := time.NewTicker(interruptedEvery)
	defer ticker.Stop()
	for {
		RunInterruptedOnce(ctx, cfg, runs, starter, trigger, log)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// RunInterruptedOnce looks once. A real gc run is left to the deployment trigger, so that it and
// the run the deployment itself asks for are one; everything else is started as it was before.
func RunInterruptedOnce(ctx context.Context, cfg config.Config, runs InterruptedRuns, starter Starter, trigger *GcDeployTrigger, log *slog.Logger) {
	for _, p := range []struct {
		kind    string
		enabled bool
	}{
		{gc.Kind, cfg.Gc.Enabled},
		{scan.Kind, cfg.Scan.Enabled},
		{sbomcheck.Kind, cfg.SbomCheck.Enabled},
		{backup.Kind, cfg.Backup.Enabled},
		{restoretest.Kind, cfg.RestoreTest.Enabled},
	} {
		if !p.enabled {
			continue
		}
		cut, err := runs.InterruptedRun(ctx, p.kind)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			log.Warn("could not look for an interrupted run; the next look retries", "kind", p.kind, "error", err)
			continue
		}
		if cut == nil {
			continue
		}
		if p.kind == gc.Kind && !cut.DryRun && cfg.Gc.DeployTriggerEnabled {
			trigger.OnInterruptedRun(cut.ID, func() bool {
				still, err := runs.InterruptedRun(ctx, gc.Kind)
				return err == nil && still != nil && !still.DryRun
			})
			continue
		}
		id, err := starter.Start(ctx, p.kind, process.RunTrigger(cut.Trigger), cut.DryRun)
		if err != nil {
			var domErr *process.DomainError
			if errors.As(err, &domErr) && domErr.ActiveRunID != "" {
				log.Debug("a run of this kind is active; the interrupted one waits",
					"kind", p.kind, "interruptedRunId", cut.ID, "activeRunId", domErr.ActiveRunID)
			} else if ctx.Err() == nil {
				log.Warn("the interrupted run could not be started again; the next look retries",
					"kind", p.kind, "interruptedRunId", cut.ID, "error", err)
			}
			continue
		}
		log.Info("Started an interrupted run again.", "kind", p.kind, "interruptedRunId", cut.ID, "runId", id)
	}
}
