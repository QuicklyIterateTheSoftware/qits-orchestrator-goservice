package schedule

import (
	"context"
	"errors"
	"log/slog"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/backup"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/gc"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/restoretest"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/sbomcheck"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/scan"
)

// Starter is the narrow interface Schedules and GcDeployTrigger need from run.Executor.
type Starter interface {
	Start(ctx context.Context, kind string, trigger process.RunTrigger, dryRun bool) (string, error)
}

// StartAll launches the gc, scan, and sbom-check cron goroutines until ctx is cancelled.
func StartAll(ctx context.Context, cfg config.Config, starter Starter, log *slog.Logger) error {
	if log == nil {
		log = slog.Default()
	}
	gcSpec, err := ParseCron(cfg.Gc.Cron, cfg.Gc.TimeZone)
	if err != nil {
		return err
	}
	scanSpec, err := ParseCron(cfg.Scan.Cron, cfg.Scan.TimeZone)
	if err != nil {
		return err
	}
	sbomSpec, err := ParseCron(cfg.SbomCheck.Cron, cfg.SbomCheck.TimeZone)
	if err != nil {
		return err
	}
	backupSpec, err := ParseCron(cfg.Backup.Cron, cfg.Backup.TimeZone)
	if err != nil {
		return err
	}
	restoreTestSpec, err := ParseCron(cfg.RestoreTest.Cron, cfg.RestoreTest.TimeZone)
	if err != nil {
		return err
	}

	go RunCron(ctx, "gc", gcSpec, func(c context.Context) {
		RunGcOnce(c, cfg.Gc, starter, log)
	}, log)
	go RunCron(ctx, "scan", scanSpec, func(c context.Context) {
		RunScanOnce(c, cfg.Scan, starter, log)
	}, log)
	go RunCron(ctx, "sbom-check", sbomSpec, func(c context.Context) {
		RunSbomCheckOnce(c, cfg.SbomCheck, starter, log)
	}, log)
	go RunCron(ctx, "backup", backupSpec, func(c context.Context) {
		RunBackupOnce(c, cfg.Backup, starter, log)
	}, log)
	go RunCron(ctx, "restore-test", restoreTestSpec, func(c context.Context) {
		RunRestoreTestOnce(c, cfg.RestoreTest, starter, log)
	}, log)
	return nil
}

// RunGcOnce executes one tick of the gc cron schedule.
func RunGcOnce(ctx context.Context, cfg config.GcConfig, starter Starter, log *slog.Logger) {
	if !cfg.Enabled {
		log.Info("The gc process is disabled (qits.orchestrator.gc.enabled=false); nothing started.")
		return
	}
	id, err := starter.Start(ctx, gc.Kind, process.TriggerScheduled, cfg.ScheduledDryRun)
	if err != nil {
		var domErr *process.DomainError
		if errors.As(err, &domErr) && domErr.ActiveRunID != "" {
			log.Info("A gc run is still active; this schedule is skipped.", "activeRunId", domErr.ActiveRunID)
			return
		}
		log.Error("The scheduled gc run could not be started; the next schedule retries.", "error", err)
		return
	}
	log.Info("Started the scheduled gc run.", "runId", id, "dryRun", cfg.ScheduledDryRun)
}

// RunScanOnce executes one tick of the scan cron schedule.
func RunScanOnce(ctx context.Context, cfg config.ScanConfig, starter Starter, log *slog.Logger) {
	if !cfg.Enabled {
		log.Info("The scan process is disabled (qits.orchestrator.scan.enabled=false); nothing started.")
		return
	}
	id, err := starter.Start(ctx, scan.Kind, process.TriggerScheduled, false)
	if err != nil {
		var domErr *process.DomainError
		if errors.As(err, &domErr) && domErr.ActiveRunID != "" {
			log.Info("A scan run is still active; this schedule is skipped.", "activeRunId", domErr.ActiveRunID)
			return
		}
		log.Error("The scheduled scan run could not be started; the next schedule retries.", "error", err)
		return
	}
	log.Info("Started the scheduled scan run.", "runId", id)
}

// RunSbomCheckOnce executes one tick of the sbom-check cron schedule.
func RunSbomCheckOnce(ctx context.Context, cfg config.SbomCheckConfig, starter Starter, log *slog.Logger) {
	if !cfg.Enabled {
		log.Info("The sbom-check process is disabled (qits.orchestrator.sbom-check.enabled=false); nothing started.")
		return
	}
	id, err := starter.Start(ctx, sbomcheck.Kind, process.TriggerScheduled, false)
	if err != nil {
		var domErr *process.DomainError
		if errors.As(err, &domErr) && domErr.ActiveRunID != "" {
			log.Info("An sbom-check run is still active; this schedule is skipped.", "activeRunId", domErr.ActiveRunID)
			return
		}
		log.Error("The scheduled sbom-check run could not be started; the next schedule retries.", "error", err)
		return
	}
	log.Info("Started the scheduled sbom-check run.", "runId", id)
}

// RunBackupOnce executes one tick of the daily backup cron schedule.
func RunBackupOnce(ctx context.Context, cfg config.BackupConfig, starter Starter, log *slog.Logger) {
	if !cfg.Enabled {
		log.Info("The backup process is disabled (qits.orchestrator.backup.enabled=false); nothing started.")
		return
	}
	id, err := starter.Start(ctx, backup.Kind, process.TriggerScheduled, cfg.ScheduledDryRun)
	if err != nil {
		var domErr *process.DomainError
		if errors.As(err, &domErr) && domErr.ActiveRunID != "" {
			log.Info("A backup run is still active; this schedule is skipped.", "activeRunId", domErr.ActiveRunID)
			return
		}
		log.Error("The scheduled backup run could not be started; the next schedule retries.", "error", err)
		return
	}
	log.Info("Started the scheduled backup run.", "runId", id, "dryRun", cfg.ScheduledDryRun)
}

// RunRestoreTestOnce executes one tick of the weekly restore-test cron schedule.
func RunRestoreTestOnce(ctx context.Context, cfg config.RestoreTestConfig, starter Starter, log *slog.Logger) {
	if !cfg.Enabled {
		log.Info("The restore-test process is disabled (qits.orchestrator.restore-test.enabled=false); nothing started.")
		return
	}
	id, err := starter.Start(ctx, restoretest.Kind, process.TriggerScheduled, cfg.ScheduledDryRun)
	if err != nil {
		var domErr *process.DomainError
		if errors.As(err, &domErr) && domErr.ActiveRunID != "" {
			log.Info("A restore-test run is still active; this schedule is skipped.", "activeRunId", domErr.ActiveRunID)
			return
		}
		log.Error("The scheduled restore-test run could not be started; the next schedule retries.", "error", err)
		return
	}
	log.Info("Started the scheduled restore-test run.", "runId", id, "dryRun", cfg.ScheduledDryRun)
}
