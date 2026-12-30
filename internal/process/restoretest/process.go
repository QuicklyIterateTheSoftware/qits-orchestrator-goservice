// Package restoretest implements the weekly restore-test technical process (qits-6000).
package restoretest

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/peer"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/backup"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/store"
)

const (
	// Kind is the registered TechnicalProcess kind for weekly restore tests.
	Kind = "restore-test"

	StepResticCheck  = "restic.check"
	StepRestoreDB    = "restore.db"
	StepRestoreFiles = "restore.files"
)

// Process is the weekly restore-test TechnicalProcess.
type Process struct {
	Config config.RestoreTestConfig
	Store  *store.BackupStore
	Runner backup.Runner
	Now    func() time.Time
}

// New creates a restore-test Process.
func New(cfg config.RestoreTestConfig, backupStore *store.BackupStore, runner backup.Runner) *Process {
	return &Process{
		Config: cfg,
		Store:  backupStore,
		Runner: runner,
		Now:    func() time.Time { return time.Now().UTC() },
	}
}

func (p *Process) Kind() string { return Kind }
func (p *Process) Name() string { return "Restore test" }
func (p *Process) Description() string {
	return "Verifies restic repository integrity, restores backed-up database snapshots into an isolated scratch PostgreSQL database, and restores backed-up directory snapshots (running git fsck --connectivity-only on qits-githost bare repositories)."
}
func (p *Process) DryRunnable() bool    { return true }
func (p *Process) AgentStartable() bool { return false }

func (p *Process) now() time.Time {
	if p.Now != nil {
		return p.Now().UTC()
	}
	return time.Now().UTC()
}

// Steps returns the ordered DAG of the restore-test process.
func (p *Process) Steps() []process.StepDefinition {
	return []process.StepDefinition{
		{
			ID:     StepResticCheck,
			Name:   "Check restic repository integrity",
			Target: peer.TargetBackup,
			Body:   p.stepResticCheck,
		},
		{
			ID:        StepRestoreDB,
			Name:      "Restore database snapshots into scratch Postgres",
			Target:    peer.TargetBackup,
			DependsOn: []string{StepResticCheck},
			Body:      p.stepRestoreDB,
		},
		{
			ID:        StepRestoreFiles,
			Name:      "Restore directory snapshots into scratch directory and verify git repos",
			Target:    peer.TargetBackup,
			DependsOn: []string{StepResticCheck},
			Body:      p.stepRestoreFiles,
		},
	}
}

func (p *Process) stepResticCheck(ctx context.Context, rc *process.RunContext) process.StepResult {
	if rc.DryRun {
		return jsonResult(process.StatusSucceeded, "dry run: would run restic check", map[string]any{"dryRun": true}, nil)
	}
	if p.Runner == nil {
		return process.Refused("backup runner is not configured")
	}
	out, err := p.Runner.CheckRepository(ctx)
	if err != nil {
		return process.Refused(err.Error())
	}
	return jsonResult(process.StatusSucceeded, "restic check succeeded: "+out, map[string]any{"output": out}, nil)
}

func (p *Process) stepRestoreDB(ctx context.Context, rc *process.RunContext) process.StepResult {
	if p.Store == nil {
		return process.Skipped("backup store is not configured")
	}
	snapshots, err := p.Store.ListActiveSnapshots(ctx)
	if err != nil {
		return process.Refused(fmt.Sprintf("list active snapshots: %v", err))
	}

	// Pick the newest snapshot for each backed-up database item.
	type key struct{ project, component, item string }
	newest := make(map[key]store.BackupSnapshot)
	var ordered []store.BackupSnapshot
	for _, s := range snapshots {
		if s.Kind != backup.ItemKindDatabase {
			continue
		}
		k := key{s.ProjectSlug, s.Component, s.ItemName}
		if _, exists := newest[k]; exists {
			continue
		}
		newest[k] = s
		ordered = append(ordered, s)
	}

	if len(ordered) == 0 {
		return process.Skipped("no database snapshots available to restore-test")
	}

	if rc.DryRun {
		ids := make([]string, 0, len(ordered))
		for _, s := range ordered {
			ids = append(ids, fmt.Sprintf("%s/%s:%s@%s", s.ProjectSlug, s.Component, s.ItemName, s.SnapshotID))
		}
		summary := fmt.Sprintf("dry run: would restore-test %d database snapshot(s) (%s)", len(ordered), strings.Join(ids, ", "))
		return jsonResult(process.StatusSucceeded, summary, map[string]any{"dryRun": true, "snapshots": ids}, nil)
	}

	if p.Runner == nil {
		return process.Refused("backup runner is not configured")
	}

	// Load excluded tables per DB item so we can verify NotBackedUp tables are empty.
	allItems, _ := p.Store.ListAllItems(ctx)
	excludedByKey := make(map[key][]backup.ExcludedTablePlan)
	for _, it := range allItems {
		if it.Kind != backup.ItemKindDatabase {
			continue
		}
		decoded := store.DecodeExcludedTables(it.ExcludedTables)
		plans := make([]backup.ExcludedTablePlan, 0, len(decoded))
		for _, ex := range decoded {
			plans = append(plans, backup.ExcludedTablePlan{
				Schema: ex.Schema,
				Table:  ex.Table,
				Reason: ex.Reason,
			})
		}
		excludedByKey[key{it.ProjectSlug, it.Component, it.Name}] = plans
	}

	passed := 0
	var failures []string
	now := p.now()

	for _, s := range ordered {
		k := key{s.ProjectSlug, s.Component, s.ItemName}
		res, err := p.Runner.RestoreDatabaseTest(ctx, backup.RestoreDBRequest{
			SnapshotID:     s.SnapshotID,
			ProjectSlug:    s.ProjectSlug,
			Component:      s.Component,
			Database:       s.ItemName,
			Filename:       backup.StdinFilename(s.Component, s.ItemName),
			ExcludedTables: excludedByKey[k],
		})
		if err != nil {
			detail := err.Error()
			failures = append(failures, fmt.Sprintf("%s/%s:%s: %s", s.ProjectSlug, s.Component, s.ItemName, detail))
			_ = p.Store.RecordRestoreTest(ctx, store.InsertBackupRestoreTestParams{
				RunID:               rc.RunID,
				ProjectSlug:         s.ProjectSlug,
				Component:           s.Component,
				ItemKind:            s.Kind,
				ItemName:            s.ItemName,
				SnapshotID:          s.SnapshotID,
				Status:              string(process.StatusFailed),
				VerifiedTables:      0,
				ExcludedTablesEmpty: false,
				Detail:              &detail,
				TestedAt:            now,
			})
			continue
		}

		status := process.StatusSucceeded
		if !res.ExcludedTablesEmpty {
			status = process.StatusFailed
			failures = append(failures, fmt.Sprintf("%s/%s:%s: %s", s.ProjectSlug, s.Component, s.ItemName, res.Detail))
		} else {
			passed++
		}
		detail := res.Detail
		_ = p.Store.RecordRestoreTest(ctx, store.InsertBackupRestoreTestParams{
			RunID:               rc.RunID,
			ProjectSlug:         s.ProjectSlug,
			Component:           s.Component,
			ItemKind:            s.Kind,
			ItemName:            s.ItemName,
			SnapshotID:          s.SnapshotID,
			Status:              string(status),
			VerifiedTables:      res.VerifiedTables,
			ExcludedTablesEmpty: res.ExcludedTablesEmpty,
			Detail:              &detail,
			TestedAt:            now,
		})
	}

	payload := map[string]any{
		"tested":   len(ordered),
		"passed":   passed,
		"failures": failures,
	}
	if len(failures) > 0 {
		errMsg := fmt.Sprintf("restore-tested %d of %d database snapshots; %d failed: %s", passed, len(ordered), len(failures), strings.Join(failures, "; "))
		return jsonResult(process.StatusFailed, errMsg, payload, &errMsg)
	}
	summary := fmt.Sprintf("restore-tested %d database snapshot(s) successfully", passed)
	return jsonResult(process.StatusSucceeded, summary, payload, nil)
}

func (p *Process) stepRestoreFiles(ctx context.Context, rc *process.RunContext) process.StepResult {
	if p.Store == nil {
		return process.Skipped("backup store is not configured")
	}
	snapshots, err := p.Store.ListActiveSnapshots(ctx)
	if err != nil {
		return process.Refused(fmt.Sprintf("list active snapshots: %v", err))
	}

	// Pick the newest snapshot for each backed-up directory item.
	type key struct{ project, component, item string }
	newest := make(map[key]store.BackupSnapshot)
	var ordered []store.BackupSnapshot
	for _, s := range snapshots {
		if s.Kind != backup.ItemKindDirectory {
			continue
		}
		k := key{s.ProjectSlug, s.Component, s.ItemName}
		if _, exists := newest[k]; exists {
			continue
		}
		newest[k] = s
		ordered = append(ordered, s)
	}

	if len(ordered) == 0 {
		return process.Skipped("no directory snapshots available to restore-test")
	}

	if rc.DryRun {
		ids := make([]string, 0, len(ordered))
		for _, s := range ordered {
			label := fmt.Sprintf("%s/%s:%s@%s", s.ProjectSlug, s.Component, s.ItemName, s.SnapshotID)
			if s.Component == "qits-githost" {
				label += " (git fsck)"
			}
			ids = append(ids, label)
		}
		summary := fmt.Sprintf("dry run: would restore-test %d directory snapshot(s) (%s)", len(ordered), strings.Join(ids, ", "))
		return jsonResult(process.StatusSucceeded, summary, map[string]any{"dryRun": true, "snapshots": ids}, nil)
	}

	if p.Runner == nil {
		return process.Refused("backup runner is not configured")
	}

	passed := 0
	var failures []string
	now := p.now()

	for _, s := range ordered {
		verifyGit := s.Component == "qits-githost"
		res, err := p.Runner.RestoreFilesTest(ctx, backup.RestoreFilesRequest{
			SnapshotID:  s.SnapshotID,
			ProjectSlug: s.ProjectSlug,
			Component:   s.Component,
			DirName:     s.ItemName,
			VerifyGit:   verifyGit,
		})
		if err != nil {
			detail := err.Error()
			failures = append(failures, fmt.Sprintf("%s/%s:%s: %s", s.ProjectSlug, s.Component, s.ItemName, detail))
			_ = p.Store.RecordRestoreTest(ctx, store.InsertBackupRestoreTestParams{
				RunID:               rc.RunID,
				ProjectSlug:         s.ProjectSlug,
				Component:           s.Component,
				ItemKind:            s.Kind,
				ItemName:            s.ItemName,
				SnapshotID:          s.SnapshotID,
				Status:              string(process.StatusFailed),
				VerifiedTables:      0,
				ExcludedTablesEmpty: true,
				Detail:              &detail,
				TestedAt:            now,
			})
			continue
		}

		passed++
		detail := res.Detail
		_ = p.Store.RecordRestoreTest(ctx, store.InsertBackupRestoreTestParams{
			RunID:               rc.RunID,
			ProjectSlug:         s.ProjectSlug,
			Component:           s.Component,
			ItemKind:            s.Kind,
			ItemName:            s.ItemName,
			SnapshotID:          s.SnapshotID,
			Status:              string(process.StatusSucceeded),
			VerifiedTables:      res.VerifiedRepos,
			ExcludedTablesEmpty: true,
			Detail:              &detail,
			TestedAt:            now,
		})
	}

	payload := map[string]any{
		"tested":   len(ordered),
		"passed":   passed,
		"failures": failures,
	}
	if len(failures) > 0 {
		errMsg := fmt.Sprintf("restore-tested %d of %d directory snapshots; %d failed: %s", passed, len(ordered), len(failures), strings.Join(failures, "; "))
		return jsonResult(process.StatusFailed, errMsg, payload, &errMsg)
	}
	summary := fmt.Sprintf("restore-tested %d directory snapshot(s) successfully", passed)
	return jsonResult(process.StatusSucceeded, summary, payload, nil)
}

func jsonResult(status process.RunStatus, summary string, payload any, errMsg *string) process.StepResult {
	raw, _ := json.Marshal(payload)
	body := string(raw)
	s := summary
	return process.StepResult{
		Status:  status,
		Answer:  &peer.Answer{Body: &body, RawJSON: raw},
		Summary: &s,
		Error:   errMsg,
	}
}
