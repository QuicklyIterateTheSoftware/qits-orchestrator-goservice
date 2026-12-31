// Package restoretest implements the off-host Docker restore-test technical process (qits-6000, qits-6063).
package restoretest

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/peer"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/backup"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/store"
)

const (
	// Kind is the registered TechnicalProcess kind for scheduled restore tests.
	Kind = "restore-test"

	StepPreflightNode = "preflight.node"
	StepResticCheck   = "restic.check"
	StepRestoreDB     = "restore.db"
	StepRestoreFiles  = "restore.files"
)

// Process is the scheduled off-host restore-test TechnicalProcess.
type Process struct {
	Config    config.RestoreTestConfig
	Store     *store.BackupStore
	Runner    backup.Runner
	Shortfall ShortfallSetter
	Log       *slog.Logger
	Now       func() time.Time

	nomMu         sync.Mutex
	nominatedNode string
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
	return "Selects a healthy restore-test node with sufficient free disk space, verifies restic repository integrity, restores backed-up database snapshots into an ephemeral in-container PostgreSQL 18 instance, and restores backed-up directory snapshots (running git fsck --connectivity-only on qits-githost bare repositories)."
}
func (p *Process) DryRunnable() bool    { return true }
func (p *Process) AgentStartable() bool { return false }

// NominateNode suggests the idle node chosen by the opportunistic scheduler for the next run.
func (p *Process) NominateNode(node string) {
	p.nomMu.Lock()
	p.nominatedNode = strings.TrimSpace(node)
	p.nomMu.Unlock()
}

func (p *Process) consumeNominatedNode() string {
	p.nomMu.Lock()
	node := p.nominatedNode
	p.nominatedNode = ""
	p.nomMu.Unlock()
	return node
}

func (p *Process) now() time.Time {
	if p.Now != nil {
		return p.Now().UTC()
	}
	return time.Now().UTC()
}

func (p *Process) log() *slog.Logger {
	if p.Log != nil {
		return p.Log
	}
	return slog.Default()
}

// Steps returns the ordered DAG of the restore-test process.
func (p *Process) Steps() []process.StepDefinition {
	return []process.StepDefinition{
		{
			ID:     StepPreflightNode,
			Name:   "Select restore-test node and check free disk space",
			Target: peer.TargetNodes,
			Body:   p.stepPreflightNode,
		},
		{
			ID:        StepResticCheck,
			Name:      "Check restic repository integrity",
			Target:    peer.TargetBackup,
			DependsOn: []string{StepPreflightNode},
			Body:      p.stepResticCheck,
		},
		{
			ID:        StepRestoreDB,
			Name:      "Restore database snapshots into ephemeral scratch Postgres",
			Target:    peer.TargetBackup,
			DependsOn: []string{StepPreflightNode, StepResticCheck},
			Body:      p.stepRestoreDB,
		},
		{
			ID:        StepRestoreFiles,
			Name:      "Restore directory snapshots into scratch directory and verify git repos",
			Target:    peer.TargetBackup,
			DependsOn: []string{StepPreflightNode, StepResticCheck},
			Body:      p.stepRestoreFiles,
		},
	}
}

func (p *Process) stepPreflightNode(ctx context.Context, rc *process.RunContext) process.StepResult {
	preferred := p.consumeNominatedNode()
	var sizeReader BackupSizeReader
	if p.Store != nil {
		sizeReader = p.Store
	}
	res, err := EvaluatePreflight(ctx, p.Config, rc.Peers, sizeReader, preferred)
	if err != nil {
		return process.Refused(fmt.Sprintf("restore-test node pre-flight failed: %v", err))
	}

	if res.OnlineEligibleCount == 0 {
		msg := "no online, healthy, Docker-ready restore-test node is available"
		return jsonResult(process.StatusFailed, msg, res, &msg)
	}

	if res.DiskShortfall {
		msg := res.ShortfallMessage()
		if p.Shortfall != nil {
			p.Shortfall.Set(true)
		}
		p.log().Warn("restore-test disk pre-flight shortfall; refusing to start container",
			"requiredScratchBytes", res.Scratch.RequiredScratchBytes,
			"detail", msg)
		return jsonResult(process.StatusFailed, msg, res, &msg)
	}

	if p.Shortfall != nil {
		p.Shortfall.Set(false)
	}

	selected := res.SelectedNode
	var chosen CandidateDiskStatus
	for _, q := range res.Qualifying {
		if q.Target == selected {
			chosen = q
			break
		}
	}
	summary := fmt.Sprintf("selected node %s (%s: %s free, reserve %s, required scratch %s)",
		selected, chosen.MountPoint,
		formatBytes(chosen.AvailableBytes),
		formatBytes(chosen.ReserveBytes),
		formatBytes(res.Scratch.RequiredScratchBytes))
	if rc.DryRun {
		summary = "dry run: " + summary
	}
	return jsonResult(process.StatusSucceeded, summary, res, nil)
}

func selectedNodeFromContext(rc *process.RunContext) string {
	if rc == nil {
		return ""
	}
	raw, ok := rc.Answer(StepPreflightNode)
	if !ok || len(raw) == 0 {
		return ""
	}
	var pf PreflightResult
	if err := json.Unmarshal(raw, &pf); err != nil {
		return ""
	}
	return strings.TrimSpace(pf.SelectedNode)
}

func (p *Process) stepResticCheck(ctx context.Context, rc *process.RunContext) process.StepResult {
	node := selectedNodeFromContext(rc)
	if rc.DryRun {
		summary := "dry run: would run restic check"
		if node != "" {
			summary = fmt.Sprintf("dry run: would run restic check on %s", node)
		}
		return jsonResult(process.StatusSucceeded, summary, map[string]any{"dryRun": true, "node": node}, nil)
	}
	if p.Runner == nil {
		return process.Refused("backup runner is not configured")
	}
	var (
		out string
		err error
	)
	if nr, ok := p.Runner.(backup.NodeRestoreTestRunner); ok && node != "" {
		out, err = nr.CheckRepositoryOnNode(ctx, node)
	} else {
		out, err = p.Runner.CheckRepository(ctx)
	}
	if err != nil {
		return process.Refused(err.Error())
	}
	summary := "restic check succeeded: " + out
	if node != "" {
		summary = fmt.Sprintf("restic check on %s succeeded: %s", node, out)
	}
	return jsonResult(process.StatusSucceeded, summary, map[string]any{"node": node, "output": out}, nil)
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

	node := selectedNodeFromContext(rc)
	if rc.DryRun {
		ids := make([]string, 0, len(ordered))
		for _, s := range ordered {
			ids = append(ids, fmt.Sprintf("%s/%s:%s@%s", s.ProjectSlug, s.Component, s.ItemName, s.SnapshotID))
		}
		summary := fmt.Sprintf("dry run: would restore-test %d database snapshot(s) (%s)", len(ordered), strings.Join(ids, ", "))
		if node != "" {
			summary = fmt.Sprintf("dry run: would restore-test %d database snapshot(s) on %s (%s)", len(ordered), node, strings.Join(ids, ", "))
		}
		return jsonResult(process.StatusSucceeded, summary, map[string]any{"dryRun": true, "node": node, "snapshots": ids}, nil)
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

	reqs := make([]backup.RestoreDBRequest, 0, len(ordered))
	for _, s := range ordered {
		k := key{s.ProjectSlug, s.Component, s.ItemName}
		reqs = append(reqs, backup.RestoreDBRequest{
			SnapshotID:     s.SnapshotID,
			ProjectSlug:    s.ProjectSlug,
			Component:      s.Component,
			Database:       s.ItemName,
			Filename:       backup.StdinFilename(s.Component, s.ItemName),
			ExcludedTables: excludedByKey[k],
		})
	}

	passed := 0
	var failures []string
	now := p.now()

	if nr, ok := p.Runner.(backup.NodeRestoreTestRunner); ok && node != "" {
		outcomes, err := nr.RestoreDatabasesTestOnNode(ctx, node, reqs)
		if err != nil {
			detail := err.Error()
			for _, s := range ordered {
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
			}
			return process.Refused(detail)
		}
		for _, out := range outcomes {
			status := process.StatusSucceeded
			detail := out.Detail
			if strings.TrimSpace(out.Error) != "" {
				status = process.StatusFailed
				detail = out.Error
				failures = append(failures, fmt.Sprintf("%s/%s:%s: %s", out.ProjectSlug, out.Component, out.Database, out.Error))
			} else if !out.ExcludedTablesEmpty {
				status = process.StatusFailed
				failures = append(failures, fmt.Sprintf("%s/%s:%s: %s", out.ProjectSlug, out.Component, out.Database, out.Detail))
			} else {
				passed++
			}
			_ = p.Store.RecordRestoreTest(ctx, store.InsertBackupRestoreTestParams{
				RunID:               rc.RunID,
				ProjectSlug:         out.ProjectSlug,
				Component:           out.Component,
				ItemKind:            backup.ItemKindDatabase,
				ItemName:            out.Database,
				SnapshotID:          out.SnapshotID,
				Status:              string(status),
				VerifiedTables:      out.VerifiedTables,
				ExcludedTablesEmpty: out.ExcludedTablesEmpty,
				Detail:              &detail,
				TestedAt:            now,
			})
		}
	} else {
		for i, s := range ordered {
			res, err := p.Runner.RestoreDatabaseTest(ctx, reqs[i])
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
	}

	payload := map[string]any{
		"node":     node,
		"tested":   len(ordered),
		"passed":   passed,
		"failures": failures,
	}
	if len(failures) > 0 {
		errMsg := fmt.Sprintf("restore-tested %d of %d database snapshots; %d failed: %s", passed, len(ordered), len(failures), strings.Join(failures, "; "))
		return jsonResult(process.StatusFailed, errMsg, payload, &errMsg)
	}
	summary := fmt.Sprintf("restore-tested %d database snapshot(s) successfully", passed)
	if node != "" {
		summary = fmt.Sprintf("restore-tested %d database snapshot(s) on %s successfully", passed, node)
	}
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

	node := selectedNodeFromContext(rc)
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
		if node != "" {
			summary = fmt.Sprintf("dry run: would restore-test %d directory snapshot(s) on %s (%s)", len(ordered), node, strings.Join(ids, ", "))
		}
		return jsonResult(process.StatusSucceeded, summary, map[string]any{"dryRun": true, "node": node, "snapshots": ids}, nil)
	}

	if p.Runner == nil {
		return process.Refused("backup runner is not configured")
	}

	reqs := make([]backup.RestoreFilesRequest, 0, len(ordered))
	for _, s := range ordered {
		reqs = append(reqs, backup.RestoreFilesRequest{
			SnapshotID:  s.SnapshotID,
			ProjectSlug: s.ProjectSlug,
			Component:   s.Component,
			DirName:     s.ItemName,
			VerifyGit:   s.Component == "qits-githost",
		})
	}

	passed := 0
	var failures []string
	now := p.now()

	if nr, ok := p.Runner.(backup.NodeRestoreTestRunner); ok && node != "" {
		outcomes, err := nr.RestoreFilesTestOnNode(ctx, node, reqs)
		if err != nil {
			detail := err.Error()
			for _, s := range ordered {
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
			}
			return process.Refused(detail)
		}
		for _, out := range outcomes {
			status := process.StatusSucceeded
			detail := out.Detail
			if strings.TrimSpace(out.Error) != "" {
				status = process.StatusFailed
				detail = out.Error
				failures = append(failures, fmt.Sprintf("%s/%s:%s: %s", out.ProjectSlug, out.Component, out.DirName, out.Error))
			} else {
				passed++
			}
			_ = p.Store.RecordRestoreTest(ctx, store.InsertBackupRestoreTestParams{
				RunID:               rc.RunID,
				ProjectSlug:         out.ProjectSlug,
				Component:           out.Component,
				ItemKind:            backup.ItemKindDirectory,
				ItemName:            out.DirName,
				SnapshotID:          out.SnapshotID,
				Status:              string(status),
				VerifiedTables:      out.VerifiedRepos,
				ExcludedTablesEmpty: true,
				Detail:              &detail,
				TestedAt:            now,
			})
		}
	} else {
		for i, s := range ordered {
			res, err := p.Runner.RestoreFilesTest(ctx, reqs[i])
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
	}

	payload := map[string]any{
		"node":     node,
		"tested":   len(ordered),
		"passed":   passed,
		"failures": failures,
	}
	if len(failures) > 0 {
		errMsg := fmt.Sprintf("restore-tested %d of %d directory snapshots; %d failed: %s", passed, len(ordered), len(failures), strings.Join(failures, "; "))
		return jsonResult(process.StatusFailed, errMsg, payload, &errMsg)
	}
	summary := fmt.Sprintf("restore-tested %d directory snapshot(s) successfully", passed)
	if node != "" {
		summary = fmt.Sprintf("restore-tested %d directory snapshot(s) on %s successfully", passed, node)
	}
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
