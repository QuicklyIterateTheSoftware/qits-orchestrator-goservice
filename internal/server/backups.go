package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/apigen"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/peer"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/backup"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/restoretest"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/store"
)

// ListBackups returns all components' backup status sorted largest-first, along with
// repository-wide shared-once totals and latest backup / restore-test runs.
func (a *api) ListBackups(ctx context.Context, _ apigen.ListBackupsCall) (none apigen.ListBackupsAnswer, _ error) {
	now := time.Now().UTC()
	resp := apigen.BackupOverviewResponse{
		GeneratedAt:        now,
		Repository:         backup.RedactRepositoryURL(a.d.BackupRepository),
		RepoTotalBytes:     0,
		RepoSnapshotCount:  0,
		RepoMeasuredAt:     nil,
		LastBackupRun:      nil,
		LastRestoreTestRun: nil,
		Components:         []apigen.BackupComponentSummary{},
	}
	if a.d.BackupStore == nil {
		return apigen.ListBackups200(resp), nil
	}

	if stats, err := a.d.BackupStore.RepoStats(ctx); err != nil {
		return none, err
	} else if stats != nil {
		if stats.Repository != "" {
			resp.Repository = backup.RedactRepositoryURL(stats.Repository)
		}
		resp.RepoTotalBytes = stats.TotalBytes
		resp.RepoSnapshotCount = stats.SnapshotCount
		t := stats.MeasuredAt.UTC()
		resp.RepoMeasuredAt = &t
	}

	if a.d.Reads != nil {
		if runs, err := a.d.Reads.Runs(ctx, backup.Kind, 1); err == nil && len(runs) > 0 {
			r := runs[0]
			resp.LastBackupRun = &r
		}
		if runs, err := a.d.Reads.Runs(ctx, restoretest.Kind, 1); err == nil && len(runs) > 0 {
			r := runs[0]
			resp.LastRestoreTestRun = &r
		}
	}

	comps, err := a.d.BackupStore.ListComponents(ctx)
	if err != nil {
		return none, err
	}
	allItems, err := a.d.BackupStore.ListAllItems(ctx)
	if err != nil {
		return none, err
	}

	type counts struct{ dbs, dirs, excluded int32 }
	itemCounts := make(map[string]counts)
	for _, it := range allItems {
		key := it.ProjectSlug + "\x00" + it.Component
		c := itemCounts[key]
		switch it.Kind {
		case backup.ItemKindDatabase:
			c.dbs++
		case backup.ItemKindDirectory:
			c.dirs++
		}
		if !it.BackedUp {
			c.excluded++
		}
		itemCounts[key] = c
	}

	resp.Components = make([]apigen.BackupComponentSummary, 0, len(comps))
	for _, comp := range comps {
		c := itemCounts[comp.ProjectSlug+"\x00"+comp.Component]
		neverBackedUp := comp.BackedUp && !comp.NothingToBackUp && comp.LastSucceededAt == nil
		resp.Components = append(resp.Components, apigen.BackupComponentSummary{
			ProjectSlug:          comp.ProjectSlug,
			Component:            comp.Component,
			RepositoryName:       comp.RepositoryName,
			ApplicationName:      comp.ApplicationName,
			EnvironmentName:      comp.EnvironmentName,
			BackedUp:             comp.BackedUp,
			Source:               comp.Source,
			Reason:               comp.Reason,
			NothingToBackUp:      comp.NothingToBackUp,
			NeverBackedUp:        neverBackedUp,
			LatestReleaseDiffers: comp.LatestReleaseDiffers,
			LatestVersion:        comp.LatestVersion,
			DataBytes:            comp.DataBytes,
			BackupBytes:          comp.BackupBytes,
			DatabaseCount:        c.dbs,
			DirectoryCount:       c.dirs,
			ExcludedCount:        c.excluded,
			LastSucceededAt:      comp.LastSucceededAt,
			LastFailedAt:         comp.LastFailedAt,
		})
	}
	return apigen.ListBackups200(resp), nil
}

// GetComponentBackup returns one component's backup declaration, copies, sizes, excluded items,
// recent snapshots, and latest restore-test outcome.
func (a *api) GetComponentBackup(ctx context.Context, call apigen.GetComponentBackupCall) (none apigen.GetComponentBackupAnswer, _ error) {
	if a.d.BackupStore == nil {
		return apigen.GetComponentBackup404(apigen.Message{
			Message: fmt.Sprintf("no backup record for %s/%s", call.Slug(), call.Repo()),
		}), nil
	}
	comp, err := a.d.BackupStore.GetComponentByRepoOrName(ctx, call.Slug(), call.Repo())
	if err != nil {
		return none, err
	}
	if comp == nil {
		return apigen.GetComponentBackup404(apigen.Message{
			Message: fmt.Sprintf("no backup record for %s/%s", call.Slug(), call.Repo()),
		}), nil
	}

	items, err := a.d.BackupStore.ListItemsByComponent(ctx, comp.ProjectSlug, comp.Component)
	if err != nil {
		return none, err
	}
	snaps, err := a.d.BackupStore.ListActiveSnapshotsByComponent(ctx, comp.ProjectSlug, comp.Component, 50)
	if err != nil {
		return none, err
	}
	rt, err := a.d.BackupStore.LatestRestoreTestByComponent(ctx, comp.ProjectSlug, comp.Component)
	if err != nil {
		return none, err
	}
	var repoTotal int64
	if stats, err := a.d.BackupStore.RepoStats(ctx); err == nil && stats != nil {
		repoTotal = stats.TotalBytes
	}

	databases := make([]apigen.BackupDatabaseDetail, 0)
	directories := make([]apigen.BackupDirectoryDetail, 0)
	for _, it := range items {
		var copies *apigen.BackupCopiesDto
		if it.BackedUp || it.CopiesDaily != nil || it.CopiesWeekly != nil || it.CopiesMonthly != nil || it.CopiesYearly != nil {
			copies = &apigen.BackupCopiesDto{
				Daily:   it.CopiesDaily,
				Weekly:  it.CopiesWeekly,
				Monthly: it.CopiesMonthly,
				Yearly:  it.CopiesYearly,
			}
		}
		switch it.Kind {
		case backup.ItemKindDatabase:
			resName := ""
			if it.ResourceName != nil {
				resName = *it.ResourceName
			}
			decoded := store.DecodeExcludedTables(it.ExcludedTables)
			exDTOs := make([]apigen.BackupExcludedTableDto, 0, len(decoded))
			for _, ex := range decoded {
				exDTOs = append(exDTOs, apigen.BackupExcludedTableDto{
					Schema:    ex.Schema,
					Table:     ex.Table,
					Reason:    ex.Reason,
					SizeBytes: ex.SizeBytes,
				})
			}
			databases = append(databases, apigen.BackupDatabaseDetail{
				ResourceName:    resName,
				Database:        it.Name,
				BackedUp:        it.BackedUp,
				Source:          it.Source,
				Reason:          it.Reason,
				Copies:          copies,
				DataBytes:       it.DataBytes,
				BackupBytes:     it.BackupBytes,
				SnapshotCount:   it.SnapshotCount,
				LastSucceededAt: it.LastSucceededAt,
				LastFailedAt:    it.LastFailedAt,
				LastError:       it.LastError,
				ExcludedTables:  exDTOs,
			})
		case backup.ItemKindDirectory:
			cPath, hPath := "", ""
			if it.ContainerPath != nil {
				cPath = *it.ContainerPath
			}
			if it.HostPath != nil {
				hPath = *it.HostPath
			}
			directories = append(directories, apigen.BackupDirectoryDetail{
				Name:            it.Name,
				ContainerPath:   cPath,
				HostPath:        hPath,
				Node:            it.Node,
				BackedUp:        it.BackedUp,
				Source:          it.Source,
				Reason:          it.Reason,
				Copies:          copies,
				DataBytes:       it.DataBytes,
				BackupBytes:     it.BackupBytes,
				SnapshotCount:   it.SnapshotCount,
				LastSucceededAt: it.LastSucceededAt,
				LastFailedAt:    it.LastFailedAt,
				LastError:       it.LastError,
			})
		}
	}

	recentSnaps := make([]apigen.BackupSnapshotDto, 0, len(snaps))
	for _, s := range snaps {
		recentSnaps = append(recentSnaps, apigen.BackupSnapshotDto{
			SnapshotID:     s.SnapshotID,
			RunID:          s.RunID,
			Kind:           s.Kind,
			ItemName:       s.ItemName,
			CreatedAt:      s.CreatedAt.UTC(),
			RetainUntil:    s.RetainUntil.UTC(),
			SizeBytes:      s.SizeBytes,
			ExclusiveBytes: s.ExclusiveBytes,
		})
	}

	var lastRT *apigen.BackupRestoreTestDto
	if rt != nil {
		lastRT = &apigen.BackupRestoreTestDto{
			ID:                  rt.ID,
			RunID:               rt.RunID,
			ItemKind:            rt.ItemKind,
			ItemName:            rt.ItemName,
			SnapshotID:          rt.SnapshotID,
			Status:              rt.Status,
			VerifiedTables:      rt.VerifiedTables,
			ExcludedTablesEmpty: rt.ExcludedTablesEmpty,
			Detail:              rt.Detail,
			TestedAt:            rt.TestedAt.UTC(),
		}
	}

	neverBackedUp := comp.BackedUp && !comp.NothingToBackUp && comp.LastSucceededAt == nil
	return apigen.GetComponentBackup200(apigen.BackupComponentDetail{
		ProjectSlug:          comp.ProjectSlug,
		Component:            comp.Component,
		RepositoryName:       comp.RepositoryName,
		ApplicationName:      comp.ApplicationName,
		EnvironmentName:      comp.EnvironmentName,
		Version:              comp.Version,
		CommitSha:            comp.CommitSha,
		Variant:              comp.Variant,
		Node:                 comp.Node,
		BackedUp:             comp.BackedUp,
		Source:               comp.Source,
		Reason:               comp.Reason,
		NothingToBackUp:      comp.NothingToBackUp,
		NeverBackedUp:        neverBackedUp,
		LatestReleaseDiffers: comp.LatestReleaseDiffers,
		LatestVersion:        comp.LatestVersion,
		DeclarationError:     comp.DeclarationError,
		DataBytes:            comp.DataBytes,
		BackupBytes:          comp.BackupBytes,
		RepoTotalBytes:       repoTotal,
		LastSucceededAt:      comp.LastSucceededAt,
		LastFailedAt:         comp.LastFailedAt,
		LastError:            comp.LastError,
		PlanUpdatedAt:        comp.PlanUpdatedAt.UTC(),
		Databases:            databases,
		Directories:          directories,
		RecentSnapshots:      recentSnaps,
		LastRestoreTest:      lastRT,
	}), nil
}

// RestoreComponentBackup restores one component's databases and files together from the
// same run:<runId> snapshot set (latest by default), recording the restore in op_run.
func (a *api) RestoreComponentBackup(ctx context.Context, call apigen.RestoreComponentBackupCall) (none apigen.RestoreComponentBackupAnswer, _ error) {
	body, err := call.Body(1 << 20)
	if err != nil {
		message := "could not read request body"
		if errors.As(err, new(*json.SyntaxError)) || errors.As(err, new(*json.UnmarshalTypeError)) || errors.As(err, new(*http.MaxBytesError)) {
			message = "invalid JSON request body"
		}
		return apigen.RestoreComponentBackup400(apigen.Message{Message: message}), nil
	}
	dryRun := body != nil && body.DryRun != nil && *body.DryRun
	var requestedRunID string
	if body != nil && body.RunID != nil && strings.TrimSpace(*body.RunID) != "" {
		parsed, err := uuid.Parse(strings.TrimSpace(*body.RunID))
		if err != nil {
			return apigen.RestoreComponentBackup400(apigen.Message{Message: "invalid runId: must be a UUID"}), nil
		}
		requestedRunID = parsed.String()
	}

	if a.d.BackupStore == nil {
		return apigen.RestoreComponentBackup404(apigen.Message{
			Message: fmt.Sprintf("no backup record for %s/%s", call.Slug(), call.Repo()),
		}), nil
	}
	comp, err := a.d.BackupStore.GetComponentByRepoOrName(ctx, call.Slug(), call.Repo())
	if err != nil {
		return none, err
	}
	if comp == nil {
		return apigen.RestoreComponentBackup404(apigen.Message{
			Message: fmt.Sprintf("no backup record for %s/%s", call.Slug(), call.Repo()),
		}), nil
	}

	snaps, err := a.d.BackupStore.ListActiveSnapshotsByComponent(ctx, comp.ProjectSlug, comp.Component, 500)
	if err != nil {
		return none, err
	}
	if len(snaps) == 0 {
		return apigen.RestoreComponentBackup404(apigen.Message{
			Message: fmt.Sprintf("no active backup snapshots found for %s/%s", comp.ProjectSlug, comp.Component),
		}), nil
	}

	sourceRunID := requestedRunID
	if sourceRunID == "" {
		sourceRunID = snaps[0].RunID
	}
	var dbSnaps, dirSnaps []store.BackupSnapshot
	for _, s := range snaps {
		if s.RunID != sourceRunID {
			continue
		}
		switch s.Kind {
		case backup.ItemKindDatabase:
			dbSnaps = append(dbSnaps, s)
		case backup.ItemKindDirectory:
			dirSnaps = append(dirSnaps, s)
		}
	}
	if len(dbSnaps) == 0 && len(dirSnaps) == 0 {
		return apigen.RestoreComponentBackup404(apigen.Message{
			Message: fmt.Sprintf("no active backup snapshots found for %s/%s in run %s", comp.ProjectSlug, comp.Component, sourceRunID),
		}), nil
	}

	items, err := a.d.BackupStore.ListItemsByComponent(ctx, comp.ProjectSlug, comp.Component)
	if err != nil {
		return none, err
	}
	hostPathByDir := make(map[string]string)
	nodeByDir := make(map[string]string)
	for _, it := range items {
		if it.Kind == backup.ItemKindDirectory {
			if it.HostPath != nil {
				hostPathByDir[it.Name] = *it.HostPath
			}
			nodeByDir[it.Name] = it.Node
		}
	}

	appName := strings.TrimSpace(comp.ApplicationName)
	envName := strings.TrimSpace(comp.EnvironmentName)
	if envName == "" {
		envName = "platform"
	}
	scalePoll := a.d.RestoreScalePoll
	if scalePoll <= 0 {
		scalePoll = time.Second
	}
	scaleWait := a.d.RestoreScaleWait
	if scaleWait <= 0 {
		scaleWait = 60 * time.Second
	}

	startedAt := time.Now().UTC()
	restoreSteps := []process.StepDefinition{
		{
			ID:     "scale.down",
			Name:   "Scale component service to 0",
			Target: peer.TargetDeployments,
		},
		{
			ID:        "restore.db",
			Name:      "Restore component databases",
			Target:    peer.TargetBackup,
			DependsOn: []string{"scale.down"},
		},
		{
			ID:        "restore.files",
			Name:      "Restore component directories",
			Target:    peer.TargetBackup,
			DependsOn: []string{"restore.db"},
		},
		{
			ID:        "scale.up",
			Name:      "Restore component service replicas",
			Target:    peer.TargetDeployments,
			DependsOn: []string{"restore.files"},
		},
	}

	restoreRunID := uuid.NewString()
	if a.d.RunStore != nil {
		id, err := a.d.RunStore.Open(ctx, backup.RestoreKind, process.TriggerManual, dryRun, restoreSteps, startedAt)
		if m, ok := refused(err, http.StatusConflict); ok {
			return apigen.RestoreComponentBackup409(m), nil
		}
		if err != nil {
			return none, err
		}
		restoreRunID = id
	}

	dbResults := make([]apigen.RestoredDatabaseItem, 0, len(dbSnaps))
	dirResults := make([]apigen.RestoredDirectoryItem, 0, len(dirSnaps))
	anyFailed := false
	scaleDownFailed := false
	prevReplicas := int32(1)
	var failureMsgs []string

	// Step 1: scale.down
	if a.d.RunStore != nil {
		_ = a.d.RunStore.StepRunning(ctx, restoreRunID, "scale.down", time.Now().UTC())
	}
	scaleDownStatus := process.StatusSucceeded
	scaleDownSum := fmt.Sprintf("dry run: would scale %s (%s) to 0", appName, envName)
	var scaleDownErr *string
	if !dryRun {
		if a.d.Peers == nil {
			msg := "peer client is not configured"
			scaleDownFailed = true
			anyFailed = true
			scaleDownStatus = process.StatusFailed
			scaleDownErr = &msg
			scaleDownSum = msg
			failureMsgs = append(failureMsgs, "scale.down: "+msg)
		} else if appName == "" {
			msg := "component has no applicationName to scale"
			scaleDownFailed = true
			anyFailed = true
			scaleDownStatus = process.StatusFailed
			scaleDownErr = &msg
			scaleDownSum = msg
			failureMsgs = append(failureMsgs, "scale.down: "+msg)
		} else {
			prev, err := a.scaleComponentDown(ctx, appName, envName, scalePoll, scaleWait)
			if err != nil {
				msg := err.Error()
				scaleDownFailed = true
				anyFailed = true
				scaleDownStatus = process.StatusFailed
				scaleDownErr = &msg
				scaleDownSum = msg
				failureMsgs = append(failureMsgs, "scale.down: "+msg)
			} else {
				prevReplicas = prev
				scaleDownSum = fmt.Sprintf("scaled %s (%s) to 0 (previous replicas: %d)", appName, envName, prevReplicas)
			}
		}
	}
	if a.d.RunStore != nil {
		_ = a.d.RunStore.StepFinished(ctx, restoreRunID, "scale.down", process.StepResult{
			Status:  scaleDownStatus,
			Summary: &scaleDownSum,
			Error:   scaleDownErr,
		}, time.Now().UTC())
	}

	// Step 2: restore.db
	if a.d.RunStore != nil {
		_ = a.d.RunStore.StepRunning(ctx, restoreRunID, "restore.db", time.Now().UTC())
	}
	dbStepStatus := process.StatusSucceeded
	var dbStepErr *string
	if scaleDownFailed {
		dbStepStatus = process.StatusSkipped
		msg := "skipped because scale.down failed"
		dbStepErr = &msg
	} else if len(dbSnaps) == 0 {
		dbStepStatus = process.StatusSkipped
		msg := "no database snapshots in run"
		dbStepErr = &msg
	} else if dryRun {
		for _, s := range dbSnaps {
			dbResults = append(dbResults, apigen.RestoredDatabaseItem{
				Database:   s.ItemName,
				SnapshotID: s.SnapshotID,
				Status:     string(process.StatusSucceeded),
				Detail:     fmt.Sprintf("dry run: would restore database %s from snapshot %s", s.ItemName, s.SnapshotID),
			})
		}
	} else {
		var dbErrs []string
		dbNames := make([]string, 0, len(dbSnaps))
		for _, s := range dbSnaps {
			dbNames = append(dbNames, s.ItemName)
		}
		if a.d.BackupRunner == nil {
			msg := "backup runner is not configured"
			anyFailed = true
			for _, s := range dbSnaps {
				dbErrs = append(dbErrs, s.ItemName+": "+msg)
				dbResults = append(dbResults, apigen.RestoredDatabaseItem{
					Database:   s.ItemName,
					SnapshotID: s.SnapshotID,
					Status:     string(process.StatusFailed),
					Detail:     msg,
				})
			}
		} else if a.d.Peers == nil {
			msg := "peer client is not configured"
			anyFailed = true
			for _, s := range dbSnaps {
				dbErrs = append(dbErrs, s.ItemName+": "+msg)
				dbResults = append(dbResults, apigen.RestoredDatabaseItem{
					Database:   s.ItemName,
					SnapshotID: s.SnapshotID,
					Status:     string(process.StatusFailed),
					Detail:     msg,
				})
			}
		} else {
			grant, _, err := backup.RequestRestoreDatabaseAccess(ctx, a.d.Peers, envName, dbNames, 1800)
			if err != nil {
				msg := err.Error()
				anyFailed = true
				for _, s := range dbSnaps {
					dbErrs = append(dbErrs, s.ItemName+": "+msg)
					dbResults = append(dbResults, apigen.RestoredDatabaseItem{
						Database:   s.ItemName,
						SnapshotID: s.SnapshotID,
						Status:     string(process.StatusFailed),
						Detail:     msg,
					})
				}
			} else {
				grantRevoked := false
				revokeGrant := func() {
					if grantRevoked {
						return
					}
					grantRevoked = true
					revokeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
					defer cancel()
					_, _ = backup.RevokeDatabaseAccess(revokeCtx, a.d.Peers, grant.GrantID, grant.EnvironmentName)
				}
				defer revokeGrant()

				for _, s := range dbSnaps {
					dsn := backup.BuildPostgresDSN(grant.Host, grant.Port, grant.RoleName, grant.Password, s.ItemName)
					res, err := a.d.BackupRunner.RestoreDatabase(ctx, backup.RestoreLiveDBRequest{
						SnapshotID:  s.SnapshotID,
						ProjectSlug: comp.ProjectSlug,
						Component:   comp.Component,
						Database:    s.ItemName,
						Filename:    backup.StdinFilename(comp.Component, s.ItemName),
						PostgresDSN: dsn,
					})
					if err != nil {
						msg := strings.ReplaceAll(err.Error(), grant.Password, "***")
						anyFailed = true
						dbErrs = append(dbErrs, s.ItemName+": "+msg)
						dbResults = append(dbResults, apigen.RestoredDatabaseItem{
							Database:   s.ItemName,
							SnapshotID: s.SnapshotID,
							Status:     string(process.StatusFailed),
							Detail:     msg,
						})
						continue
					}
					dbResults = append(dbResults, apigen.RestoredDatabaseItem{
						Database:   s.ItemName,
						SnapshotID: s.SnapshotID,
						Status:     string(process.StatusSucceeded),
						Detail:     res.Detail,
					})
				}
				revokeGrant()
			}
		}
		if len(dbErrs) > 0 {
			dbStepStatus = process.StatusFailed
			joined := strings.Join(dbErrs, "; ")
			dbStepErr = &joined
			failureMsgs = append(failureMsgs, joined)
		}
	}
	if a.d.RunStore != nil {
		raw, _ := json.Marshal(dbResults)
		bodyStr := string(raw)
		sum := fmt.Sprintf("databases: %d processed (%s)", len(dbResults), dbStepStatus)
		_ = a.d.RunStore.StepFinished(ctx, restoreRunID, "restore.db", process.StepResult{
			Status:  dbStepStatus,
			Answer:  &peer.Answer{Body: &bodyStr, RawJSON: raw},
			Summary: &sum,
			Error:   dbStepErr,
		}, time.Now().UTC())
	}

	// Step 3: restore.files
	if a.d.RunStore != nil {
		_ = a.d.RunStore.StepRunning(ctx, restoreRunID, "restore.files", time.Now().UTC())
	}
	dirStepStatus := process.StatusSucceeded
	var dirStepErr *string
	if scaleDownFailed {
		dirStepStatus = process.StatusSkipped
		msg := "skipped because scale.down failed"
		dirStepErr = &msg
	} else if anyFailed {
		dirStepStatus = process.StatusSkipped
		msg := "skipped because restore.db failed"
		dirStepErr = &msg
	} else if len(dirSnaps) == 0 {
		dirStepStatus = process.StatusSkipped
		msg := "no directory snapshots in run"
		dirStepErr = &msg
	} else {
		var dirErrs []string
		for _, s := range dirSnaps {
			hostPath := hostPathByDir[s.ItemName]
			if dryRun {
				dirResults = append(dirResults, apigen.RestoredDirectoryItem{
					Name:       s.ItemName,
					HostPath:   hostPath,
					SnapshotID: s.SnapshotID,
					Status:     string(process.StatusSucceeded),
					Detail:     fmt.Sprintf("dry run: would restore directory %s (%s) from snapshot %s", s.ItemName, hostPath, s.SnapshotID),
				})
				continue
			}
			if a.d.BackupRunner == nil {
				msg := "backup runner is not configured"
				anyFailed = true
				dirErrs = append(dirErrs, s.ItemName+": "+msg)
				dirResults = append(dirResults, apigen.RestoredDirectoryItem{
					Name:       s.ItemName,
					HostPath:   hostPath,
					SnapshotID: s.SnapshotID,
					Status:     string(process.StatusFailed),
					Detail:     msg,
				})
				continue
			}
			dirNode := strings.TrimSpace(nodeByDir[s.ItemName])
			if dirNode == "" {
				dirNode = strings.TrimSpace(comp.Node)
			}
			res, err := a.d.BackupRunner.RestoreDirectory(ctx, backup.RestoreLiveDirRequest{
				SnapshotID:  s.SnapshotID,
				ProjectSlug: comp.ProjectSlug,
				Component:   comp.Component,
				DirName:     s.ItemName,
				HostPath:    hostPath,
				Node:        dirNode,
			})
			if err != nil {
				msg := err.Error()
				anyFailed = true
				dirErrs = append(dirErrs, s.ItemName+": "+msg)
				dirResults = append(dirResults, apigen.RestoredDirectoryItem{
					Name:       s.ItemName,
					HostPath:   hostPath,
					SnapshotID: s.SnapshotID,
					Status:     string(process.StatusFailed),
					Detail:     msg,
				})
				continue
			}
			dirResults = append(dirResults, apigen.RestoredDirectoryItem{
				Name:       s.ItemName,
				HostPath:   hostPath,
				SnapshotID: s.SnapshotID,
				Status:     string(process.StatusSucceeded),
				Detail:     res.Detail,
			})
		}
		if len(dirErrs) > 0 {
			dirStepStatus = process.StatusFailed
			joined := strings.Join(dirErrs, "; ")
			dirStepErr = &joined
			failureMsgs = append(failureMsgs, joined)
		}
	}
	if a.d.RunStore != nil {
		raw, _ := json.Marshal(dirResults)
		bodyStr := string(raw)
		sum := fmt.Sprintf("directories: %d processed (%s)", len(dirResults), dirStepStatus)
		_ = a.d.RunStore.StepFinished(ctx, restoreRunID, "restore.files", process.StepResult{
			Status:  dirStepStatus,
			Answer:  &peer.Answer{Body: &bodyStr, RawJSON: raw},
			Summary: &sum,
			Error:   dirStepErr,
		}, time.Now().UTC())
	}

	// Step 4: scale.up
	if a.d.RunStore != nil {
		_ = a.d.RunStore.StepRunning(ctx, restoreRunID, "scale.up", time.Now().UTC())
	}
	scaleUpStatus := process.StatusSucceeded
	scaleUpSum := fmt.Sprintf("dry run: would scale %s (%s) back to previous replicas", appName, envName)
	var scaleUpErr *string
	if !dryRun {
		switch {
		case scaleDownFailed:
			scaleUpStatus = process.StatusSkipped
			msg := "skipped because scale.down failed"
			scaleUpErr = &msg
			scaleUpSum = msg
		case anyFailed:
			scaleUpStatus = process.StatusSkipped
			msg := fmt.Sprintf("skipped: leaving %s (%s) scaled to 0 because restore failed", appName, envName)
			scaleUpErr = &msg
			scaleUpSum = msg
		case prevReplicas <= 0:
			scaleUpStatus = process.StatusSkipped
			msg := fmt.Sprintf("%s (%s) was already scaled to 0 before restore", appName, envName)
			scaleUpErr = &msg
			scaleUpSum = msg
		default:
			if _, _, err := backup.ScaleApplication(ctx, a.d.Peers, appName, envName, prevReplicas); err != nil {
				msg := err.Error()
				anyFailed = true
				scaleUpStatus = process.StatusFailed
				scaleUpErr = &msg
				scaleUpSum = msg
				failureMsgs = append(failureMsgs, "scale.up: "+msg)
			} else {
				scaleUpSum = fmt.Sprintf("scaled %s (%s) back to %d replica(s)", appName, envName, prevReplicas)
			}
		}
	}
	if a.d.RunStore != nil {
		_ = a.d.RunStore.StepFinished(ctx, restoreRunID, "scale.up", process.StepResult{
			Status:  scaleUpStatus,
			Summary: &scaleUpSum,
			Error:   scaleUpErr,
		}, time.Now().UTC())
	}

	runStatus := process.StatusSucceeded
	summary := fmt.Sprintf("restored %s/%s from run %s (%d database(s), %d director(ies))",
		comp.ProjectSlug, comp.Component, sourceRunID, len(dbResults), len(dirResults))
	if dryRun {
		summary = fmt.Sprintf("dry run: would restore %s/%s from run %s (%d database(s), %d director(ies))",
			comp.ProjectSlug, comp.Component, sourceRunID, len(dbResults), len(dirResults))
	}
	if anyFailed {
		runStatus = process.StatusFailed
		summary = fmt.Sprintf("restore of %s/%s from run %s failed: %s",
			comp.ProjectSlug, comp.Component, sourceRunID, strings.Join(failureMsgs, "; "))
	}
	if a.d.RunStore != nil {
		_ = a.d.RunStore.Close(ctx, restoreRunID, runStatus, summary, time.Now().UTC())
	}

	return apigen.RestoreComponentBackup200(apigen.RestoreComponentBackupResponse{
		RestoreRunID:   restoreRunID,
		SourceRunID:    sourceRunID,
		ProjectSlug:    comp.ProjectSlug,
		Component:      comp.Component,
		RepositoryName: comp.RepositoryName,
		DryRun:         dryRun,
		Status:         string(runStatus),
		Databases:      dbResults,
		Directories:    dirResults,
		Summary:        summary,
	}), nil
}

// scaleComponentDown records the component's current replica count (0 if already SCALED_TO_ZERO,
// else 1), requests scale to 0 via qits-deployments, and polls listDeployments until the
// deployment reaches SCALED_TO_ZERO so no live tasks remain before restoring databases or files.
func (a *api) scaleComponentDown(ctx context.Context, appName, envName string, pollInterval, maxWait time.Duration) (int32, error) {
	prevReplicas := int32(1)
	deps, _, err := backup.ListDeployments(ctx, a.d.Peers, envName)
	if err != nil {
		return 0, err
	}
	for _, d := range deps {
		if d.ApplicationName == appName {
			if d.Status == "SCALED_TO_ZERO" {
				prevReplicas = 0
			}
			break
		}
	}

	scaleResp, _, err := backup.ScaleApplication(ctx, a.d.Peers, appName, envName, 0)
	if err != nil {
		return 0, err
	}

	deadline := time.Now().Add(maxWait)
	for {
		cur, _, err := backup.ListDeployments(ctx, a.d.Peers, envName)
		if err != nil {
			return 0, fmt.Errorf("confirm scale to 0 for %s: %w", appName, err)
		}
		if deploymentScaledToZero(cur, appName, scaleResp.DeploymentID) {
			return prevReplicas, nil
		}
		if time.Now().After(deadline) {
			return 0, fmt.Errorf("timed out waiting for %s (%s) to reach SCALED_TO_ZERO", appName, envName)
		}
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-time.After(pollInterval):
		}
	}
}

func deploymentScaledToZero(deps []backup.DeploymentRecord, appName, deploymentID string) bool {
	if deploymentID != "" {
		for _, d := range deps {
			if d.ID == deploymentID {
				return d.Status == "SCALED_TO_ZERO"
			}
		}
	}
	for _, d := range deps {
		if d.ApplicationName == appName {
			return d.Status == "SCALED_TO_ZERO"
		}
	}
	return false
}
