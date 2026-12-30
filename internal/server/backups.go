package server

import (
	"context"
	"fmt"
	"time"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/apigen"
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
		Repository:         a.d.BackupRepository,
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
			resp.Repository = stats.Repository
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
