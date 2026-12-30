package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-integrations-golib/db"
)

// BackupExcludedTable is the JSON payload stored inside backup_item.excluded_tables.
type BackupExcludedTable struct {
	Schema    string `json:"schema"`
	Table     string `json:"table"`
	Reason    string `json:"reason"`
	SizeBytes int64  `json:"sizeBytes"`
}

// BackupStore manages persisted backup plans, item sizes/outcomes, snapshot
// retention records, repository totals, and weekly restore-test outcomes.
type BackupStore struct {
	pool *db.Pool
	q    *Queries
}

// NewBackupStore creates a BackupStore backed by pool.
func NewBackupStore(pool *db.Pool) *BackupStore {
	return &BackupStore{pool: pool, q: New(pool.Pool)}
}

// PlanComponent is one component with its items to persist from a backup plan.
type PlanComponent struct {
	Component UpsertBackupComponentParams
	Items     []UpsertBackupItemParams
}

// SyncPlan upserts all components and items from a resolved backup plan and
// removes components/items no longer present in the plan.
func (s *BackupStore) SyncPlan(ctx context.Context, components []PlanComponent, planUpdatedAt time.Time) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin sync backup plan: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	qtx := s.q.WithTx(tx)

	for _, c := range components {
		c.Component.PlanUpdatedAt = planUpdatedAt.UTC()
		if err := qtx.UpsertBackupComponent(ctx, c.Component); err != nil {
			return fmt.Errorf("upsert backup component %s/%s: %w", c.Component.ProjectSlug, c.Component.Component, err)
		}
		keepKeys := make([]string, 0, len(c.Items))
		for _, item := range c.Items {
			if len(item.ExcludedTables) == 0 {
				item.ExcludedTables = []byte("[]")
			}
			if err := qtx.UpsertBackupItem(ctx, item); err != nil {
				return fmt.Errorf("upsert backup item %s/%s/%s:%s: %w", item.ProjectSlug, item.Component, item.Kind, item.Name, err)
			}
			keepKeys = append(keepKeys, item.Kind+":"+item.Name)
		}
		if err := qtx.DeleteRemovedBackupItems(ctx, DeleteRemovedBackupItemsParams{
			ProjectSlug: c.Component.ProjectSlug,
			Component:   c.Component.Component,
			KeepKeys:    keepKeys,
		}); err != nil {
			return fmt.Errorf("delete removed backup items %s/%s: %w", c.Component.ProjectSlug, c.Component.Component, err)
		}
	}

	if err := qtx.DeleteStaleBackupComponents(ctx, planUpdatedAt.UTC()); err != nil {
		return fmt.Errorf("delete stale backup components: %w", err)
	}
	if err := qtx.RecomputeBackupComponentTotals(ctx); err != nil {
		return fmt.Errorf("recompute backup component totals: %w", err)
	}
	return tx.Commit(ctx)
}

// UpdateItemDataSize records measured data bytes and excluded-table sizes for an item.
func (s *BackupStore) UpdateItemDataSize(ctx context.Context, projectSlug, component, kind, name string, dataBytes int64, excluded []BackupExcludedTable) error {
	raw, err := json.Marshal(excluded)
	if err != nil {
		return err
	}
	if len(excluded) == 0 {
		raw = []byte("[]")
	}
	if err := s.q.UpdateBackupItemDataSize(ctx, UpdateBackupItemDataSizeParams{
		ProjectSlug:    projectSlug,
		Component:      component,
		Kind:           kind,
		Name:           name,
		DataBytes:      dataBytes,
		ExcludedTables: raw,
	}); err != nil {
		return err
	}
	return s.q.RecomputeBackupComponentTotals(ctx)
}

// RecordItemOutcome records success or failure of backing up one item.
func (s *BackupStore) RecordItemOutcome(ctx context.Context, projectSlug, component, kind, name string, succeeded bool, at time.Time, lastErr *string) error {
	return s.q.UpdateBackupItemOutcome(ctx, UpdateBackupItemOutcomeParams{
		ProjectSlug: projectSlug,
		Component:   component,
		Kind:        kind,
		Name:        name,
		Succeeded:   succeeded,
		At:          at.UTC(),
		LastError:   lastErr,
	})
}

// RecordComponentOutcome records success or failure of backing up a component.
func (s *BackupStore) RecordComponentOutcome(ctx context.Context, projectSlug, component string, succeeded bool, at time.Time, lastErr *string) error {
	return s.q.UpdateBackupComponentOutcome(ctx, UpdateBackupComponentOutcomeParams{
		ProjectSlug: projectSlug,
		Component:   component,
		Succeeded:   succeeded,
		At:          at.UTC(),
		LastError:   lastErr,
	})
}

// UpdateItemStats records measured backup bytes and snapshot count for one item.
func (s *BackupStore) UpdateItemStats(ctx context.Context, projectSlug, component, kind, name string, backupBytes int64, snapshotCount int32) error {
	return s.q.UpdateBackupItemStats(ctx, UpdateBackupItemStatsParams{
		ProjectSlug:   projectSlug,
		Component:     component,
		Kind:          kind,
		Name:          name,
		BackupBytes:   backupBytes,
		SnapshotCount: snapshotCount,
	})
}

// RecomputeTotals refreshes backup_component.data_bytes and backup_bytes from backup_item.
func (s *BackupStore) RecomputeTotals(ctx context.Context) error {
	return s.q.RecomputeBackupComponentTotals(ctx)
}

// RecordSnapshot inserts or updates a restic snapshot record.
func (s *BackupStore) RecordSnapshot(ctx context.Context, p InsertBackupSnapshotParams) error {
	p.CreatedAt = p.CreatedAt.UTC()
	p.RetainUntil = p.RetainUntil.UTC()
	return s.q.InsertBackupSnapshot(ctx, p)
}

// ListActiveSnapshots returns all non-deleted snapshots newest first.
func (s *BackupStore) ListActiveSnapshots(ctx context.Context) ([]BackupSnapshot, error) {
	return s.q.ListActiveBackupSnapshots(ctx)
}

// ListActiveSnapshotsByComponent returns active snapshots for one component newest first.
func (s *BackupStore) ListActiveSnapshotsByComponent(ctx context.Context, projectSlug, component string, limit int32) ([]BackupSnapshot, error) {
	return s.q.ListActiveBackupSnapshotsByComponent(ctx, ListActiveBackupSnapshotsByComponentParams{
		ProjectSlug: projectSlug,
		Component:   component,
		Limit:       limit,
	})
}

// MarkSnapshotsDeleted marks forgotten snapshots as deleted.
func (s *BackupStore) MarkSnapshotsDeleted(ctx context.Context, ids []string, at time.Time) error {
	if len(ids) == 0 {
		return nil
	}
	return s.q.MarkBackupSnapshotsDeleted(ctx, MarkBackupSnapshotsDeletedParams{
		SnapshotIds: ids,
		DeletedAt:   at.UTC(),
	})
}

// UpsertRepoStats persists the latest shared-once repository stats.
func (s *BackupStore) UpsertRepoStats(ctx context.Context, repository string, totalBytes int64, snapshotCount int32, measuredAt time.Time) error {
	return s.q.UpsertBackupRepoStats(ctx, UpsertBackupRepoStatsParams{
		Repository:    repository,
		TotalBytes:    totalBytes,
		SnapshotCount: snapshotCount,
		MeasuredAt:    measuredAt.UTC(),
	})
}

// RepoStats returns the latest shared-once repository stats, or nil if never measured.
func (s *BackupStore) RepoStats(ctx context.Context) (*BackupRepoStat, error) {
	row, err := s.q.GetBackupRepoStats(ctx)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &row, nil
}

// RecordRestoreTest inserts a weekly restore-test outcome.
func (s *BackupStore) RecordRestoreTest(ctx context.Context, p InsertBackupRestoreTestParams) error {
	if p.ID == "" {
		p.ID = newUUIDv7()
	}
	p.TestedAt = p.TestedAt.UTC()
	return s.q.InsertBackupRestoreTest(ctx, p)
}

// LatestRestoreTestByComponent returns the newest restore-test outcome for a component, or nil.
func (s *BackupStore) LatestRestoreTestByComponent(ctx context.Context, projectSlug, component string) (*BackupRestoreTest, error) {
	row, err := s.q.GetLatestBackupRestoreTestByComponent(ctx, GetLatestBackupRestoreTestByComponentParams{
		ProjectSlug: projectSlug,
		Component:   component,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &row, nil
}

// ListComponents returns all persisted backup components sorted largest-first.
func (s *BackupStore) ListComponents(ctx context.Context) ([]BackupComponent, error) {
	return s.q.ListBackupComponents(ctx)
}

// GetComponentByRepoOrName resolves a component by project slug and either component name or repository name.
func (s *BackupStore) GetComponentByRepoOrName(ctx context.Context, projectSlug, repoOrComponent string) (*BackupComponent, error) {
	row, err := s.q.GetBackupComponentByRepoOrName(ctx, GetBackupComponentByRepoOrNameParams{
		ProjectSlug: projectSlug,
		Component:   repoOrComponent,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &row, nil
}

// ListAllItems returns all backup items across all components.
func (s *BackupStore) ListAllItems(ctx context.Context) ([]BackupItem, error) {
	return s.q.ListAllBackupItems(ctx)
}

// ListItemsByComponent returns all backup items for one component.
func (s *BackupStore) ListItemsByComponent(ctx context.Context, projectSlug, component string) ([]BackupItem, error) {
	return s.q.ListBackupItemsByComponent(ctx, ListBackupItemsByComponentParams{
		ProjectSlug: projectSlug,
		Component:   component,
	})
}

// DecodeExcludedTables parses the jsonb excluded_tables column into a slice.
func DecodeExcludedTables(raw []byte) []BackupExcludedTable {
	if len(raw) == 0 {
		return []BackupExcludedTable{}
	}
	var out []BackupExcludedTable
	if err := json.Unmarshal(raw, &out); err != nil || out == nil {
		return []BackupExcludedTable{}
	}
	return out
}
