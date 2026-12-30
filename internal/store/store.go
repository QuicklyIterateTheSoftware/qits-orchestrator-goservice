package store

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
)

// RunStore is the sole writer and reader of op_run and op_step.
type RunStore struct {
	pool         *db.Pool
	q            *Queries
	abandonAfter time.Duration
	log          *slog.Logger
}

// NewRunStore creates a RunStore backed by pool.
func NewRunStore(pool *db.Pool, abandonAfter time.Duration, log *slog.Logger) *RunStore {
	if abandonAfter <= 0 {
		abandonAfter = 3 * time.Hour
	}
	if log == nil {
		log = slog.Default()
	}
	return &RunStore{
		pool:         pool,
		q:            New(pool.Pool),
		abandonAfter: abandonAfter,
		log:          log,
	}
}

// Open atomically checks for an active run of kind (abandoning any older than
// abandonAfter), inserts the new RUNNING op_run row and all PENDING op_step rows,
// and returns the new run UUID.
func (s *RunStore) Open(
	ctx context.Context,
	kind string,
	trigger process.RunTrigger,
	dryRun bool,
	steps []process.StepDefinition,
	now time.Time,
) (string, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return "", fmt.Errorf("begin open %s run: %w", kind, err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// Serialize concurrent Open calls for the same process kind.
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtext($1))", "op_run:"+kind); err != nil {
		return "", fmt.Errorf("lock open %s run: %w", kind, err)
	}

	qtx := s.q.WithTx(tx)
	active, err := qtx.FindActiveRunByKind(ctx, kind)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return "", fmt.Errorf("check active %s run: %w", kind, err)
	}
	if err == nil {
		cutoff := now.Add(-s.abandonAfter)
		if !active.StartedAt.Before(cutoff) {
			return "", process.RunAlreadyActiveError(kind, active.ID)
		}
		reason := fmt.Sprintf("abandoned: still RUNNING after %s; the process that ran it is gone", config.FormatISODuration(s.abandonAfter))
		if err := qtx.AbandonRunningSteps(ctx, AbandonRunningStepsParams{RunID: active.ID, Error: &reason}); err != nil {
			return "", fmt.Errorf("abandon running steps of %s: %w", active.ID, err)
		}
		if err := qtx.AbandonPendingSteps(ctx, AbandonPendingStepsParams{RunID: active.ID, Error: &reason}); err != nil {
			return "", fmt.Errorf("abandon pending steps of %s: %w", active.ID, err)
		}
		if err := qtx.AbandonRun(ctx, AbandonRunParams{ID: active.ID, Summary: &reason}); err != nil {
			return "", fmt.Errorf("abandon run %s: %w", active.ID, err)
		}
		s.log.Warn("abandoned stale RUNNING run", "kind", active.Kind, "runId", active.ID, "startedAt", active.StartedAt, "reason", reason)
	}

	runID := newUUIDv7()
	if err := qtx.InsertRun(ctx, InsertRunParams{
		ID:        runID,
		Kind:      kind,
		Trigger:   string(trigger),
		DryRun:    dryRun,
		Status:    string(process.StatusRunning),
		StartedAt: now.UTC(),
	}); err != nil {
		return "", fmt.Errorf("insert %s run: %w", kind, err)
	}

	for seq, step := range steps {
		var deps *string
		if len(step.DependsOn) > 0 {
			joined := strings.Join(step.DependsOn, ",")
			deps = &joined
		}
		if err := qtx.InsertStep(ctx, InsertStepParams{
			ID:        newUUIDv7(),
			RunID:     runID,
			Seq:       int32(seq),
			StepID:    step.ID,
			Name:      step.Name,
			Target:    step.Target,
			DependsOn: deps,
			Status:    string(process.StatusPending),
		}); err != nil {
			return "", fmt.Errorf("insert step %s of run %s: %w", step.ID, runID, err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return "", fmt.Errorf("commit open %s run: %w", kind, err)
	}
	return runID, nil
}

// StepRunning marks one step RUNNING with startedAt.
func (s *RunStore) StepRunning(ctx context.Context, runID, stepID string, startedAt time.Time) error {
	t := startedAt.UTC()
	rows, err := s.q.MarkStepRunning(ctx, MarkStepRunningParams{
		RunID:     runID,
		StepID:    stepID,
		StartedAt: &t,
	})
	if err != nil {
		return fmt.Errorf("mark step %s running: %w", stepID, err)
	}
	if rows == 0 {
		return fmt.Errorf("run %s has no step '%s'", runID, stepID)
	}
	return nil
}

// StepFinished writes one step's terminal status, request, response, error, and summary.
func (s *RunStore) StepFinished(ctx context.Context, runID, stepID string, result process.StepResult, finishedAt time.Time) error {
	t := finishedAt.UTC()
	params := MarkStepFinishedParams{
		RunID:      runID,
		StepID:     stepID,
		Status:     string(result.Status),
		FinishedAt: &t,
		Summary:    result.Summary,
		Error:      result.Error,
	}
	if result.Call != nil {
		m := result.Call.Method
		u := result.Call.URL
		params.RequestMethod = &m
		params.RequestUrl = &u
		params.RequestBody = result.Call.Body
	}
	if result.Answer != nil {
		if result.Answer.HTTPStatus != nil {
			st := int32(*result.Answer.HTTPStatus)
			params.HttpStatus = &st
		}
		params.ResponseBody = result.Answer.Body
	}
	rows, err := s.q.MarkStepFinished(ctx, params)
	if err != nil {
		return fmt.Errorf("mark step %s finished: %w", stepID, err)
	}
	if rows == 0 {
		return fmt.Errorf("run %s has no step '%s'", runID, stepID)
	}
	return nil
}

// Close marks a run SUCCEEDED, FAILED or INTERRUPTED with summary and finishedAt.
func (s *RunStore) Close(ctx context.Context, runID string, status process.RunStatus, summary string, finishedAt time.Time) error {
	t := finishedAt.UTC()
	sum := summary
	return s.q.CloseRun(ctx, CloseRunParams{
		ID:         runID,
		Status:     string(status),
		Summary:    &sum,
		FinishedAt: &t,
	})
}

// GetRun returns one run by id, or (nil, nil) if absent.
func (s *RunStore) GetRun(ctx context.Context, id string) (*OpRun, error) {
	row, err := s.q.GetRun(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &row, nil
}

// ListRuns returns the newest runs of kind up to limit.
func (s *RunStore) ListRuns(ctx context.Context, kind string, limit int) ([]OpRun, error) {
	rows, err := s.q.ListRunsByKind(ctx, ListRunsByKindParams{
		Kind:  kind,
		Limit: int32(limit),
	})
	if err != nil {
		return nil, err
	}
	return rows, nil
}

// ListSteps returns one run's steps ordered by seq.
func (s *RunStore) ListSteps(ctx context.Context, runID string) ([]OpStep, error) {
	return s.q.ListStepsByRun(ctx, runID)
}

// GetStep returns one step of runID by stepID, or (nil, nil) if absent.
func (s *RunStore) GetStep(ctx context.Context, runID, stepID string) (*OpStep, error) {
	row, err := s.q.GetStepByRunAndStepID(ctx, GetStepByRunAndStepIDParams{
		RunID:  runID,
		StepID: stepID,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &row, nil
}

// ActiveRun returns the active RUNNING row of kind if any.
func (s *RunStore) ActiveRun(ctx context.Context, kind string) (*OpRun, error) {
	row, err := s.q.FindActiveRunByKind(ctx, kind)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &row, nil
}

// InterruptedRun returns the newest run of kind that a shutdown cut short and that nothing has made
// up for yet: no run of the kind, equally dry or not, was started after it. Opening that run is
// what settles it, so no second process runs it again.
func (s *RunStore) InterruptedRun(ctx context.Context, kind string) (*OpRun, error) {
	row, err := s.q.FindInterruptedRunByKind(ctx, kind)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &row, nil
}

// LatestFinishedNonDryRun returns the newest finished (SUCCEEDED or FAILED) non-dry run of kind.
func (s *RunStore) LatestFinishedNonDryRun(ctx context.Context, kind string) (*OpRun, error) {
	row, err := s.q.LatestFinishedNonDryRunByKind(ctx, kind)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &row, nil
}

// LatestSucceededNonDryRun returns the newest SUCCEEDED non-dry run of kind.
func (s *RunStore) LatestSucceededNonDryRun(ctx context.Context, kind string) (*OpRun, error) {
	row, err := s.q.LatestSucceededNonDryRunByKind(ctx, kind)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &row, nil
}

// ForgetRuns deletes all runs and steps of kind (used by provider state setup in tests).
func (s *RunStore) ForgetRuns(ctx context.Context, kind string) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	qtx := s.q.WithTx(tx)
	if err := qtx.DeleteStepsByRunKind(ctx, kind); err != nil {
		return err
	}
	if err := qtx.DeleteRunsByKind(ctx, kind); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func newUUIDv7() string {
	id, err := uuid.NewV7()
	if err != nil {
		return uuid.NewString()
	}
	return id.String()
}
