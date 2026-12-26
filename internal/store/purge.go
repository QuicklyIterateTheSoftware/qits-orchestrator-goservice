package store

import (
	"context"
	"fmt"
	"time"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
)

// One batch is one transaction. A run has some 25 steps, and a step's bodies are up to a few MB.
const (
	purgeStepsPerBatch = 50
	purgeRunsPerBatch  = 20
)

// Purged counts what a purge deleted.
type Purged struct {
	Bodies int64 // steps that lost their request and response body
	Runs   int64 // runs deleted with their steps
}

// Purge deletes what is older than keep says, by the time a run started: the bodies of its steps
// first, later the run and its steps. It never touches a RUNNING run, and deletes neither one of the
// newest runs of a kind nor an interrupted run that is still to be run again. While another instance
// purges it stops, with what it deleted so far; so it does on an error.
func (s *RunStore) Purge(ctx context.Context, keep config.KeepConfig, now time.Time) (Purged, error) {
	var done Purged
	if err := keep.Validate(); err != nil {
		return done, err
	}
	for {
		n, more, err := s.purgeBatch(ctx, purgeStepsPerBatch, func(q *Queries) (int64, error) {
			return q.PurgeBodies(ctx, PurgeBodiesParams{Before: now.Add(-keep.BodiesFor), Batch: purgeStepsPerBatch})
		})
		done.Bodies += n
		if err != nil {
			return done, fmt.Errorf("purge bodies: %w", err)
		}
		if !more {
			break
		}
	}
	for {
		n, more, err := s.purgeBatch(ctx, purgeRunsPerBatch, func(q *Queries) (int64, error) {
			// Oldest first: a run that made up for an interrupted one must not go before it, or the
			// interrupted one would be run again.
			ids, err := q.FindRunsToPurge(ctx, FindRunsToPurgeParams{
				KeepNewest: int64(keep.NewestRuns), Before: now.Add(-keep.RunsFor), Batch: purgeRunsPerBatch,
			})
			if err != nil || len(ids) == 0 {
				return 0, err
			}
			if err := q.DeleteStepsOfRuns(ctx, ids); err != nil {
				return 0, err
			}
			return q.DeleteRuns(ctx, ids)
		})
		done.Runs += n
		if err != nil {
			return done, fmt.Errorf("purge runs: %w", err)
		}
		if !more {
			return done, nil
		}
	}
}

// purgeBatch runs one batch in a transaction of its own. more is false once a batch was not full, or
// when another instance holds the purge lock.
func (s *RunStore) purgeBatch(ctx context.Context, size int64, batch func(*Queries) (int64, error)) (n int64, more bool, err error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, false, err
	}
	// A dead ctx must not keep the transaction, and with it the lock, open.
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	q := s.q.WithTx(tx)
	mine, err := q.TryLockPurge(ctx)
	if err != nil || !mine {
		return 0, false, err
	}
	if n, err = batch(q); err != nil {
		return 0, false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, false, err
	}
	return n, n >= size, nil
}
