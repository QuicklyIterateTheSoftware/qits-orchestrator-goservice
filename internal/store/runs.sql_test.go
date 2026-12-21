package store_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/store"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/testkit"
)

// TestQueriesRoundTrip calls every generated query once against a migrated
// database and checks what each wrote is what the reads return.
func TestQueriesRoundTrip(t *testing.T) {
	ctx := context.Background()
	pool := testkit.OpenDB(t)
	q := store.New(pool.Pool)

	started := time.Date(2026, 3, 1, 4, 0, 0, 0, time.UTC)
	older := store.InsertRunParams{
		ID: store.NewUUIDv7(), Kind: "gc", Trigger: "scheduled", DryRun: false,
		Status: "SUCCEEDED", StartedAt: started.Add(-time.Hour),
		FinishedAt: ptr(started.Add(-30 * time.Minute)), Summary: ptr("swept"),
	}
	newer := store.InsertRunParams{
		ID: store.NewUUIDv7(), Kind: "gc", Trigger: "manual", DryRun: true,
		Status: "RUNNING", StartedAt: started,
	}
	other := store.InsertRunParams{
		ID: store.NewUUIDv7(), Kind: "scan", Trigger: "event", Status: "RUNNING", StartedAt: started,
	}
	for _, p := range []store.InsertRunParams{older, newer, other} {
		if err := q.InsertRun(ctx, p); err != nil {
			t.Fatalf("InsertRun %s: %v", p.ID, err)
		}
	}

	stepAt := started.Add(time.Minute)
	full := store.InsertStepParams{
		ID: store.NewUUIDv7(), RunID: newer.ID, Seq: 0, StepID: "pins.deployments",
		Name: "Read deployment pins", Target: "deployments", Status: "SUCCEEDED",
		StartedAt: &started, FinishedAt: &stepAt, HttpStatus: ptr(int32(200)),
		RequestMethod: ptr("GET"), RequestUrl: ptr("http://dev-qits-deployments:8080/pins"),
		RequestBody: ptr(`{"q":1}`), ResponseBody: ptr(`{"pins":[]}`), Error: ptr("none"), Summary: ptr("0 pins"),
	}
	running := store.InsertStepParams{
		ID: store.NewUUIDv7(), RunID: newer.ID, Seq: 1, StepID: "mirror.sweep", Name: "Sweep mirror",
		Target: "artifacts", DependsOn: ptr("pins.deployments"), Status: "RUNNING",
	}
	pending := store.InsertStepParams{
		ID: store.NewUUIDv7(), RunID: newer.ID, Seq: 2, StepID: "usage.after", Name: "Usage after",
		Target: "system", Status: "PENDING",
	}
	otherStep := store.InsertStepParams{
		ID: store.NewUUIDv7(), RunID: other.ID, Seq: 0, StepID: "scan.images", Name: "Scan", Target: "artifacts", Status: "PENDING",
	}
	// Inserted out of order: ListStepsByRun must order by seq.
	for _, p := range []store.InsertStepParams{pending, full, running, otherStep} {
		if err := q.InsertStep(ctx, p); err != nil {
			t.Fatalf("InsertStep %s: %v", p.StepID, err)
		}
	}

	active, err := q.FindActiveRunByKind(ctx, "gc")
	if err != nil || active.ID != newer.ID || !active.DryRun || active.Trigger != "manual" || !active.StartedAt.Equal(started) {
		t.Fatalf("FindActiveRunByKind(gc) = %+v, %v; want run %s", active, err, newer.ID)
	}
	if _, err := q.FindActiveRunByKind(ctx, "sbom-check"); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("FindActiveRunByKind(sbom-check) err = %v, want ErrNoRows", err)
	}

	got, err := q.GetRun(ctx, older.ID)
	if err != nil || got.Summary == nil || *got.Summary != "swept" || got.FinishedAt == nil ||
		!got.FinishedAt.Equal(*older.FinishedAt) || got.Status != "SUCCEEDED" {
		t.Fatalf("GetRun(older) = %+v, %v", got, err)
	}

	runs, err := q.ListRunsByKind(ctx, store.ListRunsByKindParams{Kind: "gc", Limit: 10})
	if err != nil || len(runs) != 2 || runs[0].ID != newer.ID || runs[1].ID != older.ID {
		t.Fatalf("ListRunsByKind(gc) = %+v, %v; want newest first", runs, err)
	}
	if runs, err := q.ListRunsByKind(ctx, store.ListRunsByKindParams{Kind: "gc", Limit: 1}); err != nil || len(runs) != 1 {
		t.Fatalf("ListRunsByKind(gc, 1) = %d rows, %v", len(runs), err)
	}

	steps, err := q.ListStepsByRun(ctx, newer.ID)
	if err != nil || len(steps) != 3 {
		t.Fatalf("ListStepsByRun = %+v, %v", steps, err)
	}
	for i, want := range []string{"pins.deployments", "mirror.sweep", "usage.after"} {
		if steps[i].StepID != want || steps[i].Seq != int32(i) {
			t.Fatalf("step %d = %s/%d, want %s", i, steps[i].StepID, steps[i].Seq, want)
		}
	}
	s0 := steps[0]
	if *s0.HttpStatus != 200 || *s0.RequestMethod != "GET" || *s0.RequestUrl != *full.RequestUrl ||
		*s0.RequestBody != *full.RequestBody || *s0.ResponseBody != *full.ResponseBody ||
		*s0.Error != "none" || *s0.Summary != "0 pins" || !s0.StartedAt.Equal(started) || !s0.FinishedAt.Equal(stepAt) {
		t.Fatalf("full step did not round trip: %+v", s0)
	}
	if steps[1].DependsOn == nil || *steps[1].DependsOn != "pins.deployments" {
		t.Fatalf("depends_on = %v", steps[1].DependsOn)
	}

	// MarkStepRunning / MarkStepFinished report the rows they touched.
	n, err := q.MarkStepRunning(ctx, store.MarkStepRunningParams{RunID: newer.ID, StepID: "usage.after", StartedAt: &stepAt})
	if err != nil || n != 1 {
		t.Fatalf("MarkStepRunning = %d, %v", n, err)
	}
	if n, err := q.MarkStepRunning(ctx, store.MarkStepRunningParams{RunID: newer.ID, StepID: "absent"}); err != nil || n != 0 {
		t.Fatalf("MarkStepRunning(absent) = %d, %v", n, err)
	}
	n, err = q.MarkStepFinished(ctx, store.MarkStepFinishedParams{
		RunID: newer.ID, StepID: "usage.after", Status: "FAILED", FinishedAt: &stepAt,
		Summary: ptr("broke"), Error: ptr("503"), RequestMethod: ptr("POST"), RequestUrl: ptr("http://x/y"),
		RequestBody: ptr("{}"), HttpStatus: ptr(int32(503)), ResponseBody: ptr("down"),
	})
	if err != nil || n != 1 {
		t.Fatalf("MarkStepFinished = %d, %v", n, err)
	}
	st, err := q.GetStepByRunAndStepID(ctx, store.GetStepByRunAndStepIDParams{RunID: newer.ID, StepID: "usage.after"})
	if err != nil || st.Status != "FAILED" || *st.HttpStatus != 503 || *st.ResponseBody != "down" ||
		*st.RequestMethod != "POST" || !st.StartedAt.Equal(stepAt) {
		t.Fatalf("GetStepByRunAndStepID = %+v, %v", st, err)
	}

	// The abandon queries touch only the statuses they name.
	if err := q.AbandonRunningSteps(ctx, store.AbandonRunningStepsParams{RunID: newer.ID, Error: ptr("gone")}); err != nil {
		t.Fatal(err)
	}
	if err := q.AbandonPendingSteps(ctx, store.AbandonPendingStepsParams{RunID: other.ID, Error: ptr("gone")}); err != nil {
		t.Fatal(err)
	}
	if err := q.AbandonRun(ctx, store.AbandonRunParams{ID: other.ID, Summary: ptr("abandoned")}); err != nil {
		t.Fatal(err)
	}
	st, _ = q.GetStepByRunAndStepID(ctx, store.GetStepByRunAndStepIDParams{RunID: newer.ID, StepID: "mirror.sweep"})
	if st.Status != "FAILED" || *st.Error != "gone" {
		t.Fatalf("running step after AbandonRunningSteps = %s/%v", st.Status, st.Error)
	}
	st, _ = q.GetStepByRunAndStepID(ctx, store.GetStepByRunAndStepIDParams{RunID: newer.ID, StepID: "pins.deployments"})
	if st.Status != "SUCCEEDED" {
		t.Fatalf("finished step was touched by AbandonRunningSteps: %s", st.Status)
	}
	st, _ = q.GetStepByRunAndStepID(ctx, store.GetStepByRunAndStepIDParams{RunID: other.ID, StepID: "scan.images"})
	if st.Status != "SKIPPED" || *st.Error != "gone" {
		t.Fatalf("pending step after AbandonPendingSteps = %s/%v", st.Status, st.Error)
	}
	if r, _ := q.GetRun(ctx, other.ID); r.Status != "FAILED" || *r.Summary != "abandoned" {
		t.Fatalf("run after AbandonRun = %+v", r)
	}

	if err := q.CloseRun(ctx, store.CloseRunParams{ID: newer.ID, Status: "SUCCEEDED", Summary: ptr("done"), FinishedAt: &stepAt}); err != nil {
		t.Fatal(err)
	}
	if r, _ := q.GetRun(ctx, newer.ID); r.Status != "SUCCEEDED" || *r.Summary != "done" || !r.FinishedAt.Equal(stepAt) {
		t.Fatalf("run after CloseRun = %+v", r)
	}

	// WithTx: a rolled-back delete leaves the rows; the committed one removes them.
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := q.WithTx(tx).DeleteStepsByRunKind(ctx, "gc"); err != nil {
		t.Fatal(err)
	}
	if err := q.WithTx(tx).DeleteRunsByKind(ctx, "gc"); err != nil {
		t.Fatal(err)
	}
	_ = tx.Rollback(ctx)
	if runs, _ := q.ListRunsByKind(ctx, store.ListRunsByKindParams{Kind: "gc", Limit: 10}); len(runs) != 2 {
		t.Fatalf("rolled-back delete removed runs: %d left", len(runs))
	}
	if err := q.DeleteStepsByRunKind(ctx, "gc"); err != nil {
		t.Fatal(err)
	}
	if err := q.DeleteRunsByKind(ctx, "gc"); err != nil {
		t.Fatal(err)
	}
	if runs, _ := q.ListRunsByKind(ctx, store.ListRunsByKindParams{Kind: "gc", Limit: 10}); len(runs) != 0 {
		t.Fatalf("gc runs left after delete: %d", len(runs))
	}
	if steps, _ := q.ListStepsByRun(ctx, newer.ID); len(steps) != 0 {
		t.Fatalf("gc steps left after delete: %d", len(steps))
	}
	if steps, _ := q.ListStepsByRun(ctx, other.ID); len(steps) != 1 {
		t.Fatalf("scan steps were deleted with gc's: %d left", len(steps))
	}
}

// TestQueriesListFailures drives the error returns of the two :many queries:
// no connection, a row that does not scan, and a statement that fails once
// rows are streaming (which pgx reports from rows.Err).
func TestQueriesListFailures(t *testing.T) {
	ctx := context.Background()
	runID := "0193a000-0000-7000-8000-000000000001"
	cases := []struct {
		name  string
		setup []string
		call  func(q *store.Queries) error
	}{
		{
			name: "runs: no connection",
			call: func(q *store.Queries) error {
				_, err := q.ListRunsByKind(cancelled(), store.ListRunsByKindParams{Kind: "gc", Limit: 5})
				return err
			},
		},
		{
			name: "steps: no connection",
			call: func(q *store.Queries) error {
				_, err := q.ListStepsByRun(cancelled(), "0193a000-0000-7000-8000-000000000001")
				return err
			},
		},
		{
			name: "runs: query refused (negative limit)",
			call: func(q *store.Queries) error {
				_, err := q.ListRunsByKind(ctx, store.ListRunsByKindParams{Kind: "gc", Limit: -1})
				return err
			},
		},
		{
			name: "runs: a NULL trigger does not scan",
			setup: []string{
				`ALTER TABLE op_run ALTER COLUMN trigger DROP NOT NULL`,
				`INSERT INTO op_run (id, kind, trigger, dry_run, status, started_at) VALUES ('` + runID + `', 'gc', NULL, false, 'RUNNING', now())`,
			},
			call: func(q *store.Queries) error {
				_, err := q.ListRunsByKind(ctx, store.ListRunsByKindParams{Kind: "gc", Limit: 5})
				return err
			},
		},
		{
			name: "runs: a row failing mid-stream",
			setup: []string{
				`ALTER TABLE op_run RENAME TO op_run_base`,
				`INSERT INTO op_run_base (id, kind, trigger, dry_run, status, started_at, summary) VALUES ('` + runID + `', 'gc', 'manual', false, 'RUNNING', now(), 'boom')`,
				`CREATE VIEW op_run AS SELECT id, kind, trigger, dry_run, status, started_at, finished_at,
				   (summary || (1 / (length(summary) - 4))::text) AS summary FROM op_run_base`,
			},
			call: func(q *store.Queries) error {
				_, err := q.ListRunsByKind(ctx, store.ListRunsByKindParams{Kind: "gc", Limit: 5})
				return err
			},
		},
		{
			name: "steps: query refused (not a uuid)",
			call: func(q *store.Queries) error {
				_, err := q.ListStepsByRun(ctx, "not-a-uuid")
				return err
			},
		},
		{
			name: "steps: a NULL name does not scan",
			setup: []string{
				`ALTER TABLE op_step ALTER COLUMN name DROP NOT NULL`,
				`INSERT INTO op_step (id, run_id, seq, step_id, name, target, status) VALUES (gen_random_uuid(), '` + runID + `', 0, 's', NULL, 't', 'PENDING')`,
			},
			call: func(q *store.Queries) error {
				_, err := q.ListStepsByRun(ctx, runID)
				return err
			},
		},
		{
			name: "steps: a row failing mid-stream",
			setup: []string{
				`ALTER TABLE op_step RENAME TO op_step_base`,
				`INSERT INTO op_step_base (id, run_id, seq, step_id, name, target, status, summary) VALUES (gen_random_uuid(), '` + runID + `', 0, 's', 'n', 't', 'PENDING', 'boom')`,
				`CREATE VIEW op_step AS SELECT id, run_id, seq, step_id, name, target, depends_on, status,
				   started_at, finished_at, http_status, request_method, request_url, request_body, response_body, error,
				   (summary || (1 / (length(summary) - 4))::text) AS summary FROM op_step_base`,
			},
			call: func(q *store.Queries) error {
				_, err := q.ListStepsByRun(ctx, runID)
				return err
			},
		},
		{
			name: "MarkStepRunning refused (not a uuid)",
			call: func(q *store.Queries) error {
				_, err := q.MarkStepRunning(ctx, store.MarkStepRunningParams{RunID: "not-a-uuid", StepID: "s"})
				return err
			},
		},
		{
			name: "MarkStepFinished refused (not a uuid)",
			call: func(q *store.Queries) error {
				_, err := q.MarkStepFinished(ctx, store.MarkStepFinishedParams{RunID: "not-a-uuid", StepID: "s", Status: "FAILED"})
				return err
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pool := testkit.OpenDB(t)
			execAll(t, pool, tc.setup...)
			if err := tc.call(store.New(pool.Pool)); err == nil {
				t.Fatal("want an error, got nil")
			}
		})
	}
}
