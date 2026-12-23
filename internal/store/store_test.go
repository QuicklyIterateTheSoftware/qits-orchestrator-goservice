package store_test

import (
	"context"
	"errors"
	"regexp"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/peer"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/store"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/testkit"
)

var t0 = time.Date(2026, 5, 4, 3, 0, 0, 0, time.UTC)

var twoSteps = []process.StepDefinition{
	{ID: "pins.deployments", Name: "Read deployment pins", Target: "deployments"},
	{ID: "mirror.sweep", Name: "Sweep the mirror", Target: "artifacts", DependsOn: []string{"pins.deployments", "pins.projects"}},
}

func newStore(t *testing.T) (*store.RunStore, *db.Pool) {
	t.Helper()
	pool := testkit.OpenDB(t)
	return store.NewRunStore(pool, time.Hour, nil), pool
}

func TestNewRunStoreDefaultsAbandonAfterToThreeHours(t *testing.T) {
	ctx := context.Background()
	pool := testkit.OpenDB(t)
	s := store.NewRunStore(pool, 0, nil)
	if _, err := s.Open(ctx, "gc", process.TriggerManual, false, nil, t0); err != nil {
		t.Fatal(err)
	}
	// Under three hours later the run still blocks; just over, it is abandoned.
	if _, err := s.Open(ctx, "gc", process.TriggerManual, false, nil, t0.Add(3*time.Hour-time.Second)); err == nil {
		t.Fatal("a run younger than the 3h default was abandoned")
	}
	if _, err := s.Open(ctx, "gc", process.TriggerManual, false, nil, t0.Add(3*time.Hour+time.Second)); err != nil {
		t.Fatalf("a run older than the 3h default still blocks: %v", err)
	}
}

func TestOpenWritesTheRunAndItsPendingSteps(t *testing.T) {
	ctx := context.Background()
	s, _ := newStore(t)
	local := t0.In(time.FixedZone("CET", 3600))
	runID, err := s.Open(ctx, "gc", process.TriggerScheduled, true, twoSteps, local)
	if err != nil {
		t.Fatal(err)
	}
	run, err := s.GetRun(ctx, runID)
	if err != nil || run == nil {
		t.Fatalf("GetRun = %v, %v", run, err)
	}
	if run.Kind != "gc" || run.Trigger != "scheduled" || !run.DryRun || run.Status != "RUNNING" ||
		!run.StartedAt.Equal(t0) || run.FinishedAt != nil || run.Summary != nil {
		t.Fatalf("opened run = %+v", run)
	}
	steps, err := s.ListSteps(ctx, runID)
	if err != nil || len(steps) != 2 {
		t.Fatalf("ListSteps = %+v, %v", steps, err)
	}
	if steps[0].StepID != "pins.deployments" || steps[0].Seq != 0 || steps[0].DependsOn != nil || steps[0].Status != "PENDING" {
		t.Fatalf("step 0 = %+v", steps[0])
	}
	if steps[1].Seq != 1 || steps[1].DependsOn == nil || *steps[1].DependsOn != "pins.deployments,pins.projects" ||
		steps[1].Name != "Sweep the mirror" || steps[1].Target != "artifacts" {
		t.Fatalf("step 1 = %+v", steps[1])
	}
	active, err := s.ActiveRun(ctx, "gc")
	if err != nil || active == nil || active.ID != runID {
		t.Fatalf("ActiveRun = %+v, %v", active, err)
	}
	if active, err := s.ActiveRun(ctx, "scan"); err != nil || active != nil {
		t.Fatalf("ActiveRun(scan) = %+v, %v; want none", active, err)
	}
}

func TestOpenRefusesAnOverlappingRunOfTheSameKind(t *testing.T) {
	ctx := context.Background()
	s, _ := newStore(t)
	first, err := s.Open(ctx, "gc", process.TriggerManual, false, twoSteps, t0)
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.Open(ctx, "gc", process.TriggerScheduled, false, twoSteps, t0.Add(59*time.Minute))
	var de *process.DomainError
	if !errors.As(err, &de) || de.Status != 409 || !strings.Contains(de.Message, first) {
		t.Fatalf("overlapping Open err = %v, want 409 naming %s", err, first)
	}
	// A different kind is not blocked.
	if _, err := s.Open(ctx, "scan", process.TriggerManual, false, nil, t0); err != nil {
		t.Fatalf("Open(scan) while gc runs: %v", err)
	}
	// Once closed, the same kind opens again.
	if err := s.Close(ctx, first, process.StatusSucceeded, "ok", t0.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Open(ctx, "gc", process.TriggerManual, false, nil, t0.Add(2*time.Minute)); err != nil {
		t.Fatalf("Open after Close: %v", err)
	}
}

func TestOpenAbandonsAStaleRunningRun(t *testing.T) {
	ctx := context.Background()
	s, _ := newStore(t)
	stale, err := s.Open(ctx, "gc", process.TriggerScheduled, false, twoSteps, t0)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.StepRunning(ctx, stale, "pins.deployments", t0); err != nil {
		t.Fatal(err)
	}
	fresh, err := s.Open(ctx, "gc", process.TriggerManual, false, twoSteps, t0.Add(time.Hour+time.Second))
	if err != nil {
		t.Fatalf("Open past abandonAfter: %v", err)
	}
	if fresh == stale {
		t.Fatal("Open reused the stale run id")
	}
	const reason = "abandoned: still RUNNING after PT1H; the process that ran it is gone"
	run, _ := s.GetRun(ctx, stale)
	if run.Status != "FAILED" || run.Summary == nil || *run.Summary != reason {
		t.Fatalf("stale run = %s / %v, want FAILED / %q", run.Status, run.Summary, reason)
	}
	running, _ := s.GetStep(ctx, stale, "pins.deployments")
	if running.Status != "FAILED" || running.Error == nil || *running.Error != reason {
		t.Fatalf("running step of the stale run = %s / %v", running.Status, running.Error)
	}
	pending, _ := s.GetStep(ctx, stale, "mirror.sweep")
	if pending.Status != "SKIPPED" || pending.Error == nil || *pending.Error != reason {
		t.Fatalf("pending step of the stale run = %s / %v", pending.Status, pending.Error)
	}
	if active, _ := s.ActiveRun(ctx, "gc"); active == nil || active.ID != fresh {
		t.Fatalf("ActiveRun after abandon = %+v, want %s", active, fresh)
	}
}

func TestStepLifecycleRoundTrips(t *testing.T) {
	ctx := context.Background()
	s, _ := newStore(t)
	runID, err := s.Open(ctx, "gc", process.TriggerManual, false, twoSteps, t0)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.StepRunning(ctx, runID, "pins.deployments", t0.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	st, _ := s.GetStep(ctx, runID, "pins.deployments")
	if st.Status != "RUNNING" || !st.StartedAt.Equal(t0.Add(time.Second)) {
		t.Fatalf("after StepRunning: %+v", st)
	}

	// A response bounded by the peer keeps its truncation marker verbatim.
	huge := strings.Repeat("x", peer.ResponseLimitBytes+10)
	bounded := peer.BoundBody([]byte(huge))
	status := 200
	reqBody := `{"dryRun":false}`
	summary := "1 MiB answer"
	if err := s.StepFinished(ctx, runID, "pins.deployments", process.StepResult{
		Status:  process.StatusSucceeded,
		Call:    &peer.Call{Method: "POST", URL: "http://dev-qits-deployments:8080/pins", Body: &reqBody},
		Answer:  &peer.Answer{HTTPStatus: &status, Body: &bounded},
		Summary: &summary,
	}, t0.Add(2*time.Second)); err != nil {
		t.Fatal(err)
	}
	st, _ = s.GetStep(ctx, runID, "pins.deployments")
	if st.Status != "SUCCEEDED" || *st.HttpStatus != 200 || *st.RequestMethod != "POST" ||
		*st.RequestUrl != "http://dev-qits-deployments:8080/pins" || *st.RequestBody != reqBody ||
		*st.Summary != summary || st.Error != nil || !st.FinishedAt.Equal(t0.Add(2*time.Second)) {
		t.Fatalf("after StepFinished: %+v", st)
	}
	if !strings.HasSuffix(*st.ResponseBody, peer.TruncationMarker) ||
		len(*st.ResponseBody) != peer.ResponseLimitBytes+len(peer.TruncationMarker) {
		t.Fatalf("stored response: %d bytes, marker kept = %v", len(*st.ResponseBody), strings.HasSuffix(*st.ResponseBody, peer.TruncationMarker))
	}

	// An unreachable peer: a call, an answer with no status, an error.
	unreachable := "connection refused"
	if err := s.StepFinished(ctx, runID, "mirror.sweep", process.StepResult{
		Status: process.StatusFailed,
		Call:   &peer.Call{Method: "GET", URL: "http://dev-qits-artifacts:8080/x"},
		Answer: &peer.Answer{Error: &unreachable},
		Error:  &unreachable,
	}, t0.Add(3*time.Second)); err != nil {
		t.Fatal(err)
	}
	st, _ = s.GetStep(ctx, runID, "mirror.sweep")
	if st.Status != "FAILED" || st.HttpStatus != nil || st.ResponseBody != nil || st.RequestBody != nil ||
		*st.Error != unreachable || st.StartedAt != nil {
		t.Fatalf("unreachable step: %+v", st)
	}

	// A step that made no call at all.
	if err := s.StepFinished(ctx, runID, "mirror.sweep", process.StepResult{Status: process.StatusSkipped}, t0); err != nil {
		t.Fatal(err)
	}
	if st, _ = s.GetStep(ctx, runID, "mirror.sweep"); st.Status != "SKIPPED" || st.RequestMethod != nil || st.Error != nil {
		t.Fatalf("callless step: %+v", st)
	}

	if err := s.Close(ctx, runID, process.StatusFailed, "1 of 2 steps failed", t0.Add(4*time.Second)); err != nil {
		t.Fatal(err)
	}
	run, _ := s.GetRun(ctx, runID)
	if run.Status != "FAILED" || *run.Summary != "1 of 2 steps failed" || !run.FinishedAt.Equal(t0.Add(4*time.Second)) {
		t.Fatalf("closed run: %+v", run)
	}
}

func TestReadsAnswerNothingForUnknownIDs(t *testing.T) {
	ctx := context.Background()
	s, _ := newStore(t)
	unknown := store.NewUUIDv7()
	if run, err := s.GetRun(ctx, unknown); run != nil || err != nil {
		t.Fatalf("GetRun(unknown) = %v, %v", run, err)
	}
	if st, err := s.GetStep(ctx, unknown, "x"); st != nil || err != nil {
		t.Fatalf("GetStep(unknown) = %v, %v", st, err)
	}
	if steps, err := s.ListSteps(ctx, unknown); len(steps) != 0 || err != nil {
		t.Fatalf("ListSteps(unknown) = %v, %v", steps, err)
	}
	if err := s.StepRunning(ctx, unknown, "x", t0); err == nil || !strings.Contains(err.Error(), "has no step 'x'") {
		t.Fatalf("StepRunning(unknown) = %v", err)
	}
	if err := s.StepFinished(ctx, unknown, "x", process.StepResult{Status: process.StatusFailed}, t0); err == nil ||
		!strings.Contains(err.Error(), "has no step 'x'") {
		t.Fatalf("StepFinished(unknown) = %v", err)
	}
}

func TestListRunsFiltersByKindNewestFirstUpToLimit(t *testing.T) {
	ctx := context.Background()
	s, _ := newStore(t)
	var gcRuns []string
	for i := 0; i < 4; i++ {
		id, err := s.Open(ctx, "gc", process.TriggerScheduled, false, nil, t0.Add(time.Duration(i)*time.Minute))
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Close(ctx, id, process.StatusSucceeded, "ok", t0.Add(time.Duration(i)*time.Minute)); err != nil {
			t.Fatal(err)
		}
		gcRuns = append(gcRuns, id)
	}
	if _, err := s.Open(ctx, "scan", process.TriggerManual, false, nil, t0.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		kind  string
		limit int
		want  []string
	}{
		{"gc", 20, []string{gcRuns[3], gcRuns[2], gcRuns[1], gcRuns[0]}},
		{"gc", 2, []string{gcRuns[3], gcRuns[2]}},
		{"sbom-check", 20, nil},
	}
	for _, tc := range cases {
		runs, err := s.ListRuns(ctx, tc.kind, tc.limit)
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, r := range runs {
			if r.Kind != tc.kind {
				t.Fatalf("ListRuns(%s) returned a %s run", tc.kind, r.Kind)
			}
			got = append(got, r.ID)
		}
		if strings.Join(got, ",") != strings.Join(tc.want, ",") {
			t.Fatalf("ListRuns(%s, %d) = %v, want %v", tc.kind, tc.limit, got, tc.want)
		}
	}
}

func TestForgetRunsRemovesOnlyThatKind(t *testing.T) {
	ctx := context.Background()
	s, _ := newStore(t)
	gcRun, _ := s.Open(ctx, "gc", process.TriggerManual, false, twoSteps, t0)
	scanRun, _ := s.Open(ctx, "scan", process.TriggerManual, false, twoSteps, t0)
	if err := s.ForgetRuns(ctx, "gc"); err != nil {
		t.Fatal(err)
	}
	if run, _ := s.GetRun(ctx, gcRun); run != nil {
		t.Fatal("gc run survived ForgetRuns(gc)")
	}
	if steps, _ := s.ListSteps(ctx, gcRun); len(steps) != 0 {
		t.Fatalf("gc steps survived: %d", len(steps))
	}
	if run, _ := s.GetRun(ctx, scanRun); run == nil {
		t.Fatal("scan run was forgotten with gc's")
	}
	if steps, _ := s.ListSteps(ctx, scanRun); len(steps) != 2 {
		t.Fatalf("scan steps: %d", len(steps))
	}
}

func TestNewUUIDv7IsTimeOrderedVersion7(t *testing.T) {
	form := regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)
	prev := ""
	seen := map[string]bool{}
	for i := 0; i < 200; i++ {
		id := store.NewUUIDv7()
		if !form.MatchString(id) {
			t.Fatalf("%q is not a version-7 UUID", id)
		}
		if seen[id] {
			t.Fatalf("duplicate id %s", id)
		}
		seen[id] = true
		if id <= prev {
			t.Fatalf("ids not increasing: %s after %s", id, prev)
		}
		prev = id
	}
}

// TestRunStoreFailures drives every error return of RunStore: a pool that
// refuses, a value the schema rejects, and triggers that fail one statement.
func TestRunStoreFailures(t *testing.T) {
	const raise = `CREATE FUNCTION boom() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'boom'; END $$`
	long := strings.Repeat("k", 200)
	staleRunning := func(t *testing.T, s *store.RunStore) {
		t.Helper()
		id, err := s.Open(context.Background(), "gc", process.TriggerManual, false, twoSteps, t0)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.StepRunning(context.Background(), id, "pins.deployments", t0); err != nil {
			t.Fatal(err)
		}
	}
	later := t0.Add(2 * time.Hour)
	open := func(ctx context.Context, s *store.RunStore, kind string, steps []process.StepDefinition) error {
		_, err := s.Open(ctx, kind, process.TriggerManual, false, steps, later)
		return err
	}
	cases := []struct {
		name    string
		setup   []string
		arrange func(t *testing.T, s *store.RunStore)
		call    func(s *store.RunStore) error
		want    string
	}{
		{name: "Open: pool refuses", want: "begin open gc run",
			call: func(s *store.RunStore) error { return open(cancelled(), s, "gc", nil) }},
		{name: "Open: active run unreadable", want: "check active gc run",
			setup: []string{
				`ALTER TABLE op_run ALTER COLUMN trigger DROP NOT NULL`,
				`INSERT INTO op_run (id, kind, trigger, dry_run, status, started_at) VALUES (gen_random_uuid(), 'gc', NULL, false, 'RUNNING', now())`,
			},
			call: func(s *store.RunStore) error { return open(context.Background(), s, "gc", nil) }},
		{name: "Open: abandoning running steps fails", want: "abandon running steps",
			setup:   []string{raise, `CREATE TRIGGER t BEFORE UPDATE ON op_step FOR EACH ROW WHEN (OLD.status = 'RUNNING') EXECUTE FUNCTION boom()`},
			arrange: staleRunning,
			call:    func(s *store.RunStore) error { return open(context.Background(), s, "gc", nil) }},
		{name: "Open: abandoning pending steps fails", want: "abandon pending steps",
			setup:   []string{raise, `CREATE TRIGGER t BEFORE UPDATE ON op_step FOR EACH ROW WHEN (NEW.status = 'SKIPPED') EXECUTE FUNCTION boom()`},
			arrange: staleRunning,
			call:    func(s *store.RunStore) error { return open(context.Background(), s, "gc", nil) }},
		{name: "Open: abandoning the run fails", want: "abandon run",
			setup:   []string{raise, `CREATE TRIGGER t BEFORE UPDATE ON op_run FOR EACH ROW WHEN (NEW.status = 'FAILED') EXECUTE FUNCTION boom()`},
			arrange: staleRunning,
			call:    func(s *store.RunStore) error { return open(context.Background(), s, "gc", nil) }},
		{name: "Open: run row rejected", want: "insert " + long + " run",
			call: func(s *store.RunStore) error { return open(context.Background(), s, long, nil) }},
		{name: "Open: step row rejected", want: "insert step " + long,
			call: func(s *store.RunStore) error {
				return open(context.Background(), s, "gc", []process.StepDefinition{{ID: long, Name: "n", Target: "t"}})
			}},
		{name: "Open: commit fails", want: "commit open gc run",
			setup: []string{raise, `CREATE CONSTRAINT TRIGGER t AFTER INSERT ON op_run DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION boom()`},
			call:  func(s *store.RunStore) error { return open(context.Background(), s, "gc", nil) }},
		{name: "StepRunning: refused", want: "mark step s running",
			call: func(s *store.RunStore) error { return s.StepRunning(context.Background(), "not-a-uuid", "s", t0) }},
		{name: "StepFinished: refused", want: "mark step s finished",
			call: func(s *store.RunStore) error {
				return s.StepFinished(context.Background(), "not-a-uuid", "s", process.StepResult{Status: process.StatusFailed}, t0)
			}},
		{name: "Close: refused", want: "invalid input syntax",
			call: func(s *store.RunStore) error {
				return s.Close(context.Background(), "not-a-uuid", process.StatusFailed, "x", t0)
			}},
		{name: "GetRun: refused", want: "invalid input syntax",
			call: func(s *store.RunStore) error { _, err := s.GetRun(context.Background(), "not-a-uuid"); return err }},
		{name: "GetStep: refused", want: "invalid input syntax",
			call: func(s *store.RunStore) error {
				_, err := s.GetStep(context.Background(), "not-a-uuid", "s")
				return err
			}},
		{name: "ListRuns: refused", want: "LIMIT must not be negative",
			call: func(s *store.RunStore) error { _, err := s.ListRuns(context.Background(), "gc", -1); return err }},
		{name: "ListSteps: refused", want: "invalid input syntax",
			call: func(s *store.RunStore) error { _, err := s.ListSteps(context.Background(), "not-a-uuid"); return err }},
		{name: "ActiveRun: refused", want: "context canceled",
			call: func(s *store.RunStore) error { _, err := s.ActiveRun(cancelled(), "gc"); return err }},
		{name: "ForgetRuns: pool refuses", want: "context canceled",
			call: func(s *store.RunStore) error { return s.ForgetRuns(cancelled(), "gc") }},
		{name: "ForgetRuns: steps delete fails", want: "boom",
			setup:   []string{raise, `CREATE TRIGGER t BEFORE DELETE ON op_step FOR EACH ROW EXECUTE FUNCTION boom()`},
			arrange: staleRunning,
			call:    func(s *store.RunStore) error { return s.ForgetRuns(context.Background(), "gc") }},
		{name: "ForgetRuns: runs delete fails", want: "boom",
			setup:   []string{raise, `CREATE TRIGGER t BEFORE DELETE ON op_run FOR EACH ROW EXECUTE FUNCTION boom()`},
			arrange: staleRunning,
			call:    func(s *store.RunStore) error { return s.ForgetRuns(context.Background(), "gc") }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s, pool := newStore(t)
			if tc.arrange != nil {
				tc.arrange(t, s)
			}
			execAll(t, pool, tc.setup...)
			err := tc.call(s)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want one containing %q", err, tc.want)
			}
		})
	}
}

// TestOpenWaitsForAConcurrentOpenOfTheSameKind holds the advisory lock Open
// takes and shows a second Open waits on it: it gives up with its context.
func TestOpenWaitsForAConcurrentOpenOfTheSameKind(t *testing.T) {
	s, pool := newStore(t)
	ctx := context.Background()
	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	if _, err := conn.Exec(ctx, "SELECT pg_advisory_lock(hashtext('op_run:gc'))"); err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = conn.Exec(ctx, "SELECT pg_advisory_unlock(hashtext('op_run:gc'))") }()

	waitCtx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancel()
	_, err = s.Open(waitCtx, "gc", process.TriggerManual, false, nil, t0)
	if err == nil || !strings.Contains(err.Error(), "lock open gc run") {
		t.Fatalf("Open under a held lock = %v, want a lock error", err)
	}
	// Another kind takes a different lock and is not held up.
	if _, err := s.Open(ctx, "scan", process.TriggerManual, false, nil, t0); err != nil {
		t.Fatalf("Open(scan) under gc's lock: %v", err)
	}
	if active, err := s.ActiveRun(ctx, "gc"); err != nil || active != nil {
		t.Fatalf("a gc run was written despite the lock error: %+v, %v", active, err)
	}
}

func TestInterruptedRunIsFoundUntilALaterRunOfItsKindMakesUpForIt(t *testing.T) {
	ctx := context.Background()
	s, _ := newStore(t)
	open := func(kind string, dryRun bool, status process.RunStatus, at time.Time) string {
		t.Helper()
		id, err := s.Open(ctx, kind, process.TriggerEvent, dryRun, nil, at)
		if err != nil {
			t.Fatal(err)
		}
		if status != process.StatusRunning {
			if err := s.Close(ctx, id, status, "", at); err != nil {
				t.Fatal(err)
			}
		}
		return id
	}
	want := func(when, id string) {
		t.Helper()
		got, err := s.InterruptedRun(ctx, "gc")
		if err != nil {
			t.Fatal(err)
		}
		if (got == nil) != (id == "") || (got != nil && got.ID != id) {
			t.Fatalf("%s: InterruptedRun = %+v, want %q", when, got, id)
		}
	}
	open("gc", false, process.StatusFailed, t0)
	want("after a failure", "")
	cut := open("gc", false, process.StatusInterrupted, t0.Add(time.Minute))
	want("after the interruption", cut)
	open("scan", false, process.StatusSucceeded, t0.Add(2*time.Minute))
	open("gc", true, process.StatusSucceeded, t0.Add(3*time.Minute))
	want("after another kind and a dry run", cut)
	open("gc", false, process.StatusRunning, t0.Add(4*time.Minute))
	want("while the next run is still going", "")
}
