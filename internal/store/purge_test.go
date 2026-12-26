package store_test

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/gc"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/run"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/store"
)

const day = 24 * time.Hour

var keepDefault = config.ShippedDefaults("").Keep

// addRun writes one run started age before t0, with two steps that hold bodies and one that holds
// none, and returns its id.
func addRun(t *testing.T, pool *db.Pool, kind, status string, dryRun bool, age time.Duration) string {
	t.Helper()
	id := store.NewUUIDv7()
	execAll(t, pool, fmt.Sprintf(`
		INSERT INTO op_run (id, kind, trigger, dry_run, status, started_at, summary)
		VALUES ('%[1]s', '%[2]s', 'manual', %[3]t, '%[4]s', '%[5]s', 'run summary');
		INSERT INTO op_step (id, run_id, seq, step_id, name, target, status, started_at, finished_at,
			http_status, request_method, request_url, request_body, response_body, error, summary)
		SELECT gen_random_uuid(), '%[1]s', n, 'step-' || n, 'Step', 'system', 'SUCCEEDED', '%[5]s', '%[5]s',
			200, 'POST', 'http://system/' || n, CASE n WHEN 0 THEN 'asked' END, CASE WHEN n < 2 THEN 'answered' END,
			'an error', 'a summary'
		FROM generate_series(0, 2) n`,
		id, kind, dryRun, status, t0.Add(-age).Format(time.RFC3339Nano)))
	return id
}

func count(t *testing.T, pool *db.Pool, sql string, args ...any) int64 {
	t.Helper()
	var n int64
	if err := pool.QueryRow(context.Background(), sql, args...).Scan(&n); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	return n
}

const (
	bodiesOfRun = "SELECT count(*) FROM op_step WHERE run_id = $1 AND (request_body IS NOT NULL OR response_body IS NOT NULL)"
	stepsOfRun  = "SELECT count(*) FROM op_step WHERE run_id = $1"
	allBodies   = "SELECT count(*) FROM op_step WHERE request_body IS NOT NULL OR response_body IS NOT NULL"
	allRuns     = "SELECT count(*) FROM op_run"
	orphanSteps = "SELECT count(*) FROM op_step s WHERE NOT EXISTS (SELECT 1 FROM op_run r WHERE r.id = s.run_id)"
)

func TestPurgeKeepsWhatIsInsideEachLimit(t *testing.T) {
	ctx := context.Background()
	s, pool := newStore(t)
	const whole, noBodies, gone = "whole", "without bodies", "gone"
	want := map[string]string{} // run id -> state
	name := map[string]string{}
	add := func(label, state, kind, status string, dryRun bool, age time.Duration) string {
		id := addRun(t, pool, kind, status, dryRun, age)
		want[id], name[id] = state, label
		return id
	}

	// gc: twenty new ones, so that only its age protects an old one.
	for i := range 20 {
		add("new", whole, "gc", "SUCCEEDED", true, time.Duration(i)*time.Minute)
	}
	add("just inside three days", whole, "gc", "SUCCEEDED", false, 3*day-time.Second)
	add("three days", whole, "gc", "SUCCEEDED", false, 3*day)
	add("just outside three days", noBodies, "gc", "SUCCEEDED", false, 3*day+time.Second)
	add("just inside thirty days", noBodies, "gc", "FAILED", false, 30*day-time.Second)
	add("thirty days", noBodies, "gc", "FAILED", false, 30*day)
	add("just outside thirty days", gone, "gc", "SUCCEEDED", false, 30*day+time.Second)
	add("interrupted, made up for", gone, "gc", "INTERRUPTED", false, 40*day)
	add("running for ever", whole, "gc", "RUNNING", false, 400*day)

	// scan: nothing but old ones, of which the newest twenty stay.
	for i := range 20 {
		add(fmt.Sprintf("old scan, place %d", i+1), noBodies, "scan", "SUCCEEDED", false, 40*day+time.Duration(i)*time.Hour)
	}
	add("old scan, place 21", gone, "scan", "SUCCEEDED", false, 60*day)

	// sbom-check: twenty rehearsals made up for nothing, so the interrupted one is still to be run.
	for i := range 20 {
		add("rehearsal", noBodies, "sbom-check", "SUCCEEDED", true, 40*day+time.Duration(i)*time.Hour)
	}
	cut := add("interrupted, still to be run again", noBodies, "sbom-check", "INTERRUPTED", false, 50*day)

	untouched := `SELECT string_agg(concat_ws('|', id, run_id, seq, step_id, name, target, status, started_at, finished_at,
		http_status, request_method, request_url, error, summary), E'\n' ORDER BY id) FROM op_step WHERE run_id = $1`
	var before, after string
	if err := pool.QueryRow(ctx, untouched, cut).Scan(&before); err != nil {
		t.Fatal(err)
	}

	purged, err := s.Purge(ctx, keepDefault, t0)
	if err != nil {
		t.Fatal(err)
	}
	var wantPurged store.Purged
	for id, state := range want {
		got := whole
		switch {
		case count(t, pool, "SELECT count(*) FROM op_run WHERE id = $1", id) == 0:
			got = gone
			if n := count(t, pool, stepsOfRun, id); n != 0 {
				t.Errorf("%s: %d steps stayed behind", name[id], n)
			}
		case count(t, pool, stepsOfRun, id) != 3:
			got = "without steps"
		case count(t, pool, bodiesOfRun, id) == 0:
			got = noBodies
		case count(t, pool, bodiesOfRun, id) != 2:
			got = "half"
		}
		if got != state {
			t.Errorf("%s: %s, want %s", name[id], got, state)
		}
		if state == gone {
			wantPurged.Runs++
		}
		if state != whole {
			wantPurged.Bodies += 2
		}
	}
	if purged != wantPurged {
		t.Errorf("purged %+v, want %+v", purged, wantPurged)
	}
	if err := pool.QueryRow(ctx, untouched, cut).Scan(&after); err != nil || after != before {
		t.Errorf("a step changed beside its bodies (%v):\n%s\nwas\n%s", err, after, before)
	}
	if found, err := s.InterruptedRun(ctx, "sbom-check"); err != nil || found == nil || found.ID != cut {
		t.Errorf("InterruptedRun(sbom-check) = %+v, %v; want %s", found, err, cut)
	}
	if found, err := s.InterruptedRun(ctx, "gc"); err != nil || found != nil {
		t.Errorf("InterruptedRun(gc) = %+v, %v; want none", found, err)
	}

	if again, err := s.Purge(ctx, keepDefault, t0); err != nil || again != (store.Purged{}) {
		t.Errorf("second pass = %+v, %v; want nothing left to do", again, err)
	}
}

func TestPurgeUsesItsSettings(t *testing.T) {
	ctx := context.Background()
	s, pool := newStore(t)
	for i := range 5 {
		addRun(t, pool, "gc", "SUCCEEDED", false, time.Duration(i)*time.Hour)
	}
	keep := config.KeepConfig{BodiesFor: 90 * time.Minute, RunsFor: 150 * time.Minute, NewestRuns: 4, PurgeInterval: time.Hour}
	purged, err := s.Purge(ctx, keep, t0)
	if err != nil || purged != (store.Purged{Bodies: 6, Runs: 1}) {
		t.Fatalf("purged %+v, %v", purged, err)
	}
	keep.NewestRuns = 1
	if purged, err = s.Purge(ctx, keep, t0); err != nil || purged != (store.Purged{Runs: 1}) {
		t.Fatalf("with one run kept whatever its age: %+v, %v", purged, err)
	}
}

func TestPurgeRefusesALimitThatWouldDeleteEverything(t *testing.T) {
	s, pool := newStore(t)
	for range 3 {
		addRun(t, pool, "gc", "SUCCEEDED", false, 40*day)
	}
	for _, edit := range []func(*config.KeepConfig){
		func(k *config.KeepConfig) { k.BodiesFor = 0 },
		func(k *config.KeepConfig) { k.RunsFor = -time.Hour },
		func(k *config.KeepConfig) { k.NewestRuns = 0 },
		func(k *config.KeepConfig) { *k = config.KeepConfig{} },
	} {
		keep := keepDefault
		edit(&keep)
		if purged, err := s.Purge(context.Background(), keep, t0); err == nil || purged != (store.Purged{}) {
			t.Errorf("Purge(%+v) = %+v, %v; want a refusal", keep, purged, err)
		}
	}
	if runs, bodies := count(t, pool, allRuns), count(t, pool, allBodies); runs != 3 || bodies != 6 {
		t.Fatalf("%d runs and %d bodies are left", runs, bodies)
	}
}

// Each statement that purges notes how many rows it took, and whether an interrupted run that had
// been made up for looks as if it had not.
func TestPurgeWorksInBatchesOldestFirst(t *testing.T) {
	s, pool := newStore(t)
	for i := range 20 {
		addRun(t, pool, "gc", "SUCCEEDED", false, time.Duration(i)*time.Minute)
	}
	for i := range 50 {
		status := "SUCCEEDED"
		if i%20 == 10 || i == 20 { // on either side of a batch, whichever end it starts from
			status = "INTERRUPTED"
		}
		addRun(t, pool, "gc", status, true, 40*day+time.Duration(i)*time.Hour)
	}
	execAll(t, pool,
		"CREATE TABLE batches (what text, rows bigint, wrongly_interrupted bigint)",
		`CREATE FUNCTION note() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
			INSERT INTO batches SELECT tg_table_name || ' ' || tg_op, count(*), (
				SELECT count(*) FROM op_run r WHERE r.status = 'INTERRUPTED' AND NOT EXISTS (
					SELECT 1 FROM op_run l WHERE l.kind = r.kind AND l.dry_run = r.dry_run AND l.started_at > r.started_at))
			FROM took; RETURN NULL; END $$`,
		"CREATE TRIGGER t1 AFTER UPDATE ON op_step REFERENCING OLD TABLE AS took FOR EACH STATEMENT EXECUTE FUNCTION note()",
		"CREATE TRIGGER t2 AFTER DELETE ON op_run REFERENCING OLD TABLE AS took FOR EACH STATEMENT EXECUTE FUNCTION note()")

	purged, err := s.Purge(context.Background(), keepDefault, t0)
	if err != nil || purged != (store.Purged{Bodies: 100, Runs: 50}) {
		t.Fatalf("purged %+v, %v", purged, err)
	}
	rows, err := pool.Query(context.Background(), "SELECT what, rows, wrongly_interrupted FROM batches")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	got := map[string][]int64{}
	for rows.Next() {
		var what string
		var n, wrong int64
		if err := rows.Scan(&what, &n, &wrong); err != nil {
			t.Fatal(err)
		}
		got[what] = append(got[what], n)
		if wrong != 0 {
			t.Errorf("after a batch of %q, %d made up interrupted runs would be run again", what, wrong)
		}
	}
	if u, d := got["op_step UPDATE"], got["op_run DELETE"]; !slices.Equal(u, []int64{50, 50, 0}) || !slices.Equal(d, []int64{20, 20, 10}) {
		t.Fatalf("batches of steps %v and of runs %v", u, d)
	}
	if n := count(t, pool, orphanSteps); n != 0 {
		t.Fatalf("%d steps have no run", n)
	}
}

func TestPurgeLeavesTheWorkToAnotherInstance(t *testing.T) {
	ctx := context.Background()
	s, pool := newStore(t)
	for i := range 80 {
		addRun(t, pool, "gc", "SUCCEEDED", false, 40*day+time.Duration(i)*time.Hour)
	}
	other, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = other.Rollback(ctx) }()
	if mine, err := store.New(pool.Pool).WithTx(other).TryLockPurge(ctx); err != nil || !mine {
		t.Fatalf("lock = %v, %v", mine, err)
	}
	if purged, err := s.Purge(ctx, keepDefault, t0); err != nil || purged != (store.Purged{}) {
		t.Fatalf("beside another purge: %+v, %v", purged, err)
	}
	if err := other.Rollback(ctx); err != nil {
		t.Fatal(err)
	}

	// Two at once, for real: what one deletes the other does not count, and nothing fails.
	var wg sync.WaitGroup
	var mu sync.Mutex
	var sum store.Purged
	pass := func() {
		purged, err := s.Purge(ctx, keepDefault, t0)
		mu.Lock()
		defer mu.Unlock()
		if err != nil {
			t.Errorf("purge: %v", err)
		}
		sum.Bodies, sum.Runs = sum.Bodies+purged.Bodies, sum.Runs+purged.Runs
	}
	for range 2 {
		wg.Go(pass)
	}
	wg.Wait()
	pass() // either may have left the rest to the other
	if sum != (store.Purged{Bodies: 160, Runs: 60}) {
		t.Fatalf("together %+v", sum)
	}
	if runs, orphans := count(t, pool, allRuns), count(t, pool, orphanSteps); runs != 20 || orphans != 0 {
		t.Fatalf("%d runs and %d steps without one are left", runs, orphans)
	}
}

func TestPurgeFailsWholeBatchesAndTriesAgain(t *testing.T) {
	s, pool := newStore(t)
	for i := range 21 {
		addRun(t, pool, "gc", "SUCCEEDED", false, 40*day+time.Duration(i)*time.Hour)
	}
	if purged, err := s.Purge(cancelled(), keepDefault, t0); err == nil || purged != (store.Purged{}) {
		t.Fatalf("at the shutdown: %+v, %v", purged, err)
	}
	execAll(t, pool,
		"CREATE FUNCTION refuse() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'not now'; END $$",
		"CREATE TRIGGER refuse BEFORE DELETE ON op_run FOR EACH ROW EXECUTE FUNCTION refuse()")
	purged, err := s.Purge(context.Background(), keepDefault, t0)
	if err == nil || !strings.Contains(err.Error(), "purge runs: ") || purged != (store.Purged{Bodies: 42}) {
		t.Fatalf("purged %+v, %v", purged, err)
	}
	if n := count(t, pool, "SELECT count(*) FROM op_step"); n != 63 {
		t.Fatalf("%d steps are left though their run could not be deleted, want 63", n)
	}
	execAll(t, pool, "DROP TRIGGER refuse ON op_run")
	if purged, err := s.Purge(context.Background(), keepDefault, t0); err != nil || purged != (store.Purged{Runs: 1}) {
		t.Fatalf("the next pass: %+v, %v", purged, err)
	}
}

func TestAStepWithPurgedBodiesReadsLikeOneThatHadNone(t *testing.T) {
	ctx := context.Background()
	s, pool := newStore(t)
	id := addRun(t, pool, "gc", "SUCCEEDED", false, 4*day)
	reads := run.NewReads(process.NewRegistry(gc.New(config.ShippedDefaults("").Gc)), s)
	step := func(stepID string) string {
		dto, err := reads.Step(ctx, id, stepID)
		if err != nil {
			t.Fatal(err)
		}
		raw, err := json.Marshal(dto)
		if err != nil {
			t.Fatal(err)
		}
		return string(raw)
	}
	never := step("step-2")
	if with := step("step-0"); !strings.Contains(with, `"response":"answered"`) || !strings.Contains(with, `"responseBytes":8`) {
		t.Fatalf("before: %s", with)
	}
	if _, err := s.Purge(ctx, keepDefault, t0); err != nil {
		t.Fatal(err)
	}
	if got, want := step("step-0"), strings.NewReplacer("step-2", "step-0", "system/2", "system/0").Replace(never); got != want {
		t.Fatalf("after:\n%s\nwant\n%s", got, want)
	}
}
