package migrations_test

import (
	"context"

	"strings"
	"testing"
	"testing/fstest"
	"time"

	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/peer"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/store"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/testkit"
	"qits.wohlben.eu/qits-orchestrator-goservice/migrations"
)

const v2 = "V0002__drop_old_bodies.sql"

// scripts are the embedded ones up to and including last, as the version that shipped them has
// them; edit changes the newest.
func scripts(t *testing.T, last string, edit ...string) fstest.MapFS {
	t.Helper()
	out := fstest.MapFS{}
	for _, name := range []string{"V0001__init.sql", v2} {
		raw, err := migrations.FS.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		if name == last && len(edit) == 2 {
			changed := strings.ReplaceAll(string(raw), edit[0], edit[1])
			if changed == string(raw) {
				t.Fatalf("%s holds no %q", name, edit[0])
			}
			raw = []byte(changed)
		}
		out[name] = &fstest.MapFile{Data: raw}
		if name == last {
			break
		}
	}
	return out
}

func migrate(t *testing.T, pool *db.Pool, fsys fstest.MapFS, want int) {
	t.Helper()
	if n, err := db.Migrate(context.Background(), pool, fsys, db.MigrateOptions{}); err != nil || n != want {
		t.Fatalf("Migrate = %d, %v; want %d", n, err, want)
	}
}

func openV1(t *testing.T) *db.Pool {
	t.Helper()
	pool := testkit.OpenEmptyDB(t)
	migrate(t, pool, scripts(t, "V0001__init.sql"), 1)
	return pool
}

func exec(t *testing.T, pool *db.Pool, sql string) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), sql); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
}

func text(t *testing.T, pool *db.Pool, sql string) string {
	t.Helper()
	var out string
	if err := pool.QueryRow(context.Background(), sql).Scan(&out); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	return out
}

// shape is what the version before relies on: columns, constraints and indexes, with their names.
func shape(t *testing.T, pool *db.Pool) string {
	return text(t, pool, `
		SELECT string_agg(line, E'\n' ORDER BY line) FROM (
			SELECT format('%s %s %s %s not null %s default %s storage %s', attrelid::regclass, attnum, attname,
				format_type(atttypid, atttypmod), attnotnull, atthasdef, attstorage) AS line
			FROM pg_attribute WHERE attrelid IN ('op_run'::regclass, 'op_step'::regclass) AND attnum > 0
			UNION ALL SELECT format('%s %s %s', conrelid::regclass, conname, pg_get_constraintdef(oid))
			FROM pg_constraint WHERE conrelid IN ('op_run'::regclass, 'op_step'::regclass)
			UNION ALL SELECT indexdef FROM pg_indexes WHERE tablename IN ('op_run', 'op_step')
			UNION ALL SELECT 'table ' || relname FROM pg_class WHERE relkind = 'r' AND relnamespace = 'public'::regnamespace
		) lines`)
}

// history writes runs of every status and both sides of every limit: gc has many, of which some
// interrupted ones were made up for; scan has few and only old ones; sbom-check has an interrupted
// one behind twenty rehearsals. Every step has bodies.
const history = `
	INSERT INTO op_run (id, kind, trigger, dry_run, status, started_at, finished_at, summary)
	SELECT gen_random_uuid(), 'gc', 'event', n % 7 = 0,
		CASE WHEN n IN (5, 95) THEN 'RUNNING' WHEN n % 10 = 3 THEN 'INTERRUPTED' WHEN n % 4 = 0 THEN 'FAILED' ELSE 'SUCCEEDED' END,
		now() - n * interval '10 hours' + interval '5 minutes', now() - n * interval '10 hours', 'gc ' || n
	FROM generate_series(1, 100) n
	UNION ALL
	SELECT gen_random_uuid(), 'scan', 'scheduled', false, 'SUCCEEDED', now() - n * interval '1 day' - interval '40 days', NULL, 'scan ' || n
	FROM generate_series(1, 25) n
	UNION ALL
	SELECT gen_random_uuid(), 'sbom-check', 'manual', n < 21, CASE n WHEN 21 THEN 'INTERRUPTED' ELSE 'SUCCEEDED' END,
		now() - n * interval '1 day' - interval '40 days', NULL, 'sbom ' || n
	FROM generate_series(1, 21) n;
	INSERT INTO op_step
	SELECT gen_random_uuid(), r.id, n, 'step-' || n, 'Step ' || n, 'system', NULLIF('step-' || n - 1, 'step--1'), 'SUCCEEDED',
		r.started_at, r.finished_at, 200, 'POST', 'http://system/' || n, repeat('asked ', 2000), repeat('answered ', 3000), 'e', r.summary
	FROM op_run r, generate_series(0, 2) n`

// kept is every row, with what is left of its bodies.
const kept = `
	SELECT string_agg(concat_ws('|', r.*, s.id, s.run_id, s.seq, s.step_id, s.name, s.target, s.depends_on, s.status, s.started_at,
		s.finished_at, s.http_status, s.request_method, s.request_url, md5(s.request_body), md5(s.response_body), s.error, s.summary),
		E'\n' ORDER BY r.started_at, r.id, s.seq)
	FROM op_run r LEFT JOIN op_step s ON s.run_id = r.id`

func TestV2KeepsTheShapeTheVersionBeforeKnows(t *testing.T) {
	for name, fill := range map[string]string{"empty": "", "with old data": history} {
		t.Run(name, func(t *testing.T) {
			pool := openV1(t)
			if fill != "" {
				exec(t, pool, fill)
			}
			before := shape(t, pool)
			if !strings.Contains(before, "idx_op_step_run_seq") || !strings.Contains(before, "op_step_pkey") {
				t.Fatalf("the shape lacks its indexes:\n%s", before)
			}
			migrate(t, pool, scripts(t, v2), 1)
			if after := shape(t, pool); after != before {
				t.Fatalf("shape is now\n%s\nwas\n%s", after, before)
			}
			// The rollback: the version before starts on this database, and its queries work.
			migrate(t, pool, scripts(t, "V0001__init.sql"), 0)
			usable(t, store.NewRunStore(pool, time.Hour, nil))
		})
	}
}

// usable takes a run through every query the version before has.
func usable(t *testing.T, s *store.RunStore) {
	t.Helper()
	ctx, now := context.Background(), time.Now()
	if err := s.ForgetRuns(ctx, "gc"); err != nil {
		t.Fatal(err)
	}
	id, err := s.Open(ctx, "gc", process.TriggerManual, false, []process.StepDefinition{{ID: "one", Name: "One", Target: "system"}}, now)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.StepRunning(ctx, id, "one", now); err != nil {
		t.Fatal(err)
	}
	if err := s.StepFinished(ctx, id, "one", process.StepResult{Status: process.StatusSucceeded}, now); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(ctx, id, process.StatusInterrupted, "cut", now); err != nil {
		t.Fatal(err)
	}
	if cut, err := s.InterruptedRun(ctx, "gc"); err != nil || cut == nil || cut.ID != id {
		t.Fatalf("InterruptedRun = %+v, %v", cut, err)
	}
	if runs, err := s.ListRuns(ctx, "gc", 5); err != nil || len(runs) != 1 {
		t.Fatalf("ListRuns = %+v, %v", runs, err)
	}
	if steps, err := s.ListSteps(ctx, id); err != nil || len(steps) != 1 || steps[0].Status != "SUCCEEDED" {
		t.Fatalf("ListSteps = %+v, %v", steps, err)
	}
	if step, err := s.GetStep(ctx, id, "one"); err != nil || step == nil {
		t.Fatalf("GetStep = %+v, %v", step, err)
	}
}

func TestV2LeavesOutWhatThePurgeWouldDelete(t *testing.T) {
	ctx := context.Background()
	pool := openV1(t)
	exec(t, pool, history)
	// Per kind: which places are left, and how many bodies.
	places := `SELECT string_agg(line, '; ' ORDER BY line) FROM (
		SELECT format('%s %s: %s runs, %s to %s, %s steps, %s bodies', kind, r.status = 'RUNNING', count(DISTINCT r.id),
			min(split_part(r.summary, ' ', 2)::int), max(split_part(r.summary, ' ', 2)::int), count(s.id), count(s.response_body) + count(s.request_body)) AS line
		FROM op_run r LEFT JOIN op_step s ON s.run_id = r.id GROUP BY kind, r.status = 'RUNNING') l`
	exec(t, pool, "CREATE TABLE all_before AS SELECT s.* FROM op_step s")
	migrate(t, pool, scripts(t, v2), 1)

	// gc: a run each ten hours, so 7 are younger than 3 days and 72 younger than 30 (one RUNNING).
	want := "gc f: 71 runs, 1 to 72, 213 steps, 36 bodies; gc t: 2 runs, 5 to 95, 6 steps, 12 bodies; " +
		"sbom-check f: 21 runs, 1 to 21, 63 steps, 0 bodies; scan f: 20 runs, 1 to 20, 60 steps, 0 bodies"
	if got := text(t, pool, places); got != want {
		t.Errorf("left:\n%s\nwant\n%s", got, want)
	}
	if n := text(t, pool, `SELECT count(*)::text FROM op_step s JOIN all_before b USING (id)
		WHERE (s.run_id, s.seq, s.step_id, s.name, s.target, s.status, s.started_at, s.http_status, s.request_method, s.request_url, s.error, s.summary)
			IS DISTINCT FROM (b.run_id, b.seq, b.step_id, b.name, b.target, b.status, b.started_at, b.http_status, b.request_method, b.request_url, b.error, b.summary)
			OR s.finished_at IS DISTINCT FROM b.finished_at OR s.depends_on IS DISTINCT FROM b.depends_on
			OR s.request_body <> b.request_body OR s.response_body <> b.response_body`); n != "0" {
		t.Errorf("%s steps changed beside losing their bodies", n)
	}

	// The defaults of the purge are the limits of the script.
	left := text(t, pool, kept)
	purged, err := store.NewRunStore(pool, time.Hour, nil).Purge(ctx, config.ShippedDefaults("").Keep, time.Now())
	if err != nil || purged != (store.Purged{}) {
		t.Errorf("the first purge still finds %+v, %v", purged, err)
	}
	other := openV1(t)
	migrate(t, other, scripts(t, v2), 1)
	exec(t, other, history)
	if _, err := store.NewRunStore(other, time.Hour, nil).Purge(ctx, config.ShippedDefaults("").Keep, time.Now()); err != nil {
		t.Fatal(err)
	}
	if a, b := text(t, pool, places), text(t, other, places); a != b {
		t.Errorf("the script leaves\n%s\nthe purge\n%s", a, b)
	}
	if left == "" || left != text(t, pool, kept) {
		t.Error("the purge changed what the script had kept")
	}
}

// waiting waits until n sessions of the database wait for a lock.
func waiting(t *testing.T, pool *db.Pool, n string) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for text(t, pool, "SELECT count(*)::text FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'") != n {
		if time.Now().After(deadline) {
			t.Fatalf("never saw %s sessions wait for a lock", n)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestV2LosesNoStepAnotherInstanceWritesMeanwhile(t *testing.T) {
	ctx := context.Background()
	pool := openV1(t)
	old := store.NewRunStore(pool, time.Hour, nil)
	steps := []process.StepDefinition{{ID: "one", Name: "One", Target: "system"}, {ID: "two", Name: "Two", Target: "system"}}
	id, err := old.Open(ctx, "gc", process.TriggerManual, false, steps, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	// Statements this connection pool has prepared on the old table must work on the new one.
	if _, err := old.GetStep(ctx, id, "one"); err != nil {
		t.Fatal(err)
	}
	answered := func(body string) process.StepResult {
		return process.StepResult{Status: process.StatusSucceeded, Call: &peer.Call{Method: "GET", URL: "http://system/"}, Answer: &peer.Answer{Body: &body}}
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, "UPDATE op_step SET response_body = 'before', status = 'SUCCEEDED' WHERE run_id = $1 AND step_id = 'one'", id); err != nil {
		t.Fatal(err)
	}
	next := openSame(t, pool)
	migrated, written := make(chan error, 1), make(chan error, 1)
	go func() {
		_, err := migrations.Apply(ctx, next)
		migrated <- err
	}()
	waiting(t, pool, "1") // the script, for the write before it
	go func() { written <- old.StepFinished(ctx, id, "two", answered("during"), time.Now()) }()
	waiting(t, pool, "2") // the write behind the script
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-migrated; err != nil {
		t.Fatal(err)
	}
	if err := <-written; err != nil {
		t.Fatal(err)
	}
	for stepID, want := range map[string]string{"one": "before", "two": "during"} {
		step, err := old.GetStep(ctx, id, stepID)
		if err != nil || step == nil || step.ResponseBody == nil || *step.ResponseBody != want {
			t.Errorf("step %s = %+v, %v; want the response %q", stepID, step, err, want)
		}
	}
}

// openSame is a second instance's pool on the database of pool.
func openSame(t *testing.T, pool *db.Pool) *db.Pool {
	t.Helper()
	next, err := db.Open(context.Background(), pool.Config())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(next.Close)
	return next
}

func TestV2LetsReadersReadWhileItCopies(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	pool := openV1(t)
	exec(t, pool, history)
	copying, _, found := strings.Cut(string(scripts(t, v2)[v2].Data), "DROP TABLE")
	if !found {
		t.Fatal("the script drops no table")
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if _, err := tx.Exec(ctx, copying); err != nil {
		t.Fatal(err)
	}
	runs, err := store.NewRunStore(pool, time.Hour, nil).ListRuns(ctx, "gc", 200)
	if err != nil || len(runs) != 100 {
		t.Fatalf("ListRuns = %d runs, %v", len(runs), err)
	}
	if steps, err := store.NewRunStore(pool, time.Hour, nil).ListSteps(ctx, runs[99].ID); err != nil || len(steps) != 3 {
		t.Fatalf("ListSteps = %d steps, %v", len(steps), err)
	}
}

func TestV2GivesUpWaitingForALockAndChangesNothing(t *testing.T) {
	ctx := context.Background()
	pool := openV1(t)
	exec(t, pool, history)
	before := text(t, pool, kept)
	hasty := scripts(t, v2, "'10s'", "'300ms'")
	for _, held := range []string{
		"SELECT count(*) FROM op_step",                // a reader stops only the last statements
		"UPDATE op_step SET error = NULL WHERE false", // a writer stops the first
	} {
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec(ctx, held); err != nil {
			t.Fatal(err)
		}
		_, err = db.Migrate(ctx, pool, hasty, db.MigrateOptions{})
		if err == nil || !strings.Contains(err.Error(), "lock timeout") {
			t.Errorf("behind %q: %v", held, err)
		}
		if err := tx.Rollback(ctx); err != nil {
			t.Fatal(err)
		}
		if text(t, pool, kept) != before {
			t.Fatalf("behind %q: a script that failed changed something", held)
		}
	}
	migrate(t, pool, hasty, 1)
	if got := text(t, pool, "SHOW lock_timeout"); got != "0" {
		t.Errorf("lock_timeout = %s after the script", got)
	}
}
