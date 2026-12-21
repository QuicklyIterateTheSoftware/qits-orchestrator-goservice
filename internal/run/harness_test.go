package run_test

import (
	"bytes"
	"context"
	"log/slog"
	"sync"
	"testing"
	"time"

	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/peer"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/run"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/store"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/testkit"
)

func TestMain(m *testing.M) { testkit.Main(m) }

const probeKind = "probe"

// probe is a process the executor tests write step by step, so what is under test is the
// executor rather than any real process definition (the Java suite's ProbeProcess).
type probe struct {
	kind  string
	dry   bool
	steps func() []process.StepDefinition
}

func newProbe(steps ...process.StepDefinition) *probe {
	return &probe{kind: probeKind, dry: true, steps: func() []process.StepDefinition { return steps }}
}

func (p *probe) Kind() string                    { return p.kind }
func (p *probe) Name() string                    { return "Probe" }
func (p *probe) Description() string             { return "A process the executor suite writes step by step." }
func (p *probe) DryRunnable() bool               { return p.dry }
func (p *probe) AgentStartable() bool            { return false }
func (p *probe) Steps() []process.StepDefinition { return p.steps() }

func str(s string) *string { return &s }

func stepOf(id string, body process.StepBody, dependsOn ...string) process.StepDefinition {
	return process.StepDefinition{ID: id, Name: id, Target: peer.TargetSystem, DependsOn: dependsOn, Body: body}
}

// succeeding is a step that succeeds without calling anything.
func succeeding(id string, dependsOn ...string) process.StepDefinition {
	return stepOf(id, func(context.Context, *process.RunContext) process.StepResult {
		return process.StepResult{Status: process.StatusSucceeded, Summary: str(id + " ok")}
	}, dependsOn...)
}

// failing is a step that fails without calling anything.
func failing(id string, dependsOn ...string) process.StepDefinition {
	return stepOf(id, func(context.Context, *process.RunContext) process.StepResult {
		return process.Refused(id + " broke")
	}, dependsOn...)
}

// policySkipping is a step the process chose not to make: the dry-run shape.
func policySkipping(id string, dependsOn ...string) process.StepDefinition {
	return stepOf(id, func(context.Context, *process.RunContext) process.StepResult {
		return process.Skipped("dry run")
	}, dependsOn...)
}

// announced is one call the recorder saw: exactly one of run and step is set.
type announced struct {
	run  *run.RunChange
	step *run.StepChange
}

func (a announced) spelled() string {
	if a.run != nil {
		return "run " + string(a.run.Status)
	}
	return "step " + a.step.StepID + " " + string(a.step.Status)
}

// recorder is an Announcer that keeps every call, and can be told to panic after recording.
type recorder struct {
	mu    sync.Mutex
	calls []announced
	fail  bool
}

func (r *recorder) RunChanged(_ context.Context, c run.RunChange) {
	r.mu.Lock()
	r.calls = append(r.calls, announced{run: &c})
	fail := r.fail
	r.mu.Unlock()
	if fail {
		panic("announcer is down")
	}
}

func (r *recorder) StepChanged(_ context.Context, c run.StepChange) {
	r.mu.Lock()
	r.calls = append(r.calls, announced{step: &c})
	fail := r.fail
	r.mu.Unlock()
	if fail {
		panic("announcer is down")
	}
}

func (r *recorder) of(runID string) []announced {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []announced
	for _, c := range r.calls {
		if (c.run != nil && c.run.RunID == runID) || (c.step != nil && c.step.RunID == runID) {
			out = append(out, c)
		}
	}
	return out
}

// awaitAnnounced waits for the run's terminal run event: the close is announced after the row is written.
func (r *recorder) awaitAnnounced(t *testing.T, runID string) []announced {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		calls := r.of(runID)
		if n := len(calls); n > 0 && calls[n-1].run != nil && calls[n-1].run.Status != process.StatusRunning {
			return calls
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("run %s never announced its end: %+v", runID, r.of(runID))
	return nil
}

func spelledAll(calls []announced) []string {
	out := make([]string, 0, len(calls))
	for _, c := range calls {
		out = append(out, c.spelled())
	}
	return out
}

// syncBuffer is a goroutine-safe log sink.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// harness wires the real RunStore on a fresh database to an executor and the read facade.
type harness struct {
	pool      *db.Pool
	store     *store.RunStore
	exec      *run.Executor
	reads     *run.Reads
	announcer *recorder
	peers     *testkit.FakePeers
	logs      *syncBuffer
}

func newHarness(t *testing.T, procs ...process.TechnicalProcess) *harness {
	t.Helper()
	pool := testkit.OpenDB(t)
	runStore := store.NewRunStore(pool, 0, nil)
	reg := process.NewRegistry(procs...)
	logs := &syncBuffer{}
	log := slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	rec := &recorder{}
	peers := testkit.NewFakePeers()
	exec := run.NewExecutor(reg, runStore, peers, rec, log)
	t.Cleanup(func() { exec.Shutdown(5 * time.Second) })
	return &harness{
		pool:      pool,
		store:     runStore,
		exec:      exec,
		reads:     run.NewReads(reg, runStore),
		announcer: rec,
		peers:     peers,
		logs:      logs,
	}
}

func (h *harness) start(t *testing.T, trigger process.RunTrigger, dryRun bool) string {
	t.Helper()
	id, err := h.exec.Start(context.Background(), probeKind, trigger, dryRun)
	if err != nil {
		t.Fatalf("start %s: %v", probeKind, err)
	}
	return id
}

// awaitClosed polls the store until the run is no longer RUNNING.
func (h *harness) awaitClosed(t *testing.T, id string) *store.OpRun {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		r, err := h.store.GetRun(context.Background(), id)
		if err != nil {
			t.Fatalf("get run %s: %v", id, err)
		}
		if r != nil && r.Status != string(process.StatusRunning) {
			return r
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("run %s never finished", id)
	return nil
}

// awaitLog waits until the log carries want (lines are written after the row is closed).
func (h *harness) awaitLog(t *testing.T, want string) string {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if s := h.logs.String(); bytes.Contains([]byte(s), []byte(want)) {
			return s
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("log never carried %q:\n%s", want, h.logs.String())
	return ""
}

func (h *harness) stepsOf(t *testing.T, id string) ([]store.OpStep, map[string]store.OpStep) {
	t.Helper()
	list, err := h.store.ListSteps(context.Background(), id)
	if err != nil {
		t.Fatalf("list steps of %s: %v", id, err)
	}
	byID := make(map[string]store.OpStep, len(list))
	for _, s := range list {
		byID[s.StepID] = s
	}
	return list, byID
}

func (h *harness) mustExec(t *testing.T, sql string) {
	t.Helper()
	if _, err := h.pool.Exec(context.Background(), sql); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
}

func deref(s *string) string {
	if s == nil {
		return "<nil>"
	}
	return *s
}

// must unwraps a (value, error) pair; an error fails the test through the panic it raises.
func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}
