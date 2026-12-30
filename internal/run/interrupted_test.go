package run_test

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/peer"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/gc"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/run"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/testkit"
)

// gcTargetHarness runs gc's usage.before step, and one after it, against a qits-system whose
// target answers through measure.
func gcTargetHarness(t *testing.T, measure http.HandlerFunc) *harness {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+gc.TargetsPath, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`[{"id":"t1","name":"lab","connected":true,"hostCleanup":"OWN"}]`))
	})
	mux.HandleFunc("GET "+gc.TargetDoorPath("t1", gc.DoorDiskUsage), measure)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	cfg := config.ShippedDefaults("").Gc
	cfg.ImagesInUseFrom = config.ImagesInUseFromBoth // else the step asks the nodes
	var step process.StepDefinition
	for _, s := range gc.New(cfg).Steps() {
		if s.ID == gc.StepUsageBefore {
			step = s
		}
	}
	p := newProbe(step, succeeding("after"))
	h := newHarness(t, p)
	client := peer.NewHTTPClient(config.Targets{System: srv.URL}, time.Minute,
		peer.TokenFunc(func(context.Context) (string, error) { return "t", nil }), nil)
	h.exec = run.NewExecutor(process.NewRegistry(p), h.store, client, h.announcer,
		slog.New(slog.NewTextHandler(h.logs, nil)))
	t.Cleanup(func() { h.exec.Shutdown(time.Second) })
	return h
}

// qits-4829: the deploy of qorgs-rr-40 ended a gc run while a target was asked.
func TestAGcRunItsShutdownCutsShortIsInterruptedWithoutAnError(t *testing.T) {
	asked := make(chan struct{})
	h := gcTargetHarness(t, func(_ http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body) // read whole, so that the end of the call is noticed
		close(asked)
		<-r.Context().Done()
	})
	id := h.start(t, process.TriggerManual, false)
	<-asked
	h.exec.Shutdown(20 * time.Millisecond)

	r := must(h.store.GetRun(context.Background(), id))
	if r.Status != "INTERRUPTED" || r.FinishedAt == nil || !strings.HasPrefix(deref(r.Summary), "interrupted by the shutdown of its process; ") {
		t.Fatalf("run = %s %q", r.Status, deref(r.Summary))
	}
	_, steps := h.stepsOf(t, id)
	cut := steps[gc.StepUsageBefore]
	if cut.Status != "INTERRUPTED" || cut.FinishedAt == nil || cut.ResponseBody == nil ||
		!strings.HasPrefix(deref(cut.Error), "interrupted by the shutdown of its process: no target answered") {
		t.Fatalf("the step it was in = %s %q", cut.Status, deref(cut.Error))
	}
	if after := steps["after"]; after.Status != "SKIPPED" || after.StartedAt != nil || !strings.HasPrefix(deref(after.Error), "not started: ") {
		t.Fatalf("the step after = %+v", after)
	}
	if got := spelledAll(h.announcer.of(id)); got[len(got)-1] != "run INTERRUPTED" {
		t.Fatalf("announcements = %v", got)
	}
	if logs := h.logs.String(); strings.Contains(logs, "level=ERROR") || strings.Contains(logs, "level=WARN") {
		t.Fatalf("logs:\n%s", logs)
	}
	if again := must(h.store.InterruptedRun(context.Background(), probeKind)); again == nil || again.ID != id {
		t.Fatalf("the next process finds %+v", again)
	}
}

func TestATargetThatDoesNotAnswerStillFailsTheRun(t *testing.T) {
	h := gcTargetHarness(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusBadGateway) })
	id := h.start(t, process.TriggerManual, false)
	r := h.awaitClosed(t, id)
	if r.Status != "FAILED" || !strings.Contains(deref(r.Summary), "no target answered: 0 of 1 target answered") {
		t.Fatalf("run = %s %q", r.Status, deref(r.Summary))
	}
}

func TestAFailureBeforeTheInterruptionIsStillWarnedAbout(t *testing.T) {
	started := make(chan struct{})
	h := newHarness(t, newProbe(failing("broken"), stepOf("held", func(ctx context.Context, _ *process.RunContext) process.StepResult {
		close(started)
		<-ctx.Done()
		return process.StepResult{Status: process.StatusSucceeded, Interrupted: true} // some of its work was done
	})))
	id := h.start(t, process.TriggerManual, false)
	<-started
	h.exec.Shutdown(20 * time.Millisecond)

	if r := must(h.store.GetRun(context.Background(), id)); r.Status != "INTERRUPTED" || !strings.Contains(deref(r.Summary), "broken FAILED (broken broke)") {
		t.Fatalf("run = %s %q", r.Status, deref(r.Summary))
	}
	if _, steps := h.stepsOf(t, id); steps["broken"].Status != "FAILED" || steps["held"].Status != "INTERRUPTED" {
		t.Fatalf("steps = %s, %s", steps["broken"].Status, steps["held"].Status)
	}
	h.awaitLog(t, "INTERRUPTED: broken (system): broken broke")
}

func TestAQueuedRunIsInterruptedWithoutStarting(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	first := newProbe(stepOf("slow", func(context.Context, *process.RunContext) process.StepResult {
		close(started)
		<-release
		return process.StepResult{Status: process.StatusSucceeded}
	}))
	queued := newProbe(stepOf("never", func(context.Context, *process.RunContext) process.StepResult {
		t.Error("a queued run was started during the shutdown")
		return process.StepResult{Status: process.StatusSucceeded}
	}))
	queued.kind = "queued"
	h := newHarness(t, first, queued)
	firstID := h.start(t, process.TriggerManual, false)
	<-started
	queuedID := must(h.exec.Start(context.Background(), "queued", process.TriggerScheduled, false))
	go func() {
		time.Sleep(50 * time.Millisecond)
		close(release)
	}()
	h.exec.Shutdown(10 * time.Second)

	if r := must(h.store.GetRun(context.Background(), firstID)); r.Status != "SUCCEEDED" {
		t.Fatalf("the run in progress = %s", r.Status)
	}
	if r := must(h.store.GetRun(context.Background(), queuedID)); r.Status != "INTERRUPTED" {
		t.Fatalf("the queued run = %s", r.Status)
	}
}

// qits-4798: a gc run of the version before pins.runner-images was a step, cut short by the deploy.
func TestAnInterruptedGcRunWithoutTheRunnerPinStepStaysAsItWasAndIsRunAgainWithIt(t *testing.T) {
	ctx := context.Background()
	cfg := config.ShippedDefaults("").Gc
	cfg.ImagesInUseFrom = config.ImagesInUseFromBoth // else no step reads the runner pins
	h := newHarness(t, gc.New(cfg))
	runnerPins := `{"pins":[{"image":"qits/qits-system-runner-go","version":"1","targets":[]}]}`
	for _, src := range gc.PinSources {
		h.peers.Answer(src.Path, testkit.OkAnswer(`{"pins":[]}`))
	}
	h.peers.AnswerNodes(testkit.ANode("laptop"))
	h.peers.Answer("/system/api/pins", testkit.OkAnswer(runnerPins))
	h.peers.Answer("/artifacts/api/gc/plan", testkit.OkAnswer(`{"summary":{"executable":true},"executable":true,"types":[{"type":"oci-images","error":null,"dead":[],"kept":[]}]}`))

	var oldSteps []process.StepDefinition
	isRunnerPin := func(id string) bool { return id == gc.StepPinsRunnerImages }
	for _, s := range gc.New(cfg).Steps() {
		if !isRunnerPin(s.ID) {
			s.DependsOn = slices.DeleteFunc(s.DependsOn, isRunnerPin)
			oldSteps = append(oldSteps, s)
		}
	}
	at := time.Now().Add(-time.Minute)
	oldID := must(h.store.Open(ctx, gc.Kind, process.TriggerEvent, true, oldSteps, at))
	if err := h.store.Close(ctx, oldID, process.StatusInterrupted, "cut", at.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if cut := must(h.store.InterruptedRun(ctx, gc.Kind)); cut == nil || cut.ID != oldID {
		t.Fatalf("the interrupted run = %+v", cut)
	}

	newID := must(h.exec.Start(ctx, gc.Kind, process.TriggerEvent, true))
	h.awaitClosed(t, newID)
	_, steps := h.stepsOf(t, newID)
	if steps[gc.StepPinsRunnerImages].Status != "SUCCEEDED" || steps[gc.StepArtifactsPlan].Status != "SUCCEEDED" ||
		!strings.Contains(deref(steps[gc.StepArtifactsPlan].RequestBody), `"runnerImages":`+runnerPins) {
		t.Fatalf("pins.runner-images = %+v, artifacts.plan = %+v", steps[gc.StepPinsRunnerImages], steps[gc.StepArtifactsPlan])
	}
	if cut := must(h.store.InterruptedRun(ctx, gc.Kind)); cut != nil {
		t.Fatalf("still to be made up for: %+v", cut)
	}

	old := must(h.reads.Run(ctx, oldID, true))
	if old.Status != "INTERRUPTED" || len(old.Steps) != len(oldSteps) ||
		slices.ContainsFunc(old.Steps, func(s run.RunStepDto) bool { return isRunnerPin(s.ID) || slices.ContainsFunc(s.DependsOn, isRunnerPin) }) {
		t.Fatalf("the old run now reads %+v", old)
	}
}

// qits-5380: a gc run cut short after pins.baselines. The log holds only a count and a digest of the
// list, so the new run asks the git host again and sends on what it answers now.
func TestAnInterruptedGcRunAsksForTheBaselinePinsAgain(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t, gc.New(config.ShippedDefaults("").Gc))
	for _, src := range gc.PinSources {
		h.peers.Answer(src.Path, testkit.OkAnswer(`{"pins":[]}`))
	}
	h.peers.AnswerNodes(testkit.ANode("laptop"))
	blob := strings.Repeat("c", 64)
	h.peers.Answer(gc.BaselinePinsPath, testkit.OkAnswer(`{"generatedAt":"2026-12-26T12:00:00Z","refs":3,"blobs":["`+blob+`"]}`))
	h.peers.Answer("/artifacts/api/gc/plan", testkit.OkAnswer(`{"summary":{"executable":true},"executable":true,"types":[{"type":"oci-images","error":null,"dead":[],"kept":[]}]}`))

	at := time.Now().Add(-time.Minute)
	oldID := must(h.store.Open(ctx, gc.Kind, process.TriggerEvent, true, gc.New(config.ShippedDefaults("").Gc).Steps(), at))
	short := `{"generatedAt":"2026-12-26T11:00:00Z","refs":3,"blobs":{"count":1,"digest":"sha256:old"}}`
	status := 200
	if err := h.store.StepFinished(ctx, oldID, gc.StepPinsBaselines, process.StepResult{
		Status: process.StatusSucceeded, Answer: &peer.Answer{HTTPStatus: &status, Body: &short}}, at); err != nil {
		t.Fatal(err)
	}
	if err := h.store.Close(ctx, oldID, process.StatusInterrupted, "cut", at.Add(time.Second)); err != nil {
		t.Fatal(err)
	}

	newID := must(h.exec.Start(ctx, gc.Kind, process.TriggerEvent, true))
	h.awaitClosed(t, newID)
	_, steps := h.stepsOf(t, newID)
	sent, _ := h.peers.LastCall("/artifacts/api/gc/plan")
	if h.peers.CallsTo(gc.BaselinePinsPath) != 1 || !strings.Contains(deref(sent.Body), `"blobs":["`+blob+`"]`) {
		t.Fatalf("artifacts.plan was sent %s", deref(sent.Body))
	}
	// What the database holds is short.
	for id, stored := range map[string]*string{
		gc.StepPinsBaselines: steps[gc.StepPinsBaselines].ResponseBody, gc.StepArtifactsPlan: steps[gc.StepArtifactsPlan].RequestBody} {
		if strings.Contains(deref(stored), blob) || !strings.Contains(deref(stored), `"count":1`) {
			t.Errorf("%s stored %s", id, deref(stored))
		}
	}
}
