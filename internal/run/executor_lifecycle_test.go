package run_test

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/peer"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/testkit"
)

func TestShutdownWithoutARunInFlightStopsAcceptingWork(t *testing.T) {
	h := newHarness(t, newProbe(succeeding("only")))
	h.exec.Shutdown(0) // zero falls back to the default timeout; the idle worker ends at once
	h.exec.Shutdown(time.Millisecond)

	// A start after shutdown opens the run, starts none of its steps and leaves it to the next process.
	id := h.start(t, process.TriggerManual, false)
	if got := strings.Join(spelledAll(h.announcer.of(id)), ","); got != "run RUNNING,step only SKIPPED,run INTERRUPTED" {
		t.Fatalf("announcements = %v", got)
	}
	r := must(h.store.GetRun(context.Background(), id))
	if r.Status != string(process.StatusInterrupted) || r.FinishedAt == nil {
		t.Fatalf("run after shutdown = %s, want INTERRUPTED", r.Status)
	}
}

// The step here says it failed on its own, so the shutdown does not turn it into an interruption.
func TestShutdownCancelsARunThatOutlivesTheTimeout(t *testing.T) {
	started := make(chan struct{})
	h := newHarness(t, newProbe(stepOf("held", func(ctx context.Context, _ *process.RunContext) process.StepResult {
		close(started)
		<-ctx.Done()
		return process.Refused("cancelled: " + ctx.Err().Error())
	})))
	id := h.start(t, process.TriggerManual, false)
	<-started

	h.exec.Shutdown(20 * time.Millisecond)

	r := h.awaitClosed(t, id)
	if r.Status != "FAILED" || !strings.Contains(deref(r.Summary), "context canceled") {
		t.Fatalf("run = %s %q", r.Status, deref(r.Summary))
	}
}

func TestShutdownWaitsForARunThatFinishesInTime(t *testing.T) {
	started := make(chan struct{})
	h := newHarness(t, newProbe(stepOf("slow", func(context.Context, *process.RunContext) process.StepResult {
		close(started)
		time.Sleep(30 * time.Millisecond)
		return process.StepResult{Status: process.StatusSucceeded}
	})))
	id := h.start(t, process.TriggerManual, false)
	<-started
	h.exec.Shutdown(10 * time.Second)
	if r := must(h.store.GetRun(context.Background(), id)); r.Status != "SUCCEEDED" {
		t.Fatalf("run = %s", r.Status)
	}
}

func TestAStepAnswerIsHandedToLaterSteps(t *testing.T) {
	h := newHarness(t, newProbe(
		stepOf("read", func(ctx context.Context, rc *process.RunContext) process.StepResult {
			return process.Of(rc.Peers.Get(ctx, peer.TargetSystem, "/system/api/targets"), func(peer.Answer) string { return "read" })
		}),
		stepOf("use", func(_ context.Context, rc *process.RunContext) process.StepResult {
			raw, ok := rc.Answer("read")
			body, _ := rc.Body("read")
			if !ok || !strings.Contains(string(raw), "t1") || body == "" {
				return process.Refused("no answer from read")
			}
			return process.StepResult{Status: process.StatusSucceeded, Summary: str("saw " + string(raw))}
		}, "read"),
	))
	h.peers.Answer("/system/api/targets", testkit.OkAnswer(`["t1"]`))

	id := h.start(t, process.TriggerManual, false)
	if r := h.awaitClosed(t, id); r.Status != "SUCCEEDED" {
		t.Fatalf("run = %s %q", r.Status, deref(r.Summary))
	}
	h.awaitLog(t, "probe run "+id+" SUCCEEDED: read SUCCEEDED (read); use SUCCEEDED (saw [\\\"t1\\\"])")
}

func TestAStepTheStoreDoesNotKnowEndsTheRun(t *testing.T) {
	// The second Steps() call (the walk) names a step the open never wrote.
	var calls atomic.Int32
	p := newProbe()
	p.steps = func() []process.StepDefinition {
		if calls.Add(1) == 1 {
			return []process.StepDefinition{succeeding("written")}
		}
		return []process.StepDefinition{succeeding("phantom")}
	}
	h := newHarness(t, p)
	id := h.start(t, process.TriggerManual, false)
	r := h.awaitClosed(t, id)
	if r.Status != "FAILED" || !strings.Contains(deref(r.Summary), "the run could not be completed") || !strings.Contains(deref(r.Summary), "phantom") {
		t.Fatalf("run = %s %q", r.Status, deref(r.Summary))
	}
	h.awaitLog(t, "could not mark step running")
}

func TestAPanicOutsideAStepBodyStillClosesTheRun(t *testing.T) {
	var calls atomic.Int32
	p := newProbe()
	p.steps = func() []process.StepDefinition {
		if calls.Add(1) == 1 {
			return []process.StepDefinition{succeeding("only")}
		}
		panic("definition moved")
	}
	h := newHarness(t, p)
	id := h.start(t, process.TriggerManual, false)
	r := h.awaitClosed(t, id)
	if r.Status != "FAILED" || deref(r.Summary) != "the run could not be completed: definition moved" {
		t.Fatalf("run = %s %q", r.Status, deref(r.Summary))
	}
	if got := spelledAll(h.announcer.awaitAnnounced(t, id)); got[len(got)-1] != "run FAILED" {
		t.Fatalf("announcements = %v", got)
	}
}

func TestAStepFinishTheStoreCannotWriteEndsTheRun(t *testing.T) {
	var h *harness
	h = newHarness(t, newProbe(
		stepOf("vanishes", func(ctx context.Context, rc *process.RunContext) process.StepResult {
			if _, err := h.pool.Exec(ctx, "DELETE FROM op_step WHERE run_id = $1", rc.RunID); err != nil {
				return process.Refused(err.Error())
			}
			return process.StepResult{Status: process.StatusSucceeded}
		}),
		succeeding("never"),
	))
	id := h.start(t, process.TriggerManual, false)
	r := h.awaitClosed(t, id)
	if r.Status != "FAILED" || !strings.Contains(deref(r.Summary), "has no step 'vanishes'") {
		t.Fatalf("run = %s %q", r.Status, deref(r.Summary))
	}
	h.awaitLog(t, "could not record step finish")
}

func TestARunThatCannotBeClosedIsLoggedAndNotAnnouncedAsClosed(t *testing.T) {
	var h *harness
	h = newHarness(t, newProbe(stepOf("breaks-the-log", func(ctx context.Context, _ *process.RunContext) process.StepResult {
		if _, err := h.pool.Exec(ctx, "ALTER TABLE op_run RENAME TO op_run_gone"); err != nil {
			return process.Refused(err.Error())
		}
		return process.StepResult{Status: process.StatusSucceeded}
	})))
	id := h.start(t, process.TriggerManual, false)
	h.awaitLog(t, "run finished but could not be closed")
	h.exec.Shutdown(5 * time.Second)

	got := spelledAll(h.announcer.of(id))
	want := []string{"run RUNNING", "step breaks-the-log RUNNING", "step breaks-the-log SUCCEEDED"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("announcements = %v, want %v", got, want)
	}
}
