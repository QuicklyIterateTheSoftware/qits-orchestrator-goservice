package run_test

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/sbomcheck"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/scan"
)

// Ported from RunExecutorTest: order, the skip cascade, and every transition on disk before the run ends.

func TestStepsRunInDeclarationOrderAndEveryTransitionIsPersisted(t *testing.T) {
	h := newHarness(t, newProbe(
		succeeding("first"),
		succeeding("second", "first"),
		succeeding("third", "second"),
	))
	id := h.start(t, process.TriggerManual, false)
	r := h.awaitClosed(t, id)

	if r.Status != string(process.StatusSucceeded) || r.Trigger != "manual" || r.FinishedAt == nil {
		t.Fatalf("run = %+v", r)
	}
	if !strings.Contains(deref(r.Summary), "first SUCCEEDED") {
		t.Fatalf("summary = %q", deref(r.Summary))
	}
	if want := "first SUCCEEDED (first ok); second SUCCEEDED (second ok); third SUCCEEDED (third ok)"; deref(r.Summary) != want {
		t.Fatalf("summary = %q, want %q", deref(r.Summary), want)
	}

	list, byID := h.stepsOf(t, id)
	var ids []string
	for i, s := range list {
		ids = append(ids, s.StepID)
		if int(s.Seq) != i {
			t.Errorf("%s seq = %d, want %d", s.StepID, s.Seq, i)
		}
		if s.Status != string(process.StatusSucceeded) || s.StartedAt == nil || s.FinishedAt == nil {
			t.Errorf("%s = status %s started %v finished %v", s.StepID, s.Status, s.StartedAt, s.FinishedAt)
		}
		if deref(s.Summary) != s.StepID+" ok" {
			t.Errorf("%s summary = %q", s.StepID, deref(s.Summary))
		}
	}
	if !reflect.DeepEqual(ids, []string{"first", "second", "third"}) {
		t.Fatalf("step order = %v", ids)
	}
	// The edges are copied into the row at open, so a run stays readable after the definition moves.
	if deref(byID["second"].DependsOn) != "first" || byID["first"].DependsOn != nil {
		t.Fatalf("dependsOn: second=%q first=%v", deref(byID["second"].DependsOn), byID["first"].DependsOn)
	}
}

func TestAFailedStepSkipsEveryTransitiveDependentAndLeavesTheRestAlone(t *testing.T) {
	h := newHarness(t, newProbe(
		succeeding("root"),
		failing("broken", "root"),
		succeeding("child", "broken"),
		succeeding("grandchild", "child"),
		succeeding("independent", "root"),
	))
	id := h.start(t, process.TriggerManual, false)
	if r := h.awaitClosed(t, id); r.Status != string(process.StatusFailed) {
		t.Fatalf("run status = %s", r.Status)
	}

	_, steps := h.stepsOf(t, id)
	tests := []struct {
		step, status, err string
	}{
		{"root", "SUCCEEDED", "<nil>"},
		{"broken", "FAILED", "broken broke"},
		// The cascade names the step that actually failed, not the skipped neighbour in between.
		{"child", "SKIPPED", "skipped: broken failed"},
		{"grandchild", "SKIPPED", "skipped: broken failed"},
		// And an independent step still runs.
		{"independent", "SUCCEEDED", "<nil>"},
	}
	for _, tc := range tests {
		s := steps[tc.step]
		if s.Status != tc.status || deref(s.Error) != tc.err {
			t.Errorf("%s = %s %q, want %s %q", tc.step, s.Status, deref(s.Error), tc.status, tc.err)
		}
	}
	// A skipped step made no call, so it has no request, no answer and never started.
	if c := steps["child"]; c.RequestUrl != nil || c.HttpStatus != nil || c.StartedAt != nil {
		t.Fatalf("skipped child recorded a call: %+v", c)
	}
}

func TestAStepTheProcessChoseNotToMakeDoesNotSkipWhatComesAfterIt(t *testing.T) {
	h := newHarness(t, newProbe(
		succeeding("before"),
		policySkipping("deleting", "before"),
		succeeding("after", "deleting"),
		succeeding("downstream", "after"),
	))
	id := h.start(t, process.TriggerManual, false)
	if r := h.awaitClosed(t, id); r.Status != string(process.StatusSucceeded) {
		t.Fatalf("a policy skip failed the run: %s %q", r.Status, deref(r.Summary))
	}
	_, steps := h.stepsOf(t, id)
	if s := steps["deleting"]; s.Status != "SKIPPED" || deref(s.Error) != "dry run" {
		t.Fatalf("deleting = %s %q", s.Status, deref(s.Error))
	}
	for _, id := range []string{"after", "downstream"} {
		if s := steps[id]; s.Status != "SUCCEEDED" || s.Error != nil {
			t.Fatalf("%s = %s %q", id, s.Status, deref(s.Error))
		}
	}
}

func TestASecondRunOfTheSameKindIsRefusedWhileOneIsActive(t *testing.T) {
	gate := make(chan struct{})
	started := make(chan struct{})
	h := newHarness(t, newProbe(stepOf("held", func(context.Context, *process.RunContext) process.StepResult {
		close(started)
		<-gate
		return process.StepResult{Status: process.StatusSucceeded, Summary: str("released")}
	})))

	first := h.start(t, process.TriggerManual, false)
	select {
	case <-started:
	case <-time.After(30 * time.Second):
		close(gate)
		t.Fatal("the held step never started")
	}
	_, err := h.exec.Start(context.Background(), probeKind, process.TriggerScheduled, false)
	close(gate)
	var refused *process.DomainError
	if !errors.As(err, &refused) || refused.Status != 409 || refused.ActiveRunID != first {
		t.Fatalf("second start = %v, want 409 naming %s", err, first)
	}
	if r := h.awaitClosed(t, first); r.Status != "SUCCEEDED" {
		t.Fatalf("first run = %s", r.Status)
	}
}

func TestARunWhoseProcessDiedIsAbandonedOnceItIsOlderThanTheLimit(t *testing.T) {
	steps := []process.StepDefinition{succeeding("first"), succeeding("second")}
	h := newHarness(t, newProbe(steps...))
	ctx := context.Background()
	old := time.Now().Add(-4 * time.Hour)
	dead := must(h.store.Open(ctx, probeKind, process.TriggerScheduled, false, steps, old))
	if err := h.store.StepRunning(ctx, dead, "first", old); err != nil {
		t.Fatal(err)
	}

	next := h.start(t, process.TriggerManual, false)
	if r := h.awaitClosed(t, next); r.Status != "SUCCEEDED" {
		t.Fatalf("next run = %s", r.Status)
	}

	abandoned := must(h.store.GetRun(ctx, dead))
	if abandoned.Status != "FAILED" || !strings.HasPrefix(deref(abandoned.Summary), "abandoned") || abandoned.FinishedAt != nil {
		t.Fatalf("abandoned run = %+v summary %q", abandoned, deref(abandoned.Summary))
	}
	_, byID := h.stepsOf(t, dead)
	if byID["first"].Status != "FAILED" || byID["second"].Status != "SKIPPED" {
		t.Fatalf("abandoned steps: first=%s second=%s", byID["first"].Status, byID["second"].Status)
	}
}

func TestARunYoungerThanTheAbandonLimitStillRefusesASecond(t *testing.T) {
	steps := []process.StepDefinition{succeeding("only")}
	h := newHarness(t, newProbe(steps...))
	ctx := context.Background()
	young := must(h.store.Open(ctx, probeKind, process.TriggerScheduled, false, steps, time.Now().Add(-30*time.Minute)))
	t.Cleanup(func() { _ = h.store.Close(ctx, young, process.StatusFailed, "closed by the test", time.Now()) })

	_, err := h.exec.Start(ctx, probeKind, process.TriggerManual, false)
	var refused *process.DomainError
	if !errors.As(err, &refused) || refused.ActiveRunID != young {
		t.Fatalf("start = %v, want refusal naming %s", err, young)
	}
}

func TestAnUnknownKindIsRefusedBeforeAnyRowIsWritten(t *testing.T) {
	h := newHarness(t, newProbe(succeeding("only")))
	_, err := h.exec.Start(context.Background(), "no-such-process", process.TriggerManual, false)
	var refused *process.DomainError
	if !errors.As(err, &refused) || refused.Status != 404 {
		t.Fatalf("start = %v, want 404", err)
	}
	if a := must(h.store.ActiveRun(context.Background(), "no-such-process")); a != nil {
		t.Fatalf("a row was opened: %+v", a)
	}
}

func TestADryRunOfAProcessWithoutOneIsRefusedBeforeAnyRowIsWritten(t *testing.T) {
	cfg := config.ShippedDefaults("")
	h := newHarness(t, scan.New(cfg.Scan), sbomcheck.New(cfg.SbomCheck))
	for _, kind := range []string{"scan", "sbom-check"} {
		t.Run(kind, func(t *testing.T) {
			_, err := h.exec.Start(context.Background(), kind, process.TriggerManual, true)
			var refused *process.DomainError
			if !errors.As(err, &refused) || refused.Status != 400 || !strings.Contains(refused.Message, "has no dry run") {
				t.Fatalf("start = %v, want 400 'has no dry run'", err)
			}
			if a := must(h.store.ActiveRun(context.Background(), kind)); a != nil {
				t.Fatalf("a row was opened: %+v", a)
			}
		})
	}
}

func TestAStepThatPanicsIsAFailedRowRatherThanADeadRun(t *testing.T) {
	h := newHarness(t, newProbe(
		stepOf("throws", func(context.Context, *process.RunContext) process.StepResult {
			panic("the body blew up")
		}),
		succeeding("after", "throws"),
	))
	id := h.start(t, process.TriggerManual, false)
	if r := h.awaitClosed(t, id); r.Status != "FAILED" {
		t.Fatalf("run = %s", r.Status)
	}
	_, steps := h.stepsOf(t, id)
	if s := steps["throws"]; s.Status != "FAILED" || !strings.Contains(deref(s.Error), "the body blew up") {
		t.Fatalf("throws = %s %q", s.Status, deref(s.Error))
	}
	if s := steps["after"]; s.Status != "SKIPPED" {
		t.Fatalf("after = %s", s.Status)
	}
}

// qits-2472: the opening, every step's start and end in declaration order, then the close; a step a
// FAILURE skipped never started and gets one terminal event, a POLICY skip started and gets both.
func TestARunAnnouncesItsOpeningEachStepsTransitionsInOrderAndItsClose(t *testing.T) {
	h := newHarness(t, newProbe(
		succeeding("root"),
		failing("broken", "root"),
		succeeding("child", "broken"),
		policySkipping("deleting", "root"),
		succeeding("after", "deleting"),
	))
	id := h.start(t, process.TriggerScheduled, true)
	r := h.awaitClosed(t, id)
	calls := h.announcer.awaitAnnounced(t, id)

	want := []string{
		"run RUNNING",
		"step root RUNNING", "step root SUCCEEDED",
		"step broken RUNNING", "step broken FAILED",
		"step child SKIPPED",
		"step deleting RUNNING", "step deleting SKIPPED",
		"step after RUNNING", "step after SUCCEEDED",
		"run FAILED",
	}
	if got := spelledAll(calls); !reflect.DeepEqual(got, want) {
		t.Fatalf("announcements =\n%v\nwant\n%v", got, want)
	}

	opened, closed := calls[0].run, calls[len(calls)-1].run
	for _, c := range []struct{ kind, runID string }{{opened.Kind, opened.RunID}, {closed.Kind, closed.RunID}} {
		if c.kind != probeKind || c.runID != id {
			t.Fatalf("run change names %s/%s", c.kind, c.runID)
		}
	}
	for _, c := range []bool{opened.DryRun, closed.DryRun} {
		if !c {
			t.Fatal("dry run not carried")
		}
	}
	if opened.Trigger != process.TriggerScheduled || closed.Trigger != process.TriggerScheduled {
		t.Fatalf("triggers = %s, %s", opened.Trigger, closed.Trigger)
	}
	if opened.StartedAt.IsZero() || !opened.StartedAt.Equal(closed.StartedAt) || !opened.StartedAt.Equal(opened.ChangedAt) {
		t.Fatalf("startedAt opened=%v closed=%v changed=%v", opened.StartedAt, closed.StartedAt, opened.ChangedAt)
	}
	if opened.FinishedAt != nil {
		t.Fatal("a RUNNING run has not finished")
	}
	if closed.FinishedAt == nil || !closed.FinishedAt.Equal(closed.ChangedAt) {
		t.Fatalf("closed finishedAt=%v changedAt=%v", closed.FinishedAt, closed.ChangedAt)
	}
	if r.Status != "FAILED" {
		t.Fatalf("run = %s", r.Status)
	}
	for _, c := range calls[1 : len(calls)-1] {
		if c.step.Kind != probeKind || c.step.RunID != id || c.step.ChangedAt.IsZero() {
			t.Fatalf("step change = %+v", c.step)
		}
	}
}

// qits-2472: an announcer that panics on every call changes nothing about the run.
func TestAnAnnouncerThatPanicsStillLeavesTheRunClosed(t *testing.T) {
	h := newHarness(t, newProbe(succeeding("first"), succeeding("second", "first")))
	h.announcer.fail = true

	id := h.start(t, process.TriggerManual, false)
	r := h.awaitClosed(t, id)
	if r.Status != "SUCCEEDED" || r.FinishedAt == nil {
		t.Fatalf("run = %+v", r)
	}
	list, _ := h.stepsOf(t, id)
	for _, s := range list {
		if s.Status != "SUCCEEDED" {
			t.Fatalf("%s = %s", s.StepID, s.Status)
		}
	}
	want := []string{
		"run RUNNING",
		"step first RUNNING", "step first SUCCEEDED",
		"step second RUNNING", "step second SUCCEEDED",
		"run SUCCEEDED",
	}
	if got := spelledAll(h.announcer.awaitAnnounced(t, id)); !reflect.DeepEqual(got, want) {
		t.Fatalf("announcements = %v, want %v", got, want)
	}
	if a := must(h.store.ActiveRun(context.Background(), probeKind)); a != nil {
		t.Fatalf("left RUNNING: %+v", a)
	}
	h.awaitLog(t, "could not announce run change")
}

func TestTheTriggerIsStoredAsTheWordTheAPIServes(t *testing.T) {
	h := newHarness(t, newProbe(succeeding("only")))
	id := h.start(t, process.TriggerScheduled, true)
	r := h.awaitClosed(t, id)
	if r.Trigger != "scheduled" || !r.DryRun {
		t.Fatalf("run trigger=%q dryRun=%v", r.Trigger, r.DryRun)
	}
}

// qits-1733: a FAILED run is a WARN naming each failed step and its peer.
func TestAFailedRunLogsAWarnNamingEachFailedStepAndItsPeer(t *testing.T) {
	h := newHarness(t, newProbe(
		succeeding("root"),
		failing("broken", "root"),
		succeeding("child", "broken"),
	))
	id := h.start(t, process.TriggerManual, false)
	h.awaitClosed(t, id)

	want := "probe run " + id + " FAILED: broken (system): broken broke"
	logs := h.awaitLog(t, id+" FAILED")
	var line string
	for _, l := range strings.Split(logs, "\n") {
		if strings.Contains(l, id+" FAILED") {
			line = l
		}
	}
	if !strings.Contains(line, "level=WARN") || !strings.Contains(line, want) {
		t.Fatalf("log line = %q, want WARN carrying %q", line, want)
	}
}
