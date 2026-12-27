package run

import (
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/peer"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
)

func TestRunStepRecoversPanic(t *testing.T) {
	step := process.StepDefinition{
		ID:     "boom.step",
		Target: peer.TargetArtifacts,
		Body: func(context.Context, *process.RunContext) process.StepResult {
			panic("unexpected nil deref")
		},
	}
	res := runStep(context.Background(), step, process.NewRunContext("r1", false, nil))
	if res.Status != process.StatusFailed || res.Error == nil || !strings.Contains(*res.Error, "boom.step threw: unexpected nil deref") {
		t.Fatalf("expected panic recovery failure, got %+v", res)
	}
}

func TestFormatLineAndFormatFailureEdgeCases(t *testing.T) {
	step := process.StepDefinition{ID: "s1", Target: peer.TargetGithost}

	// Nil summary on SUCCEEDED -> "(ok)"
	if got := formatLine(step, process.StepResult{Status: process.StatusSucceeded}); got != "s1 SUCCEEDED (ok)" {
		t.Fatalf("formatLine nil summary = %q", got)
	}
	// Nil error on FAILED -> "(FAILED)"
	if got := formatLine(step, process.StepResult{Status: process.StatusFailed}); got != "s1 FAILED (FAILED)" {
		t.Fatalf("formatLine nil error = %q", got)
	}
	// Unknown/other status -> default branch
	if got := formatLine(step, process.StepResult{Status: process.StatusPending}); got != "s1 PENDING (PENDING)" {
		t.Fatalf("formatLine pending = %q", got)
	}

	// formatFailure truncates long response body at FailureBodyChars.
	errMsg := "answered 500"
	longBody := strings.Repeat("x", FailureBodyChars+40)
	line := formatFailure(step, process.StepResult{
		Status: process.StatusFailed,
		Error:  &errMsg,
		Answer: &peer.Answer{Body: &longBody},
	})
	if !strings.HasSuffix(line, "…") || !strings.Contains(line, "s1 (githost): answered 500:") {
		t.Fatalf("unexpected formatFailure: %q", line)
	}
}

type noopAnnouncer struct {
	runs        int
	panicOnCall bool
}

func (n *noopAnnouncer) RunChanged(context.Context, RunChange) {
	if n.panicOnCall {
		panic("announcer boom")
	}
	n.runs++
}

func TestExecutorSetAnnouncerAndPanicRecovery(t *testing.T) {
	ex := &Executor{log: slog.Default()}
	// Nil announcer is a safe no-op.
	ex.announceRun(context.Background(), RunChange{Kind: "gc", RunID: "r0", Status: process.StatusRunning})

	ann := &noopAnnouncer{}
	ex.SetAnnouncer(ann)
	ex.announceRun(context.Background(), RunChange{
		Kind:      "gc",
		RunID:     "r1",
		Status:    process.StatusRunning,
		Trigger:   process.TriggerManual,
		DryRun:    true,
		StartedAt: time.Now(),
	})
	if ann.runs != 1 {
		t.Fatalf("expected 1 run announcement, got %+v", ann)
	}

	// Panicking announcer must be recovered rather than crashing the run.
	ann.panicOnCall = true
	ex.announceRun(context.Background(), RunChange{Kind: "gc", RunID: "r2", Status: process.StatusFailed})
}
