// Package run executes technical processes on a single serialized worker
// goroutine and exposes the read facade for processes, runs, and steps.
package run

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/peer"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/store"
)

// FailureBodyChars is how much of a failed step's response body the WARN line carries.
const FailureBodyChars = 300

// RunChange describes a run opening (RUNNING) or closing (SUCCEEDED / FAILED).
type RunChange struct {
	Kind       string
	RunID      string
	Status     process.RunStatus
	Trigger    process.RunTrigger
	DryRun     bool
	StartedAt  time.Time
	FinishedAt *time.Time
	ChangedAt  time.Time
}

// StepChange describes one step starting (RUNNING) or ending (SUCCEEDED / FAILED / SKIPPED).
type StepChange struct {
	Kind      string
	RunID     string
	StepID    string
	Status    process.RunStatus
	ChangedAt time.Time
}

// Announcer receives run and step transitions after their store writes return.
type Announcer interface {
	RunChanged(ctx context.Context, change RunChange)
	StepChanged(ctx context.Context, change StepChange)
}

type workItem struct {
	proc      process.TechnicalProcess
	runID     string
	trigger   process.RunTrigger
	dryRun    bool
	startedAt time.Time
}

// Executor serializes all technical process runs on one worker goroutine.
type Executor struct {
	registry  *process.Registry
	store     *store.RunStore
	peers     peer.Client
	announcer Announcer
	now       func() time.Time
	log       *slog.Logger

	mu      sync.Mutex
	closed  bool
	queue   chan workItem
	done    chan struct{}
	cancel  context.CancelFunc
	workCtx context.Context
}

// NewExecutor creates and starts an Executor with one background worker goroutine.
func NewExecutor(
	registry *process.Registry,
	runStore *store.RunStore,
	peers peer.Client,
	announcer Announcer,
	log *slog.Logger,
) *Executor {
	if log == nil {
		log = slog.Default()
	}
	workCtx, cancel := context.WithCancel(context.Background())
	e := &Executor{
		registry:  registry,
		store:     runStore,
		peers:     peers,
		announcer: announcer,
		now:       func() time.Time { return time.Now().UTC() },
		log:       log,
		queue:     make(chan workItem, 64),
		done:      make(chan struct{}),
		cancel:    cancel,
		workCtx:   workCtx,
	}
	go e.workerLoop()
	return e
}

// SetAnnouncer replaces the announcer (useful in tests).
func (e *Executor) SetAnnouncer(a Announcer) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.announcer = a
}

// Shutdown stops accepting new work and waits up to timeout for an in-flight run.
func (e *Executor) Shutdown(timeout time.Duration) {
	e.mu.Lock()
	if !e.closed {
		e.closed = true
		close(e.queue)
	}
	e.mu.Unlock()

	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	select {
	case <-e.done:
	case <-time.After(timeout):
		e.cancel()
		<-e.done
	}
}

func (e *Executor) workerLoop() {
	defer close(e.done)
	for item := range e.queue {
		e.execute(e.workCtx, item.proc, item.runID, item.trigger, item.dryRun, item.startedAt)
	}
}

// Start opens a run in the store, announces RUNNING, and enqueues it on the worker.
func (e *Executor) Start(ctx context.Context, kind string, trigger process.RunTrigger, dryRun bool) (string, error) {
	proc, ok := e.registry.ByKind(kind)
	if !ok {
		return "", process.NoSuchProcessError(kind)
	}
	if dryRun && !proc.DryRunnable() {
		return "", process.DryRunNotOfferedError(kind)
	}
	startedAt := e.now()
	runID, err := e.store.Open(ctx, kind, trigger, dryRun, proc.Steps(), startedAt)
	if err != nil {
		return "", err
	}
	// Announce RUNNING before handing to the worker so it precedes every step event.
	e.announceRun(ctx, RunChange{
		Kind:      kind,
		RunID:     runID,
		Status:    process.StatusRunning,
		Trigger:   trigger,
		DryRun:    dryRun,
		StartedAt: startedAt,
		ChangedAt: startedAt,
	})

	e.mu.Lock()
	closed := e.closed
	if !closed {
		e.queue <- workItem{
			proc:      proc,
			runID:     runID,
			trigger:   trigger,
			dryRun:    dryRun,
			startedAt: startedAt,
		}
	}
	e.mu.Unlock()
	return runID, nil
}

func (e *Executor) execute(
	ctx context.Context,
	proc process.TechnicalProcess,
	runID string,
	trigger process.RunTrigger,
	dryRun bool,
	startedAt time.Time,
) {
	rc := process.NewRunContext(runID, dryRun, e.peers)
	rc.Trigger = trigger // qits-4367
	failureOrigin := make(map[string]string)
	var lines []string
	var failures []string
	anyFailed := false

	func() {
		defer func() {
			if rec := recover(); rec != nil {
				e.log.Error("run could not be completed (panic)", "kind", proc.Kind(), "runId", runID, "panic", rec)
				anyFailed = true
				lines = append(lines, fmt.Sprintf("the run could not be completed: %v", rec))
			}
		}()

		for _, step := range proc.Steps() {
			blocker := findBlocker(step, failureOrigin)
			var res process.StepResult
			if blocker != "" {
				res = process.SkippedByFailure(blocker)
			} else {
				stepStarted := e.now()
				if err := e.store.StepRunning(ctx, runID, step.ID, stepStarted); err != nil {
					e.log.Error("could not mark step running", "kind", proc.Kind(), "runId", runID, "stepId", step.ID, "error", err)
					anyFailed = true
					lines = append(lines, fmt.Sprintf("the run could not be completed: %v", err))
					return
				}
				e.announceStep(ctx, proc.Kind(), runID, step.ID, process.StatusRunning, stepStarted)
				res = runStep(ctx, step, rc)
			}

			if res.Status == process.StatusFailed {
				anyFailed = true
				failureOrigin[step.ID] = step.ID
				failures = append(failures, formatFailure(step, res))
				rc.RecordFailure(step.ID, res.Error)
			} else if res.Skip == process.SkipFailure {
				origin := blocker
				if origin == "" {
					origin = step.ID
				}
				failureOrigin[step.ID] = origin
			}

			if res.Answer != nil {
				rc.Record(step.ID, res.Answer.RawJSON, res.Answer.Body)
			}
			stepFinished := e.now()
			if err := e.store.StepFinished(ctx, runID, step.ID, res, stepFinished); err != nil {
				e.log.Error("could not record step finish", "kind", proc.Kind(), "runId", runID, "stepId", step.ID, "error", err)
				anyFailed = true
				lines = append(lines, fmt.Sprintf("the run could not be completed: %v", err))
				return
			}
			e.announceStep(ctx, proc.Kind(), runID, step.ID, res.Status, stepFinished)
			lines = append(lines, formatLine(step, res))
		}
	}()

	status := process.StatusSucceeded
	if anyFailed {
		status = process.StatusFailed
	}
	summary := strings.Join(lines, "; ")
	finishedAt := e.now()
	closeCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := e.store.Close(closeCtx, runID, status, summary, finishedAt); err != nil {
		e.log.Error("run finished but could not be closed", "kind", proc.Kind(), "runId", runID, "status", status, "error", err)
	} else {
		e.announceRun(closeCtx, RunChange{
			Kind:       proc.Kind(),
			RunID:      runID,
			Status:     status,
			Trigger:    trigger,
			DryRun:     dryRun,
			StartedAt:  startedAt,
			FinishedAt: &finishedAt,
			ChangedAt:  finishedAt,
		})
	}

	if status == process.StatusFailed {
		detail := summary
		if len(failures) > 0 {
			detail = strings.Join(failures, "; ")
		}
		e.log.Warn(fmt.Sprintf("%s run %s FAILED: %s", proc.Kind(), runID, detail))
	} else {
		e.log.Info(fmt.Sprintf("%s run %s %s: %s", proc.Kind(), runID, status, summary))
	}
}

func (e *Executor) announceRun(ctx context.Context, change RunChange) {
	e.mu.Lock()
	a := e.announcer
	e.mu.Unlock()
	if a == nil {
		return
	}
	defer func() {
		if rec := recover(); rec != nil {
			e.log.Warn("could not announce run change", "kind", change.Kind, "runId", change.RunID, "status", change.Status, "panic", rec)
		}
	}()
	a.RunChanged(ctx, change)
}

func (e *Executor) announceStep(ctx context.Context, kind, runID, stepID string, status process.RunStatus, changedAt time.Time) {
	e.mu.Lock()
	a := e.announcer
	e.mu.Unlock()
	if a == nil {
		return
	}
	defer func() {
		if rec := recover(); rec != nil {
			e.log.Warn("could not announce step change", "kind", kind, "runId", runID, "stepId", stepID, "status", status, "panic", rec)
		}
	}()
	a.StepChanged(ctx, StepChange{
		Kind:      kind,
		RunID:     runID,
		StepID:    stepID,
		Status:    status,
		ChangedAt: changedAt,
	})
}

func findBlocker(step process.StepDefinition, failureOrigin map[string]string) string {
	for _, dep := range step.DependsOn {
		if origin, ok := failureOrigin[dep]; ok {
			return origin
		}
	}
	return ""
}

func runStep(ctx context.Context, step process.StepDefinition, rc *process.RunContext) (res process.StepResult) {
	defer func() {
		if rec := recover(); rec != nil {
			errMsg := fmt.Sprintf("%s threw: %v", step.ID, rec)
			res = process.StepResult{Status: process.StatusFailed, Error: &errMsg}
		}
	}()
	return step.Body(ctx, rc)
}

func formatFailure(step process.StepDefinition, res process.StepResult) string {
	errText := string(res.Status)
	if res.Error != nil {
		errText = *res.Error
	}
	line := fmt.Sprintf("%s (%s): %s", step.ID, step.Target, errText)
	if res.Answer != nil && res.Answer.Body != nil && strings.TrimSpace(*res.Answer.Body) != "" {
		flat := strings.Join(strings.Fields(*res.Answer.Body), " ")
		if len([]rune(flat)) > FailureBodyChars {
			runes := []rune(flat)
			flat = string(runes[:FailureBodyChars]) + "…"
		}
		line += ": " + flat
	}
	return line
}

func formatLine(step process.StepDefinition, res process.StepResult) string {
	var detail string
	switch res.Status {
	case process.StatusSucceeded:
		if res.Summary == nil {
			detail = "ok"
		} else {
			detail = *res.Summary
		}
	case process.StatusSkipped, process.StatusFailed:
		if res.Error == nil {
			detail = string(res.Status)
		} else {
			detail = *res.Error
		}
	default:
		detail = string(res.Status)
	}
	return fmt.Sprintf("%s %s (%s)", step.ID, res.Status, detail)
}
