package schedule

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/gc"
)

// Timer schedules a one-shot callback after delay and returns a cancel handle.
type Timer interface {
	After(delay time.Duration, fn func()) (cancel func())
}

// RealTimer schedules callbacks using time.AfterFunc.
type RealTimer struct{}

// After implements Timer.
func (RealTimer) After(delay time.Duration, fn func()) func() {
	t := time.AfterFunc(delay, fn)
	return func() { t.Stop() }
}

// GcDeployTrigger debounces DeploymentActive events into a single real gc run
// after QuietPeriod of silence (trailing-edge debounce), bounded by MaxWait
// from the first event in a wave so continuous deploys cannot starve GC.
type GcDeployTrigger struct {
	cfg     func() config.GcConfig
	starter Starter
	timer   Timer
	now     func() time.Time
	log     *slog.Logger

	mu       sync.Mutex
	cancel   func()
	deadline time.Time
	stopped  bool
	wanted   func() bool // asked before the start when only an interrupted run armed the timer
}

// NewGcDeployTrigger creates a GcDeployTrigger.
func NewGcDeployTrigger(cfg config.GcConfig, starter Starter, timer Timer, log *slog.Logger) *GcDeployTrigger {
	if timer == nil {
		timer = RealTimer{}
	}
	if log == nil {
		log = slog.Default()
	}
	return &GcDeployTrigger{
		cfg:     func() config.GcConfig { return cfg },
		starter: starter,
		timer:   timer,
		now:     time.Now,
		log:     log,
	}
}

// Stop cancels any armed timer so shutdown leaves no pending trigger.
func (t *GcDeployTrigger) Stop() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.stopped = true
	t.deadline = time.Time{}
	if t.cancel != nil {
		t.cancel()
		t.cancel = nil
	}
}

// OnDeploymentActive records a deployment wave and pushes the pending gc run to QuietPeriod from now,
// capped at MaxWait from the first event in the wave.
func (t *GcDeployTrigger) OnDeploymentActive(applicationName, version, environmentName string) {
	c := t.cfg()
	if !c.DeployTriggerEnabled {
		t.log.Debug("deployments are not a gc trigger here",
			"application", applicationName, "version", version, "environment", environmentName)
		return
	}
	if !c.Enabled {
		t.log.Debug("the gc process is disabled",
			"application", applicationName, "version", version, "environment", environmentName)
		return
	}
	delay := t.arm(c.DeployTriggerQuietPeriod, c.DeployTriggerMaxWait)
	t.log.Debug("armed deployment-triggered gc run",
		"application", applicationName, "version", version, "environment", environmentName,
		"delay", delay, "quietPeriod", c.DeployTriggerQuietPeriod, "maxWait", c.DeployTriggerMaxWait)
}

// OnInterruptedRun arms the pending gc run to make up for an interrupted one (qits-4829), unless one
// is armed already: the deployment that cut the run short arms it too, and one run serves both.
// wanted is asked again when the quiet period lapses.
func (t *GcDeployTrigger) OnInterruptedRun(runID string, wanted func() bool) {
	c := t.cfg()
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.stopped || t.cancel != nil {
		return
	}
	delay := t.armLocked(c.DeployTriggerQuietPeriod, c.DeployTriggerMaxWait)
	t.wanted = wanted
	t.log.Info("An interrupted gc run is run again after the quiet period.", "interruptedRunId", runID, "delay", delay)
}

func (t *GcDeployTrigger) arm(quiet, maxWait time.Duration) time.Duration {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.armLocked(quiet, maxWait)
}

func (t *GcDeployTrigger) armLocked(quiet, maxWait time.Duration) time.Duration {
	if t.stopped {
		return 0
	}
	delay := quiet
	if maxWait > 0 {
		now := t.now()
		if t.deadline.IsZero() {
			t.deadline = now.Add(maxWait)
		}
		if remaining := t.deadline.Sub(now); remaining <= 0 {
			delay = 0
		} else if remaining < delay {
			delay = remaining
		}
	}
	if t.cancel != nil {
		t.cancel()
	}
	t.wanted = nil
	t.cancel = t.timer.After(delay, t.fire)
	return delay
}

func (t *GcDeployTrigger) fire() {
	t.mu.Lock()
	t.cancel = nil
	t.deadline = time.Time{}
	stopped := t.stopped
	wanted := t.wanted
	t.wanted = nil
	t.mu.Unlock()
	if stopped {
		return
	}
	c := t.cfg()
	if !c.DeployTriggerEnabled || !c.Enabled {
		t.log.Debug("quiet period lapsed but gc trigger is disabled now; nothing started")
		return
	}
	if wanted != nil && !wanted() {
		t.log.Debug("the interrupted gc run was made up for meanwhile; nothing started")
		return
	}
	id, err := t.starter.Start(context.Background(), gc.Kind, process.TriggerEvent, false)
	if err != nil {
		var domErr *process.DomainError
		if errors.As(err, &domErr) && domErr.ActiveRunID != "" {
			t.log.Debug("a gc run is still active; re-arming deployment trigger",
				"activeRunId", domErr.ActiveRunID, "quietPeriod", c.DeployTriggerQuietPeriod)
			t.arm(c.DeployTriggerQuietPeriod, c.DeployTriggerMaxWait)
			return
		}
		t.log.Error("the deployment-triggered gc run could not be started; next deployment or cron retries", "error", err)
		return
	}
	t.log.Info("Started the deployment-triggered gc run.", "runId", id)
}
