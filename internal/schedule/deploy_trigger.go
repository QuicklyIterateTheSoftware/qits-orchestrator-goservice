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
// after QuietPeriod of silence (trailing-edge debounce).
type GcDeployTrigger struct {
	cfg     func() config.GcConfig
	starter Starter
	timer   Timer
	log     *slog.Logger

	mu      sync.Mutex
	cancel  func()
	stopped bool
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
		log:     log,
	}
}

// Stop cancels any armed timer so shutdown leaves no pending trigger.
func (t *GcDeployTrigger) Stop() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.stopped = true
	if t.cancel != nil {
		t.cancel()
		t.cancel = nil
	}
}

// OnDeploymentActive records a deployment wave and pushes the pending gc run to QuietPeriod from now.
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
	t.arm(c.DeployTriggerQuietPeriod)
	t.log.Debug("armed deployment-triggered gc run",
		"application", applicationName, "version", version, "environment", environmentName,
		"quietPeriod", c.DeployTriggerQuietPeriod)
}

func (t *GcDeployTrigger) arm(delay time.Duration) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.stopped {
		return
	}
	if t.cancel != nil {
		t.cancel()
	}
	t.cancel = t.timer.After(delay, t.fire)
}

func (t *GcDeployTrigger) fire() {
	t.mu.Lock()
	t.cancel = nil
	stopped := t.stopped
	t.mu.Unlock()
	if stopped {
		return
	}
	c := t.cfg()
	if !c.DeployTriggerEnabled || !c.Enabled {
		t.log.Debug("quiet period lapsed but gc trigger is disabled now; nothing started")
		return
	}
	id, err := t.starter.Start(context.Background(), gc.Kind, process.TriggerEvent, false)
	if err != nil {
		var domErr *process.DomainError
		if errors.As(err, &domErr) && domErr.ActiveRunID != "" {
			t.log.Debug("a gc run is still active; re-arming deployment trigger",
				"activeRunId", domErr.ActiveRunID, "quietPeriod", c.DeployTriggerQuietPeriod)
			t.arm(c.DeployTriggerQuietPeriod)
			return
		}
		t.log.Error("the deployment-triggered gc run could not be started; next deployment or cron retries", "error", err)
		return
	}
	t.log.Info("Started the deployment-triggered gc run.", "runId", id)
}
