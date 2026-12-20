package schedule

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
)

type stubTimer struct {
	armed     int
	cancels   int
	lastDelay time.Duration
	fn        func()
}

func (t *stubTimer) After(delay time.Duration, fn func()) func() {
	t.armed++
	t.lastDelay = delay
	t.fn = fn
	return func() { t.cancels++ }
}

type stubStarter struct {
	starts  int
	trigger process.RunTrigger
	dryRun  bool
}

func (s *stubStarter) Start(_ context.Context, _ string, trigger process.RunTrigger, dryRun bool) (string, error) {
	s.starts++
	s.trigger = trigger
	s.dryRun = dryRun
	return "run-1", nil
}

func TestGcDeployTriggerMaxWaitCapsStarvation(t *testing.T) {
	cfg := config.GcConfig{
		Enabled:                  true,
		DeployTriggerEnabled:     true,
		DeployTriggerQuietPeriod: 10 * time.Minute,
		DeployTriggerMaxWait:     30 * time.Minute,
	}
	timer := &stubTimer{}
	starter := &stubStarter{}
	trig := NewGcDeployTrigger(cfg, starter, timer, slog.Default())

	now := time.Date(2026, 12, 20, 18, 0, 0, 0, time.UTC)
	trig.now = func() time.Time { return now }

	// 1. First event arms full quiet period and starts max-wait deadline at t0+30m.
	trig.OnDeploymentActive("app-1", "1", "dev")
	if timer.lastDelay != 10*time.Minute {
		t.Fatalf("event 1: delay=%v, want 10m", timer.lastDelay)
	}

	// 2. Event at t0+5m still gets full quiet period (25m left until deadline).
	now = now.Add(5 * time.Minute)
	trig.OnDeploymentActive("app-2", "2", "dev")
	if timer.armed != 2 || timer.cancels != 1 || timer.lastDelay != 10*time.Minute {
		t.Fatalf("event 2: armed=%d cancels=%d delay=%v, want 2/1/10m", timer.armed, timer.cancels, timer.lastDelay)
	}

	// 3. Event at t0+25m is capped to remaining 5m of maxWait.
	now = now.Add(20 * time.Minute)
	trig.OnDeploymentActive("app-3", "3", "dev")
	if timer.lastDelay != 5*time.Minute {
		t.Fatalf("event 3: delay=%v, want 5m", timer.lastDelay)
	}

	// 4. Event at t0+30m fires immediately (delay 0).
	now = now.Add(5 * time.Minute)
	trig.OnDeploymentActive("app-4", "4", "dev")
	if timer.lastDelay != 0 {
		t.Fatalf("event 4: delay=%v, want 0", timer.lastDelay)
	}

	// 5. Firing starts a non-dry EVENT gc run and clears the wave deadline.
	timer.fn()
	if starter.starts != 1 || starter.trigger != process.TriggerEvent || starter.dryRun {
		t.Fatalf("fire: %+v", starter)
	}

	// 6. Event at t0+35m starts a fresh wave with full quiet period.
	now = now.Add(5 * time.Minute)
	trig.OnDeploymentActive("app-5", "5", "dev")
	if timer.lastDelay != 10*time.Minute {
		t.Fatalf("event 5: delay=%v, want 10m", timer.lastDelay)
	}
}
