package schedule_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/schedule"
)

func TestCronNextShippedExpressions(t *testing.T) {
	base := time.Date(2026, 12, 19, 0, 10, 0, 0, time.UTC)
	cases := []struct {
		expr string
		want time.Time
	}{
		{"0 30 0 * * ?", time.Date(2026, 12, 19, 0, 30, 0, 0, time.UTC)},
		{"0 15 2 * * ?", time.Date(2026, 12, 19, 2, 15, 0, 0, time.UTC)},
		{"0 0 3 * * ?", time.Date(2026, 12, 19, 3, 0, 0, 0, time.UTC)},
	}
	for _, tc := range cases {
		spec, err := schedule.ParseCron(tc.expr, "UTC")
		if err != nil {
			t.Fatalf("ParseCron(%q): %v", tc.expr, err)
		}
		if got := spec.Next(base); !got.Equal(tc.want) {
			t.Errorf("Next(%q) = %v, want %v", tc.expr, got, tc.want)
		}
	}
}

type manualTimer struct {
	mu      sync.Mutex
	fn      func()
	delay   time.Duration
	cancels int
	armed   int
}

func (m *manualTimer) After(delay time.Duration, fn func()) func() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.armed++
	m.delay = delay
	m.fn = fn
	captured := m.armed
	return func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		if m.armed == captured {
			m.fn = nil
			m.cancels++
		}
	}
}

func (m *manualTimer) fire() {
	m.mu.Lock()
	fn := m.fn
	m.fn = nil
	m.mu.Unlock()
	if fn != nil {
		fn()
	}
}

type fakeStarter struct {
	starts int
	err    error
	last   struct {
		kind    string
		trigger process.RunTrigger
		dryRun  bool
	}
}

func (f *fakeStarter) Start(_ context.Context, kind string, trigger process.RunTrigger, dryRun bool) (string, error) {
	f.starts++
	f.last.kind = kind
	f.last.trigger = trigger
	f.last.dryRun = dryRun
	if f.err != nil {
		return "", f.err
	}
	return "run-1", nil
}

func TestGcDeployTriggerDebounceAndRearm(t *testing.T) {
	cfg := config.ShippedDefaults("").Gc
	timer := &manualTimer{}
	starter := &fakeStarter{}
	trig := schedule.NewGcDeployTrigger(cfg, starter, timer, nil)

	// Wave of 3 deployments collapses into 1 armed timer.
	trig.OnDeploymentActive("app-a", "1", "dev")
	trig.OnDeploymentActive("app-b", "2", "dev")
	trig.OnDeploymentActive("app-c", "3", "dev")
	if timer.armed != 3 || timer.cancels != 2 {
		t.Fatalf("armed=%d cancels=%d, want 3/2", timer.armed, timer.cancels)
	}

	// Simulate busy gc run -> re-arms without failing.
	starter.err = process.RunAlreadyActiveError("gc", "active-1")
	timer.fire()
	if starter.starts != 1 || timer.armed != 4 {
		t.Fatalf("expected re-arm on active run: starts=%d armed=%d", starter.starts, timer.armed)
	}

	// Next fire succeeds as EVENT, non-dry.
	starter.err = nil
	timer.fire()
	if starter.starts != 2 || starter.last.trigger != process.TriggerEvent || starter.last.dryRun {
		t.Fatalf("unexpected start: %+v", starter.last)
	}
}
