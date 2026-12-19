package schedule_test

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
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
		tz   string
		want time.Time
	}{
		{"0 30 0 * * ?", "UTC", time.Date(2026, 12, 19, 0, 30, 0, 0, time.UTC)},
		{"0 15 2 * * ?", "UTC", time.Date(2026, 12, 19, 2, 15, 0, 0, time.UTC)},
		{"0 0 3 * * ?", "UTC", time.Date(2026, 12, 19, 3, 0, 0, 0, time.UTC)},
		// 5-field standard cron, ranges, steps, lists, Sunday=7, month & dow/dom filters:
		{"*/15 0 * * *", "", time.Date(2026, 12, 19, 0, 15, 0, 0, time.UTC)},
		{"0 0 1 1 ?", "UTC", time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)},        // month skip
		{"0 0 * * 7", "UTC", time.Date(2026, 12, 20, 0, 0, 0, 0, time.UTC)},      // Sunday=7 (domWild)
		{"0 0 25 12 *", "UTC", time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC)},    // dom only (dowWild)
		{"0 0 25 12 0", "UTC", time.Date(2026, 12, 20, 0, 0, 0, 0, time.UTC)},    // both dom & dow (OR)
		{"5-10/2 10 0 * * ?", "UTC", time.Date(2026, 12, 19, 0, 10, 5, 0, time.UTC)},
		{"0 0,30 1-2 * * ?", "UTC", time.Date(2026, 12, 19, 1, 0, 0, 0, time.UTC)},
	}
	for _, tc := range cases {
		spec, err := schedule.ParseCron(tc.expr, tc.tz)
		if err != nil {
			t.Fatalf("ParseCron(%q, %q): %v", tc.expr, tc.tz, err)
		}
		if got := spec.Next(base); !got.Equal(tc.want) {
			t.Errorf("Next(%q) = %v, want %v", tc.expr, got, tc.want)
		}
	}

	// Impossible date (Feb 31) returns zero time.
	impossible, err := schedule.ParseCron("0 0 31 2 ?", "UTC")
	if err != nil {
		t.Fatalf("ParseCron Feb 31: %v", err)
	}
	if got := impossible.Next(base); !got.IsZero() {
		t.Fatalf("expected zero time for Feb 31, got %v", got)
	}
}

func TestParseCronErrors(t *testing.T) {
	cases := []struct {
		expr, tz string
	}{
		{"0 0 3 * * ?", "No/Such_Zone"},
		{"0 0 3", "UTC"},
		{"60 0 0 * * ?", "UTC"},
		{"0 60 0 * * ?", "UTC"},
		{"0 0 24 * * ?", "UTC"},
		{"0 0 0 32 * ?", "UTC"},
		{"0 0 0 * 13 ?", "UTC"},
		{"0 0 0 * * 8", "UTC"},
		{"0/0 0 0 * * ?", "UTC"},
		{"a-5 0 0 * * ?", "UTC"},
		{"1-b 0 0 * * ?", "UTC"},
		{"5-1 0 0 * * ?", "UTC"},
		{"abc 0 0 * * ?", "UTC"},
	}
	for _, tc := range cases {
		if _, err := schedule.ParseCron(tc.expr, tc.tz); err == nil {
			t.Errorf("ParseCron(%q, %q) expected error", tc.expr, tc.tz)
		}
	}
}

func TestRunCronFiresSkipsConcurrentAndStopsOnCancel(t *testing.T) {
	// Zero-fire schedule exits immediately.
	impossible, _ := schedule.ParseCron("0 0 31 2 ?", "UTC")
	schedule.RunCron(context.Background(), "never", impossible, func(context.Context) {
		t.Error("impossible schedule must not fire")
	}, slog.Default())

	// Every-second schedule fires, skips while running, and stops on cancel.
	everySec, err := schedule.ParseCron("* * * * * ?", "UTC")
	if err != nil {
		t.Fatalf("ParseCron: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var count atomic.Int32
	started := make(chan struct{}, 2)
	release := make(chan struct{})
	done := make(chan struct{})

	go func() {
		defer close(done)
		schedule.RunCron(ctx, "fast", everySec, func(context.Context) {
			count.Add(1)
			select {
			case started <- struct{}{}:
			default:
			}
			<-release
		}, slog.Default())
	}()

	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("RunCron did not fire within 3s")
	}
	// Hold running across >1s so next tick triggers SKIP branch.
	time.Sleep(1150 * time.Millisecond)
	close(release)
	cancel()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("RunCron did not exit on cancel")
	}
	if count.Load() != 1 {
		t.Fatalf("expected concurrent tick to be skipped (count=1), got %d", count.Load())
	}
}

func TestStartAllAndOnceRunners(t *testing.T) {
	cfg := config.ShippedDefaults("")
	starter := &fakeStarter{}

	ctx, cancel := context.WithCancel(context.Background())
	if err := schedule.StartAll(ctx, cfg, starter, nil); err != nil {
		t.Fatalf("StartAll valid: %v", err)
	}
	cancel()

	// Invalid cron in each of the 3 schedules surfaces an error.
	badGc := cfg
	badGc.Gc.Cron = "bad"
	if err := schedule.StartAll(context.Background(), badGc, starter, slog.Default()); err == nil {
		t.Fatal("expected error for bad gc cron")
	}
	badScan := cfg
	badScan.Scan.Cron = "bad"
	if err := schedule.StartAll(context.Background(), badScan, starter, slog.Default()); err == nil {
		t.Fatal("expected error for bad scan cron")
	}
	badSbom := cfg
	badSbom.SbomCheck.Cron = "bad"
	if err := schedule.StartAll(context.Background(), badSbom, starter, slog.Default()); err == nil {
		t.Fatal("expected error for bad sbom cron")
	}

	log := slog.Default()
	// Disabled branches:
	offGc := cfg.Gc
	offGc.Enabled = false
	schedule.RunGcOnce(context.Background(), offGc, starter, log)
	offScan := cfg.Scan
	offScan.Enabled = false
	schedule.RunScanOnce(context.Background(), offScan, starter, log)
	offSbom := cfg.SbomCheck
	offSbom.Enabled = false
	schedule.RunSbomCheckOnce(context.Background(), offSbom, starter, log)
	if starter.starts != 0 {
		t.Fatalf("disabled schedules must not start runs, got %d", starter.starts)
	}

	// Success branches:
	schedule.RunGcOnce(context.Background(), cfg.Gc, starter, log)
	schedule.RunScanOnce(context.Background(), cfg.Scan, starter, log)
	schedule.RunSbomCheckOnce(context.Background(), cfg.SbomCheck, starter, log)
	if starter.starts != 3 {
		t.Fatalf("expected 3 starts, got %d", starter.starts)
	}

	// Already-active skip branches:
	starter.err = process.RunAlreadyActiveError("gc", "run-active")
	schedule.RunGcOnce(context.Background(), cfg.Gc, starter, log)
	schedule.RunScanOnce(context.Background(), cfg.Scan, starter, log)
	schedule.RunSbomCheckOnce(context.Background(), cfg.SbomCheck, starter, log)

	// Unexpected error branches:
	starter.err = errors.New("db down")
	schedule.RunGcOnce(context.Background(), cfg.Gc, starter, log)
	schedule.RunScanOnce(context.Background(), cfg.Scan, starter, log)
	schedule.RunSbomCheckOnce(context.Background(), cfg.SbomCheck, starter, log)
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
	mu     sync.Mutex
	starts int
	err    error
	last   struct {
		kind    string
		trigger process.RunTrigger
		dryRun  bool
	}
}

func (f *fakeStarter) Start(_ context.Context, kind string, trigger process.RunTrigger, dryRun bool) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.starts++
	f.last.kind = kind
	f.last.trigger = trigger
	f.last.dryRun = dryRun
	if f.err != nil {
		return "", f.err
	}
	return "run-1", nil
}

func TestGcDeployTriggerDebounceRearmStopDisabledAndRealTimer(t *testing.T) {
	cfg := config.ShippedDefaults("").Gc
	timer := &manualTimer{}
	starter := &fakeStarter{}
	trig := schedule.NewGcDeployTrigger(cfg, starter, timer, slog.Default())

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

	// Simulate generic error -> logs and does not re-arm.
	starter.err = errors.New("boom")
	timer.fire()
	if starter.starts != 2 || timer.armed != 4 {
		t.Fatalf("generic error should not re-arm: starts=%d armed=%d", starter.starts, timer.armed)
	}

	// Re-arm and succeed as EVENT, non-dry.
	starter.err = nil
	trig.OnDeploymentActive("app-d", "4", "dev")
	timer.fire()
	if starter.starts != 3 || starter.last.trigger != process.TriggerEvent || starter.last.dryRun {
		t.Fatalf("unexpected start: %+v", starter.last)
	}

	// Stop cancels any pending timer and prevents subsequent triggers.
	trig.OnDeploymentActive("app-e", "5", "dev")
	trig.Stop()
	trig.OnDeploymentActive("app-f", "6", "dev") // ignored after Stop

	// Disabled deploy trigger ignores events.
	offCfg := cfg
	offCfg.DeployTriggerEnabled = false
	offTrig := schedule.NewGcDeployTrigger(offCfg, starter, timer, slog.Default())
	armedBefore := timer.armed
	offTrig.OnDeploymentActive("app-x", "1", "dev")
	if timer.armed != armedBefore {
		t.Fatal("disabled deploy trigger should not arm timer")
	}

	// Default real timer with tiny quiet period actually fires.
	realCfg := cfg
	realCfg.DeployTriggerQuietPeriod = 15 * time.Millisecond
	realStarter := &fakeStarter{}
	realTrig := schedule.NewGcDeployTrigger(realCfg, realStarter, nil, slog.Default())
	defer realTrig.Stop()
	realTrig.OnDeploymentActive("app-real", "1", "dev")
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		realStarter.mu.Lock()
		n := realStarter.starts
		realStarter.mu.Unlock()
		if n == 1 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("real timer did not fire within 1s")
}
