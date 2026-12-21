package schedule

// Ports of GcDeployTriggerTest and GcDeployTriggerOffTest: the trailing-edge debounce turns a
// deployment wave into one run, and the ways it declines to start one. Nothing waits for a clock:
// the timer is manual, so "the quiet period lapsed" is a method call.

import (
	"context"
	"errors"
	"maps"
	"slices"
	"sync"
	"testing"
	"time"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/gc"
)

// manualDeployTimer is ManualDeployTriggerTimer: it records every arm and cancel and fires on elapse.
type manualDeployTimer struct {
	delays        []time.Duration
	cancellations int
	pending       func()
}

func (m *manualDeployTimer) After(delay time.Duration, fn func()) func() {
	m.delays = append(m.delays, delay)
	m.pending = fn
	armed := len(m.delays)
	return func() {
		if len(m.delays) == armed && m.pending != nil {
			m.pending = nil
			m.cancellations++
		}
	}
}

func (m *manualDeployTimer) armed() bool { return m.pending != nil }

func (m *manualDeployTimer) elapse() {
	fn := m.pending
	m.pending = nil
	if fn != nil {
		fn()
	}
}

// singleFlight is an executor's single-flight rule: one active gc run at a time.
type singleFlight struct {
	mu     sync.Mutex
	active string
	runs   []startCall
}

type startCall struct {
	kind    string
	trigger process.RunTrigger
	dryRun  bool
}

func (s *singleFlight) Start(_ context.Context, kind string, trigger process.RunTrigger, dryRun bool) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.active != "" {
		return "", process.RunAlreadyActiveError(kind, s.active)
	}
	s.runs = append(s.runs, startCall{kind, trigger, dryRun})
	return "run", nil
}

func shippedGc() config.GcConfig { return config.ShippedDefaults("").Gc }

func TestTheTriggerIsOnAndTenMinutesOutOfTheBox(t *testing.T) {
	c := shippedGc()
	if !c.DeployTriggerEnabled || c.DeployTriggerQuietPeriod != 10*time.Minute {
		t.Fatalf("shipped = %v %v", c.DeployTriggerEnabled, c.DeployTriggerQuietPeriod)
	}
}

func TestAWaveOfDeploymentsCollapsesIntoOneRun(t *testing.T) {
	timer := &manualDeployTimer{}
	runs := &singleFlight{}
	trig := NewGcDeployTrigger(shippedGc(), runs, timer, nil)
	for _, app := range []string{"qits-artifacts", "qits-containers", "qits-projects", "qits-workspaces", "qits-ci"} {
		trig.OnDeploymentActive(app, "2026.905.62255", "dev")
	}
	if len(timer.delays) != 5 || timer.cancellations != 4 || !timer.armed() {
		t.Fatalf("arms=%d cancels=%d armed=%v", len(timer.delays), timer.cancellations, timer.armed())
	}
	if len(runs.runs) != 0 {
		t.Fatal("a wave that is still arriving must not be planned against")
	}
	timer.elapse()
	if !slices.Equal(runs.runs, []startCall{{gc.Kind, process.TriggerEvent, false}}) {
		t.Fatalf("runs = %+v (one EVENT run, never dry)", runs.runs)
	}
	if timer.armed() {
		t.Fatal("the fired wave is still armed")
	}
}

func TestALateEventPushesThePendingRunBackRatherThanAddingASecond(t *testing.T) {
	timer := &manualDeployTimer{}
	cfg := shippedGc()
	cfg.DeployTriggerMaxWait = 0 // the quiet period alone, as the Java trigger had it
	trig := NewGcDeployTrigger(cfg, &singleFlight{}, timer, nil)
	trig.OnDeploymentActive("qits-artifacts", "1", "dev")
	if len(timer.delays) != 1 || timer.cancellations != 0 {
		t.Fatalf("arms=%d cancels=%d", len(timer.delays), timer.cancellations)
	}
	trig.OnDeploymentActive("qits-containers", "1", "dev")
	if len(timer.delays) != 2 || timer.cancellations != 1 || !timer.armed() {
		t.Fatalf("the first event's run was not cancelled: arms=%d cancels=%d", len(timer.delays), timer.cancellations)
	}
	if !slices.Equal(timer.delays, []time.Duration{cfg.DeployTriggerQuietPeriod, cfg.DeployTriggerQuietPeriod}) {
		t.Fatalf("delays = %v", timer.delays)
	}
}

func TestABusyExecutorRearmsTheWaveInsteadOfLosingIt(t *testing.T) {
	timer := &manualDeployTimer{}
	runs := &singleFlight{active: "the-active-run"}
	trig := NewGcDeployTrigger(shippedGc(), runs, timer, nil)
	trig.OnDeploymentActive("qits-artifacts", "1", "dev")
	timer.elapse()
	if len(runs.runs) != 0 || !timer.armed() || len(timer.delays) != 2 {
		t.Fatalf("runs=%v armed=%v arms=%d: the refused wave was not re-armed", runs.runs, timer.armed(), len(timer.delays))
	}
	runs.active = ""
	timer.elapse()
	if !slices.Equal(runs.runs, []startCall{{gc.Kind, process.TriggerEvent, false}}) {
		t.Fatalf("runs = %+v", runs.runs)
	}
}

func TestADeploymentArmsNothingWhenTheTriggerOrGcIsOff(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*config.GcConfig)
	}{
		{"deploy trigger off", func(c *config.GcConfig) { c.DeployTriggerEnabled = false }},
		{"gc off", func(c *config.GcConfig) { c.Enabled = false }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := shippedGc()
			tc.edit(&cfg)
			timer := &manualDeployTimer{}
			trig := NewGcDeployTrigger(cfg, &singleFlight{}, timer, nil)
			trig.OnDeploymentActive("qits-artifacts", "2026.905.62255", "dev")
			trig.OnDeploymentActive("qits-containers", "2026.905.62255", "dev")
			if len(timer.delays) != 0 || timer.armed() {
				t.Fatalf("armed %v", timer.delays)
			}
		})
	}
}

func TestAWaveThatLapsesAfterTheTriggerWasTurnedOffStartsNothing(t *testing.T) {
	timer := &manualDeployTimer{}
	runs := &singleFlight{}
	cfg := shippedGc()
	trig := NewGcDeployTrigger(cfg, runs, timer, nil)
	trig.OnDeploymentActive("qits-artifacts", "1", "dev")
	off := cfg
	off.Enabled = false
	trig.cfg = func() config.GcConfig { return off }
	timer.elapse()
	if len(runs.runs) != 0 {
		t.Fatalf("runs = %+v", runs.runs)
	}
}

func TestAWaveThatLapsesAfterStopStartsNothing(t *testing.T) {
	timer := &manualDeployTimer{}
	runs := &singleFlight{}
	trig := NewGcDeployTrigger(shippedGc(), runs, timer, nil)
	trig.OnDeploymentActive("qits-artifacts", "1", "dev")
	fire := timer.pending
	trig.Stop()
	fire() // a timer that had already fired when Stop cancelled it
	if len(runs.runs) != 0 {
		t.Fatalf("runs = %+v", runs.runs)
	}
}

func TestStartAllRunsEachScheduleOnItsCron(t *testing.T) {
	cfg := config.ShippedDefaults("")
	cfg.Gc.Cron, cfg.Scan.Cron, cfg.SbomCheck.Cron = "* * * * * ?", "* * * * * ?", "* * * * * ?"
	starter := &fakeKinds{seen: map[string]bool{}}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := StartAll(ctx, cfg, starter, nil); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if starter.all(gc.Kind, "scan", "sbom-check") {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("not every schedule fired: %v", starter.kinds())
}

type fakeKinds struct {
	mu   sync.Mutex
	seen map[string]bool
}

func (f *fakeKinds) Start(_ context.Context, kind string, _ process.RunTrigger, _ bool) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.seen[kind] = true
	return "", errors.New("not starting anything in a test")
}

func (f *fakeKinds) all(kinds ...string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, k := range kinds {
		if !f.seen[k] {
			return false
		}
	}
	return true
}

func (f *fakeKinds) kinds() map[string]bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return maps.Clone(f.seen)
}
