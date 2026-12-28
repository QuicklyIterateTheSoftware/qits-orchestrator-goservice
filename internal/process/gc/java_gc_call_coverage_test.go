package gc_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/peer"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/gc"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/testkit"
)

// Ported from GcCallCoverageTest: the parts that are gc's own behaviour. Which call has which pact
// row is internal/contracts' Guard; what is left here is the retry rule and the step targets.

// The one exception to "one call per step": a pin read whose peer answers 503 is asked again with
// the configured wait between asks, and nothing but a 503 earns a second ask.
func TestJavaGcAPinReadIsAskedAgainOnlyOnA503AndWaitsTheConfiguredDelay(t *testing.T) {
	cfg := config.ShippedDefaults("").Gc
	if cfg.PinsRetryAttempts != 6 || cfg.PinsRetryDelay != 30*time.Second {
		t.Fatalf("shipped retry = %d × %s, want 6 × 30s", cfg.PinsRetryAttempts, cfg.PinsRetryDelay)
	}
	proc := gc.New(cfg)
	var waits []time.Duration
	proc.Sleeper = func(_ context.Context, d time.Duration) error {
		waits = append(waits, d)
		return nil
	}
	step := gcStep(t, proc, gc.StepPinsDependencies)

	peers := testkit.NewFakePeers()
	peers.Answer("/maintenance/api/pins", testkit.StatusAnswer(503, `{"message":"not complete yet"}`))
	res := step.Body(context.Background(), process.NewRunContext("run-1", false, peers))
	if peers.CallsTo("/maintenance/api/pins") != 6 || !slices.Equal(waits, slices.Repeat([]time.Duration{30 * time.Second}, 5)) {
		t.Fatalf("asks=%d waits=%v", peers.CallsTo("/maintenance/api/pins"), waits)
	}
	if res.Status != process.StatusFailed || !strings.HasSuffix(str(res.Error), "/maintenance/api/pins answered 503 (6 attempts, 30s apart)") {
		t.Fatalf("result = %s %q", res.Status, str(res.Error))
	}

	peers.Reset()
	waits = nil
	peers.Answer("/maintenance/api/pins", testkit.StatusAnswer(502, `{}`))
	res = step.Body(context.Background(), process.NewRunContext("run-2", false, peers))
	if peers.CallsTo("/maintenance/api/pins") != 1 || len(waits) != 0 || !strings.HasSuffix(str(res.Error), "answered 502") {
		t.Fatalf("a 502 is not asked again: asks=%d waits=%v err=%q", peers.CallsTo("/maintenance/api/pins"), waits, str(res.Error))
	}
}

// An interrupted wait stops the asking, and the last read is the verdict.
func TestJavaGcAnInterruptedWaitStopsAsking(t *testing.T) {
	proc := gc.New(config.ShippedDefaults("").Gc)
	proc.Sleeper = func(context.Context, time.Duration) error { return errors.New("shutting down") }
	peers := testkit.NewFakePeers()
	peers.Answer("/maintenance/api/pins", testkit.StatusAnswer(503, `{}`))

	res := gcStep(t, proc, gc.StepPinsDependencies).Body(context.Background(), process.NewRunContext("run-1", false, peers))
	if peers.CallsTo("/maintenance/api/pins") != 1 || res.Status != process.StatusFailed || !strings.HasSuffix(str(res.Error), "answered 503") {
		t.Fatalf("asks=%d result=%s %q", peers.CallsTo("/maintenance/api/pins"), res.Status, str(res.Error))
	}
}

// Every peer target is called by some gc step, and each pin source reads its own peer.
func TestJavaGcEveryPeerIsCalledBySomeStep(t *testing.T) {
	var targets []string
	for _, s := range gc.New(config.ShippedDefaults("").Gc).Steps() {
		if !slices.Contains(targets, s.Target) {
			targets = append(targets, s.Target)
		}
	}
	want := []string{
		peer.TargetSystem, peer.TargetArtifacts, peer.TargetDeployments, peer.TargetMaintenance,
		peer.TargetWorkspaces, peer.TargetProjects, peer.TargetGithost, peer.TargetIdp, peer.TargetToggles, peer.TargetNodes,
	}
	slices.Sort(targets)
	slices.Sort(want)
	if !slices.Equal(targets, want) {
		t.Errorf("gc step targets = %v, want %v", targets, want)
	}
	for _, src := range gc.PinSources {
		if got := gcStep(t, gc.New(config.ShippedDefaults("").Gc), src.StepID).Target; got != src.Target {
			t.Errorf("%s targets %s, its source reads %s", src.StepID, got, src.Target)
		}
	}
}
