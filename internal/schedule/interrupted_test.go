package schedule

import (
	"context"
	"slices"
	"testing"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/gc"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/scan"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/store"
)

// cutRuns are the interrupted runs nothing has made up for yet, by kind.
type cutRuns map[string]*store.OpRun

func (c cutRuns) InterruptedRun(_ context.Context, kind string) (*store.OpRun, error) {
	return c[kind], nil
}

func newInterrupted(edit func(*config.Config)) (look func(cutRuns), trig *GcDeployTrigger, timer *manualDeployTimer, runs *singleFlight) {
	cfg := config.ShippedDefaults("")
	if edit != nil {
		edit(&cfg)
	}
	timer, runs = &manualDeployTimer{}, &singleFlight{}
	trig = NewGcDeployTrigger(cfg.Gc, runs, timer, nil)
	return func(c cutRuns) { RunInterruptedOnce(context.Background(), cfg, c, runs, trig, trig.log) }, trig, timer, runs
}

func TestAnInterruptedGcRunAndTheDeploymentThatCutItAreOneRun(t *testing.T) {
	oneRun := []startCall{{gc.Kind, process.TriggerEvent, false}}
	for _, deploymentFirst := range []bool{true, false} {
		look, trig, timer, runs := newInterrupted(nil)
		cut := cutRuns{gc.Kind: {ID: "cut", Trigger: "event"}}
		if deploymentFirst {
			trig.OnDeploymentActive("qits-orchestrator-goservice", "2", "dev")
		}
		look(cut)
		look(cut) // the next look, still inside the quiet period
		if len(timer.delays) != 1 || len(runs.runs) != 0 {
			t.Fatalf("deployment first=%v: arms=%d runs=%v", deploymentFirst, len(timer.delays), runs.runs)
		}
		if !deploymentFirst {
			trig.OnDeploymentActive("qits-orchestrator-goservice", "2", "dev")
		}
		timer.elapse()
		delete(cut, gc.Kind) // that run is the later one
		look(cut)
		if timer.armed() || !slices.Equal(runs.runs, oneRun) {
			t.Fatalf("deployment first=%v: armed=%v runs=%+v", deploymentFirst, timer.armed(), runs.runs)
		}
	}
}

func TestAnInterruptedGcRunIsRunAgainWithoutADeployment(t *testing.T) {
	look, _, timer, runs := newInterrupted(nil)
	look(cutRuns{gc.Kind: {ID: "cut", Trigger: "scheduled"}})
	timer.elapse()
	if !slices.Equal(runs.runs, []startCall{{gc.Kind, process.TriggerEvent, false}}) {
		t.Fatalf("runs = %+v", runs.runs)
	}
}

func TestAnInterruptedGcRunAnotherProcessMadeUpForIsNotRunTwice(t *testing.T) {
	look, _, timer, runs := newInterrupted(nil)
	cut := cutRuns{gc.Kind: {ID: "cut", Trigger: "event"}}
	look(cut)
	delete(cut, gc.Kind) // the old process, still there, ran one within the quiet period
	timer.elapse()
	if len(runs.runs) != 0 {
		t.Fatalf("runs = %+v", runs.runs)
	}
}

func TestOtherInterruptedRunsStartAgainAsTheyWere(t *testing.T) {
	look, _, timer, runs := newInterrupted(nil)
	cut := cutRuns{
		gc.Kind:   {ID: "rehearsal", Trigger: "manual", DryRun: true},
		scan.Kind: {ID: "scan", Trigger: "scheduled"},
	}
	runs.active = "still going"
	look(cut)
	if len(runs.runs) != 0 {
		t.Fatalf("started beside an active run: %+v", runs.runs)
	}
	runs.active = ""
	look(cut)
	want := []startCall{{gc.Kind, process.TriggerManual, true}, {scan.Kind, process.TriggerScheduled, false}}
	if timer.armed() || !slices.Equal(runs.runs, want) {
		t.Fatalf("armed=%v runs=%+v, want %+v", timer.armed(), runs.runs, want)
	}
}

func TestAnInterruptedRunHeedsTheSwitches(t *testing.T) {
	cut := cutRuns{gc.Kind: {ID: "cut", Trigger: "event"}, scan.Kind: {ID: "scan", Trigger: "scheduled"}}
	look, _, timer, runs := newInterrupted(func(c *config.Config) { c.Gc.Enabled, c.Scan.Enabled = false, false })
	look(cut)
	if timer.armed() || len(runs.runs) != 0 {
		t.Fatalf("switched off: armed=%v runs=%+v", timer.armed(), runs.runs)
	}
	look, _, timer, runs = newInterrupted(func(c *config.Config) { c.Gc.DeployTriggerEnabled, c.Scan.Enabled = false, false })
	look(cut)
	if timer.armed() || !slices.Equal(runs.runs, []startCall{{gc.Kind, process.TriggerEvent, false}}) {
		t.Fatalf("deploy trigger off: armed=%v runs=%+v", timer.armed(), runs.runs)
	}
}
