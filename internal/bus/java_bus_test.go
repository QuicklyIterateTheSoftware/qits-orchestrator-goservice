package bus

// Ports of DeploymentActiveListenerTest (what arrives on the bus becomes an armed gc run, and what
// cannot be read becomes nothing) and RunEventAnnouncerTest (the two run events on the wire).

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-eventstream-golib"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/run"
)

func deploymentFrame(payload string) eventstream.Frame {
	return eventstream.Frame{
		ID:      "4e0f2b4a-7c1e-4f0a-9a1d-1f2b3c4d5e6f",
		Name:    EventDeploymentActive,
		Payload: payload,
	}
}

func TestItSubscribesToDeploymentActiveUnderAStableConsumerId(t *testing.T) {
	l := Listeners(Deps{})[0]
	if l.ConsumerID != "orchestrator-gc-on-deploy" || !slices.Equal(l.Names, []string{"DeploymentActive"}) {
		t.Fatalf("listener = %s %v", l.ConsumerID, l.Names)
	}
}

func TestARepresentativeDeploymentArmsARunWithTheThreeFieldsItNames(t *testing.T) {
	trig := &spyTrigger{}
	l := Listeners(Deps{DeployTrigger: trig})[0]
	payload := `{"applicationName":"qits-artifacts","commitSha":"8809feb1c0de","containerName":"dev-qits-artifacts",` +
		`"deploymentId":"6b1a0f5c-2d3e-4f50-8a9b-0c1d2e3f4a5b","endpoints":["http://dev-qits-artifacts:8080"],` +
		`"environmentId":"1f2e3d4c-5b6a-4798-8877-665544332211","environmentName":"dev","navigation":null,"version":"2026.905.62255"}`
	if err := l.Handle(context.Background(), nil, deploymentFrame(payload)); err != nil {
		t.Fatal(err)
	}
	want := []DeploymentActivePayload{{ApplicationName: "qits-artifacts", Version: "2026.905.62255", EnvironmentName: "dev"}}
	if !slices.Equal(trig.calls, want) {
		t.Fatalf("calls = %+v", trig.calls)
	}
}

func TestAnUnreadablePayloadIsSettledRatherThanThrown(t *testing.T) {
	var logged bytes.Buffer
	trig := &spyTrigger{}
	l := Listeners(Deps{DeployTrigger: trig, Log: slog.New(slog.NewTextHandler(&logged, nil))})[0]
	quiet := Listeners(Deps{DeployTrigger: trig})[0]
	for _, poison := range []string{"not json at all", "[1,2,3]", `"a bare string"`, ""} {
		for _, listener := range []eventstream.Listener{l, quiet} {
			if err := listener.Handle(context.Background(), nil, deploymentFrame(poison)); err != nil {
				t.Fatalf("%q was thrown back: %v", poison, err)
			}
		}
	}
	if len(trig.calls) != 0 {
		t.Fatalf("an unreadable payload armed a run: %+v", trig.calls)
	}
	if !strings.Contains(logged.String(), "unreadable payload") {
		t.Fatalf("no warning: %q", logged.String())
	}
}

var (
	runID    = "0c4b1b7e-3a52-4e0a-9f6e-6d2f8f3b9a10"
	started  = time.Date(2026, 11, 24, 3, 0, 0, 0, time.UTC)
	finished = time.Date(2026, 11, 24, 3, 7, 12, 0, time.UTC)
)

func fields(t *testing.T, payload any) map[string]any {
	t.Helper()
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	return m
}

func keys(m map[string]any) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

func TestARunTransitionIsAProcessRunChangedCarryingTheRunsFields(t *testing.T) {
	berlin := time.FixedZone("CET", 3600)
	p := fields(t, runChangedPayload(run.RunChange{
		Kind: "gc", RunID: runID, Status: process.StatusFailed, Trigger: process.TriggerEvent,
		StartedAt: started.In(berlin), FinishedAt: &finished, ChangedAt: finished,
	}))
	if !slices.Equal(keys(p), []string{"changedAt", "dryRun", "finishedAt", "kind", "runId", "startedAt", "status", "trigger"}) {
		t.Fatalf("fields = %v", keys(p))
	}
	if p["kind"] != "gc" || p["runId"] != runID || p["status"] != "FAILED" || p["trigger"] != "event" || p["dryRun"] != false ||
		p["startedAt"] != "2026-11-24T03:00:00Z" || p["finishedAt"] != "2026-11-24T03:07:12Z" {
		t.Fatalf("payload = %v", p)
	}
	if _, ok := p["eventId"]; ok {
		t.Fatal("the payload carries an identity of its own")
	}
}

func TestAnOpeningRunCarriesNoFinishTime(t *testing.T) {
	p := fields(t, runChangedPayload(run.RunChange{
		Kind: "gc", RunID: runID, Status: process.StatusRunning, Trigger: process.TriggerManual, DryRun: true,
		StartedAt: started, ChangedAt: started,
	}))
	if p["status"] != "RUNNING" || p["trigger"] != "manual" || p["dryRun"] != true || p["finishedAt"] != nil {
		t.Fatalf("payload = %v", p)
	}
}

// TestOnlyWhatSomebodyActsOnIsPublished holds this service's events to the rule beside keeps
// (qits-5566): a step of a run is progress and is none. A new name comes here together with who acts
// on it, and with how often it is sent.
func TestOnlyWhatSomebodyActsOnIsPublished(t *testing.T) {
	actedOnBy := map[string]string{
		"ProcessRunChanged": "the web app's process page and the waits of qits-workspaces; twice a run",
	}
	for name := range keeps {
		if actedOnBy[name] == "" {
			t.Errorf("%s is published, and nothing here says who acts on it", name)
		}
	}
	if len(keeps) != len(actedOnBy) {
		t.Errorf("%d names are published, %d are listed here", len(keeps), len(actedOnBy))
	}
}

// TestEveryEventIsPublishedUnderItsWireNameAndAFailedPublishIsOnlyLogged drives the bus itself:
// a disabled bus accepts the event, and one that cannot build the event is logged, not raised.
func TestEveryEventIsPublishedUnderItsWireNameAndAFailedPublishIsOnlyLogged(t *testing.T) {
	ok, err := eventstream.New(eventstream.Options{Disabled: true})
	if err != nil {
		t.Fatal(err)
	}
	var logged bytes.Buffer
	a := NewAnnouncer(slog.New(slog.NewTextHandler(&logged, nil)))
	var names []string
	a.SetObserver(func(name string) { names = append(names, name) })
	a.SetBus(ok)
	a.RunChanged(context.Background(), run.RunChange{Kind: "gc", RunID: runID, Status: process.StatusRunning, StartedAt: started, ChangedAt: started})
	if !slices.Equal(names, []string{"ProcessRunChanged"}) || logged.Len() != 0 {
		t.Fatalf("names = %v, logged = %q", names, logged.String())
	}

	broken, err := eventstream.New(eventstream.Options{Disabled: true, NamePrefix: func(context.Context) string { return "1 not a prefix" }})
	if err != nil {
		t.Fatal(err)
	}
	a.SetBus(broken)
	a.RunChanged(context.Background(), run.RunChange{Kind: "gc", RunID: runID, Status: process.StatusSucceeded, StartedAt: started, FinishedAt: &finished, ChangedAt: finished})
	if !strings.Contains(logged.String(), "failed to publish event") {
		t.Fatalf("a failed publish was not logged: %q", logged.String())
	}
	silent := NewAnnouncer(nil)
	silent.SetBus(broken)
	silent.RunChanged(context.Background(), run.RunChange{Kind: "gc", RunID: runID, Status: process.StatusSucceeded, StartedAt: started, FinishedAt: &finished, ChangedAt: finished})
}
