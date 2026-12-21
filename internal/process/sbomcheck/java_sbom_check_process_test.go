package sbomcheck_test

// Port of SbomCheckProcessTest: one step, one body-less POST with its own read timeout, and a
// summary read off the report.

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/peer"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/sbomcheck"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/testkit"
)

const checkTimeout = 15 * time.Minute

const report = `{"ranAt":"2026-11-24T02:15:00Z","filed":true,` +
	`"entries":[{"project":"qits","repository":"qits-ci-service","ecosystem":"maven","name":"eu.wohlben.qits:qits-ci","version":"1","reason":"MISSING"},` +
	`{"project":"qits","repository":"qits-ci-service","ecosystem":"maven","name":"eu.wohlben.qits:qits-ci","version":"2","reason":"FAILED"}],` +
	`"warnings":["one row carried no project"],` +
	`"tickets":[{"project":"qits","ecosystem":"maven","name":"eu.wohlben.qits:qits-ci","ticketSlug":"qits-703","versions":["1","2"]}]}`

// timedPeers also remembers the read timeout each POST asked for.
type timedPeers struct {
	*testkit.FakePeers
	timeouts []time.Duration
}

func (p *timedPeers) PostWithTimeout(ctx context.Context, target, path string, body *string, timeout time.Duration) peer.Exchange {
	p.timeouts = append(p.timeouts, timeout)
	return p.FakePeers.PostWithTimeout(ctx, target, path, body, timeout)
}

func check(peers peer.Client) process.StepResult {
	p := sbomcheck.New(config.SbomCheckConfig{Enabled: true, CallTimeout: checkTimeout})
	return p.Steps()[0].Body(context.Background(), process.NewRunContext("r-1", false, peers))
}

func TestOneStepOnQitsMaintenanceAndNoDryRun(t *testing.T) {
	p := sbomcheck.New(config.SbomCheckConfig{Enabled: true, CallTimeout: checkTimeout})
	if p.Kind() != "sbom-check" || p.Name() != "SBOM check" || p.DryRunnable() || p.AgentStartable() || !strings.Contains(p.Description(), "SBOM") {
		t.Fatalf("process = %s %s %v %v", p.Kind(), p.Name(), p.DryRunnable(), p.AgentStartable())
	}
	steps := p.Steps()
	if len(steps) != 1 || steps[0].ID != "check" || steps[0].Target != peer.TargetMaintenance || steps[0].DependsOn == nil || len(steps[0].DependsOn) != 0 {
		t.Fatalf("steps = %+v", steps)
	}
}

func TestTheCheckIsABodylessPostWithItsOwnTimeoutAndTheReportIsTheSummary(t *testing.T) {
	peers := &timedPeers{FakePeers: testkit.NewFakePeers()}
	peers.Answer(sbomcheck.RunsPath, testkit.StatusAnswer(202, report))
	res := check(peers)
	if res.Status != process.StatusSucceeded || *res.Summary != "2 versions without a usable SBOM, 1 ticket open, 1 warning" {
		t.Fatalf("got %+v", res)
	}
	if res.Call.Method != "POST" || res.Call.URL != "http://dev-qits-maintenance:8080/maintenance/api/sbom-check/runs" || res.Call.Body != nil {
		t.Fatalf("call = %+v", res.Call)
	}
	if !slices.Equal(peers.timeouts, []time.Duration{checkTimeout}) {
		t.Fatalf("timeouts = %v", peers.timeouts)
	}
}

func TestAReportOnlyRunSaysItFiledNothing(t *testing.T) {
	peers := testkit.NewFakePeers()
	peers.Answer(sbomcheck.RunsPath, testkit.StatusAnswer(202, `{"ranAt":"2026-11-24T02:15:00Z","filed":false,"entries":[],"warnings":[],"tickets":[]}`))
	res := check(peers)
	if res.Status != process.StatusSucceeded || *res.Summary != "0 versions without a usable SBOM, 0 tickets open, 0 warnings (report only: no tickets filed)" {
		t.Fatalf("got %+v", res)
	}
}

func TestAnUnreachableArtifactsRegistryIsAFailedStep(t *testing.T) {
	peers := testkit.NewFakePeers()
	peers.Answer(sbomcheck.RunsPath, testkit.StatusAnswer(502, `{"message":"qits-artifacts could not be asked"}`))
	res := check(peers)
	if res.Status != process.StatusFailed || res.Error == nil || !strings.HasSuffix(*res.Error, "answered 502") {
		t.Fatalf("got %+v", res)
	}
	if !strings.Contains(*res.Answer.Body, "could not be asked") {
		t.Fatal("the row keeps the answer")
	}
}
