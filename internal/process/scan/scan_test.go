package scan_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/scan"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/testkit"
)

func TestScanFollowPollsUntilSucceeded(t *testing.T) {
	peers := testkit.NewFakePeers()
	peers.Answer("/maintenance/api/scans", testkit.StatusAnswer(202, `{"id":"scan-1"}`))
	peers.AnswerSequence("/maintenance/api/scans/scan-1",
		testkit.OkAnswer(`{"id":"scan-1","scope":"INTERNAL","status":"REQUESTED"}`),
		testkit.OkAnswer(`{"id":"scan-1","scope":"INTERNAL","status":"RUNNING"}`),
		testkit.OkAnswer(`{"id":"scan-1","scope":"INTERNAL","status":"SUCCEEDED"}`),
	)

	now := time.Date(2026, 12, 19, 0, 30, 0, 0, time.UTC)
	proc := scan.New(config.ScanConfig{Enabled: true, PollInterval: 10 * time.Second, FollowTimeout: time.Hour})
	proc.Now = func() time.Time { return now }
	proc.Sleeper = func(_ context.Context, d time.Duration) error {
		now = now.Add(d)
		return nil
	}

	rc := process.NewRunContext("r1", false, peers)
	steps := proc.Steps()
	reqRes := steps[0].Body(context.Background(), rc)
	if reqRes.Status != process.StatusSucceeded {
		t.Fatalf("request failed: %v", reqRes.Error)
	}
	rc.Record(scan.InternalRequest, reqRes.Answer.RawJSON, reqRes.Answer.Body)

	followRes := steps[1].Body(context.Background(), rc)
	if followRes.Status != process.StatusSucceeded {
		t.Fatalf("follow failed: %v", followRes.Error)
	}
	if followRes.Summary == nil || *followRes.Summary != "INTERNAL scan SUCCEEDED" {
		t.Fatalf("summary = %v", followRes.Summary)
	}
	if peers.CallsTo("/maintenance/api/scans/scan-1") != 3 {
		t.Fatalf("expected 3 polls, got %d", peers.CallsTo("/maintenance/api/scans/scan-1"))
	}
}

func TestScanFollowTimesOut(t *testing.T) {
	peers := testkit.NewFakePeers()
	peers.Answer("/maintenance/api/scans", testkit.StatusAnswer(202, `{"id":"scan-2"}`))
	peers.Answer("/maintenance/api/scans/scan-2", testkit.OkAnswer(`{"id":"scan-2","scope":"INTERNAL","status":"RUNNING"}`))

	now := time.Date(2026, 12, 19, 0, 30, 0, 0, time.UTC)
	proc := scan.New(config.ScanConfig{Enabled: true, PollInterval: 10 * time.Minute, FollowTimeout: 20 * time.Minute})
	proc.Now = func() time.Time { return now }
	proc.Sleeper = func(_ context.Context, d time.Duration) error {
		now = now.Add(d)
		return nil
	}

	rc := process.NewRunContext("r2", false, peers)
	steps := proc.Steps()
	reqRes := steps[0].Body(context.Background(), rc)
	rc.Record(scan.InternalRequest, reqRes.Answer.RawJSON, reqRes.Answer.Body)

	followRes := steps[1].Body(context.Background(), rc)
	if followRes.Status != process.StatusFailed {
		t.Fatalf("expected FAILED, got %s", followRes.Status)
	}
	if followRes.Error == nil || !strings.Contains(*followRes.Error, "still RUNNING after PT20M") {
		t.Fatalf("unexpected error: %v", followRes.Error)
	}
}

func TestScanErrorBranchesAndDefaultSleeper(t *testing.T) {
	proc := scan.New(config.ScanConfig{Enabled: true, PollInterval: time.Millisecond, FollowTimeout: time.Second})
	steps := proc.Steps()

	// 1. Request step transport error & non-2xx & missing scan id:
	errPeers := testkit.NewFakePeers()
	errPeers.Answer("/maintenance/api/scans", testkit.ScriptedAnswer{Error: "unreachable"})
	if res := steps[0].Body(context.Background(), process.NewRunContext("r3", false, errPeers)); res.Status != process.StatusFailed {
		t.Fatalf("expected FAILED on transport error, got %s", res.Status)
	}

	badStatus := testkit.NewFakePeers()
	badStatus.Answer("/maintenance/api/scans", testkit.StatusAnswer(500, `{"error":"boom"}`))
	if res := steps[0].Body(context.Background(), process.NewRunContext("r4", false, badStatus)); res.Status != process.StatusFailed {
		t.Fatalf("expected FAILED on 500, got %s", res.Status)
	}

	noID := testkit.NewFakePeers()
	noID.Answer("/maintenance/api/scans", testkit.StatusAnswer(202, `{}`))
	if res := steps[0].Body(context.Background(), process.NewRunContext("r5", false, noID)); res.Status != process.StatusFailed {
		t.Fatalf("expected FAILED on missing id, got %s", res.Status)
	}

	// 2. Follow step when prior step has no id, when poll fails 500, when scan status is FAILED, when interrupted:
	rcNoID := process.NewRunContext("r6", false, noID)
	if res := steps[1].Body(context.Background(), rcNoID); res.Status != process.StatusFailed {
		t.Fatalf("expected FAILED when no scan id recorded, got %s", res.Status)
	}

	rcFail := process.NewRunContext("r7", false, testkit.NewFakePeers())
	rawID := json.RawMessage(`{"id":"scan-f"}`)
	s := string(rawID)
	rcFail.Record(scan.InternalRequest, rawID, &s)
	failPeers := testkit.NewFakePeers()
	failPeers.Answer("/maintenance/api/scans/scan-f", testkit.OkAnswer(`{"id":"scan-f","scope":"INTERNAL","status":"FAILED","error":"git down"}`))
	rcFail = process.NewRunContext("r7", false, failPeers)
	rcFail.Record(scan.InternalRequest, rawID, &s)
	if res := steps[1].Body(context.Background(), rcFail); res.Status != process.StatusFailed {
		t.Fatalf("expected FAILED on scan FAILED status, got %s", res.Status)
	}

	errPollPeers := testkit.NewFakePeers()
	errPollPeers.Answer("/maintenance/api/scans/scan-f", testkit.StatusAnswer(502, `bad gateway`))
	rcPollErr := process.NewRunContext("r8", false, errPollPeers)
	rcPollErr.Record(scan.InternalRequest, rawID, &s)
	if res := steps[1].Body(context.Background(), rcPollErr); res.Status != process.StatusFailed {
		t.Fatalf("expected FAILED on 502 poll, got %s", res.Status)
	}

	// Interrupted sleep while polling:
	procInter := scan.New(config.ScanConfig{Enabled: true, PollInterval: time.Second, FollowTimeout: time.Hour})
	procInter.Sleeper = func(context.Context, time.Duration) error { return context.Canceled }
	runPeers := testkit.NewFakePeers()
	runPeers.Answer("/maintenance/api/scans/scan-f", testkit.OkAnswer(`{"id":"scan-f","scope":"INTERNAL","status":"RUNNING"}`))
	rcInter := process.NewRunContext("r9", false, runPeers)
	rcInter.Record(scan.InternalRequest, rawID, &s)
	if res := procInter.Steps()[1].Body(context.Background(), rcInter); res.Status != process.StatusFailed {
		t.Fatalf("expected FAILED on interrupted poll, got %s", res.Status)
	}

	// DefaultSleeper:
	if err := scan.DefaultSleeper(context.Background(), time.Millisecond); err != nil {
		t.Fatalf("DefaultSleeper error: %v", err)
	}
	cctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := scan.DefaultSleeper(cctx, time.Minute); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}
