package scan_test

import (
	"context"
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
