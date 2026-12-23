package scan_test

// Port of ScanProcessTest: the four steps and their edges, what the requests send, and every way
// a follow ends. The wait between reads moves a fake clock, so nothing is waited out.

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
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/scan"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/testkit"
)

const scanID = "00000000-0000-4000-8000-0000000000a1"

var scanPath = scan.ScansPath + "/" + scanID

// fixture is a scan process on a moving clock: the sleeper moves it by what it was asked to wait.
type fixture struct {
	peers *testkit.FakePeers
	proc  *scan.Process
	now   time.Time
	waits []time.Duration
}

func newFixture(followTimeout time.Duration) *fixture {
	f := &fixture{peers: testkit.NewFakePeers(), now: time.Date(2026, 11, 24, 0, 30, 0, 0, time.UTC)}
	f.proc = scan.New(config.ScanConfig{Enabled: true, PollInterval: 10 * time.Second, FollowTimeout: followTimeout})
	f.proc.Now = func() time.Time { return f.now }
	f.proc.Sleeper = func(_ context.Context, d time.Duration) error {
		f.waits = append(f.waits, d)
		f.now = f.now.Add(d)
		return nil
	}
	return f
}

func (f *fixture) step(t *testing.T, id string) process.StepDefinition {
	t.Helper()
	for _, s := range f.proc.Steps() {
		if s.ID == id {
			return s
		}
	}
	t.Fatalf("no step %s", id)
	return process.StepDefinition{}
}

// requested is a context whose request step already answered the scan id.
func (f *fixture) requested() *process.RunContext {
	rc := process.NewRunContext("r-1", false, f.peers)
	answer := `{"id":"` + scanID + `"}`
	rc.Record(scan.InternalRequest, []byte(answer), &answer)
	return rc
}

func scanDoc(status, message string) string {
	msg := "null"
	if message != "" {
		msg = `"` + message + `"`
	}
	return `{"id":"` + scanID + `","scope":"INTERNAL","repository":null,"trigger":"MANUAL","status":"` + status +
		`","startedAt":"2026-11-24T00:30:00Z","finishedAt":null,"message":` + msg + `}`
}

func errOf(r process.StepResult) string {
	if r.Error == nil {
		return ""
	}
	return *r.Error
}

func TestTheFourStepsAreTwoIndependentPairsOnQitsMaintenanceAndNoneIsDryRunnable(t *testing.T) {
	p := scan.New(config.ScanConfig{})
	if p.Kind() != "scan" || p.Name() != "Manifest scan" || p.DryRunnable() || p.AgentStartable() || !strings.Contains(p.Description(), "INTERNAL") {
		t.Fatalf("process = %s %s %v %v", p.Kind(), p.Name(), p.DryRunnable(), p.AgentStartable())
	}
	steps := p.Steps()
	ids := []string{}
	for _, s := range steps {
		ids = append(ids, s.ID)
		if s.Target != peer.TargetMaintenance {
			t.Fatalf("%s targets %s", s.ID, s.Target)
		}
	}
	if !slices.Equal(ids, []string{"internal.request", "internal.follow", "external.request", "external.follow"}) {
		t.Fatalf("ids = %v", ids)
	}
	if len(steps[0].DependsOn) != 0 || !slices.Equal(steps[1].DependsOn, []string{"internal.request"}) ||
		len(steps[2].DependsOn) != 0 || !slices.Equal(steps[3].DependsOn, []string{"external.request"}) {
		t.Fatal("external must not wait on internal; each follow waits on its own request")
	}
}

func TestEachRequestQueuesTheWholeCatalogueInItsScope(t *testing.T) {
	f := newFixture(time.Hour)
	f.peers.Answer(scan.ScansPath, testkit.StatusAnswer(202, `{"id":"`+scanID+`"}`))
	rc := process.NewRunContext("r-1", false, f.peers)
	internal := f.step(t, scan.InternalRequest).Body(context.Background(), rc)
	internalCall, _ := f.peers.LastCall(scan.ScansPath)
	external := f.step(t, scan.ExternalRequest).Body(context.Background(), rc)
	externalCall, _ := f.peers.LastCall(scan.ScansPath)
	if internal.Status != process.StatusSucceeded || *internal.Summary != "queued scan "+scanID || external.Status != process.StatusSucceeded {
		t.Fatalf("internal = %+v external = %+v", internal, external)
	}
	if *internalCall.Body != `{"scope":"INTERNAL"}` || *externalCall.Body != `{"scope":"EXTERNAL"}` {
		t.Fatalf("bodies = %q %q", *internalCall.Body, *externalCall.Body)
	}
	if internal.Call.URL != "http://dev-qits-maintenance:8080/maintenance/api/scans" || internal.Call.Method != "POST" {
		t.Fatalf("call = %+v", internal.Call)
	}
}

func TestARequestThatIsNotAQueuedScanFails(t *testing.T) {
	cases := []struct {
		name   string
		answer testkit.ScriptedAnswer
		suffix string
	}{
		{"aRequestAnsweredWithoutAnIdFails", testkit.StatusAnswer(202, `{}`), "answered 202 with no scan id"},
		{"an answer that is not JSON has no id", testkit.StatusAnswer(202, `queued`), "answered 202 with no scan id"},
		{"an id that is not a string has no id", testkit.StatusAnswer(202, `{"id":7}`), "answered 202 with no scan id"},
		{"aRefusedRequestFailsWithTheStatus", testkit.StatusAnswer(403, `{"message":"no"}`), "answered 403"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(time.Hour)
			f.peers.Answer(scan.ScansPath, tc.answer)
			res := f.step(t, scan.InternalRequest).Body(context.Background(), process.NewRunContext("r-1", false, f.peers))
			if res.Status != process.StatusFailed || !strings.HasSuffix(errOf(res), tc.suffix) {
				t.Fatalf("got %s %q", res.Status, errOf(res))
			}
		})
	}
}

func TestAFollowReadsUntilTheScanSucceededWaitingThePollIntervalBetweenReads(t *testing.T) {
	f := newFixture(time.Hour)
	f.peers.AnswerSequence(scanPath,
		testkit.OkAnswer(scanDoc("REQUESTED", "")),
		testkit.OkAnswer(scanDoc("RUNNING", "")),
		testkit.OkAnswer(scanDoc("SUCCEEDED", "")))
	res := f.step(t, scan.InternalFollow).Body(context.Background(), f.requested())
	if res.Status != process.StatusSucceeded || *res.Summary != "INTERNAL scan SUCCEEDED" {
		t.Fatalf("got %+v %q", res, errOf(res))
	}
	if n := f.peers.CallsTo(scanPath); n != 3 {
		t.Fatalf("reads = %d", n)
	}
	if !slices.Equal(f.waits, []time.Duration{10 * time.Second, 10 * time.Second}) {
		t.Fatalf("waits = %v", f.waits)
	}
	if !strings.Contains(*res.Answer.Body, "SUCCEEDED") || res.Call.Method != "GET" {
		t.Fatal("the row keeps the last read")
	}
}

func TestAFollowThatEndsBadlyFailsTheStep(t *testing.T) {
	cases := []struct {
		name    string
		answers []testkit.ScriptedAnswer
		want    string
		exact   bool
		reads   int
		waits   int
	}{
		{
			name:    "aScanThatFailedFailsTheStepWithItsOwnMessage",
			answers: []testkit.ScriptedAnswer{testkit.OkAnswer(scanDoc("RUNNING", "")), testkit.OkAnswer(scanDoc("FAILED", "the git host answered 502"))},
			want:    "scan " + scanID + " FAILED: the git host answered 502", exact: true, reads: 2, waits: 1,
		},
		{
			name:    "aScanThatFailedWithoutAMessageSaysSo",
			answers: []testkit.ScriptedAnswer{testkit.OkAnswer(scanDoc("FAILED", ""))},
			want:    "scan " + scanID + " FAILED: qits-maintenance gave no message", exact: true, reads: 1,
		},
		{
			name:    "aScanStillRunningAfterTheFollowTimeoutFailsTheStepAndIsLeftAlone",
			answers: []testkit.ScriptedAnswer{testkit.OkAnswer(scanDoc("RUNNING", ""))},
			want:    "scan " + scanID + " is still RUNNING after PT30S (qits.orchestrator.scan.follow-timeout); it is left to qits-maintenance",
			exact:   true, reads: 4, waits: 3,
		},
		{
			name:    "aReadThatFailsEndsTheFollowAtOnce",
			answers: []testkit.ScriptedAnswer{testkit.StatusAnswer(404, `{"message":"no such scan"}`)},
			want:    "answered 404", reads: 1,
		},
		{
			name:    "anUnknownScanStatusFailsTheStep",
			answers: []testkit.ScriptedAnswer{testkit.OkAnswer(scanDoc("PAUSED", ""))},
			want:    "answered a scan whose status is 'PAUSED'", reads: 1,
		},
		{
			name:    "a scan without a status is absent",
			answers: []testkit.ScriptedAnswer{testkit.OkAnswer(`{"id":"` + scanID + `"}`)},
			want:    "answered a scan whose status is absent", reads: 1,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(30 * time.Second)
			f.peers.AnswerSequence(scanPath, tc.answers...)
			res := f.step(t, scan.InternalFollow).Body(context.Background(), f.requested())
			got := errOf(res)
			if res.Status != process.StatusFailed || (tc.exact && got != tc.want) || (!tc.exact && !strings.HasSuffix(got, tc.want)) {
				t.Fatalf("got %s %q, want %q", res.Status, got, tc.want)
			}
			if res.Summary != nil && strings.Contains(tc.name, "FAILED") {
				t.Fatalf("a failed scan has no summary: %q", *res.Summary)
			}
			if n := f.peers.CallsTo(scanPath); n != tc.reads {
				t.Fatalf("reads = %d, want %d", n, tc.reads)
			}
			if len(f.waits) != tc.waits {
				t.Fatalf("waits = %v, want %d", f.waits, tc.waits)
			}
			if call, _ := f.peers.LastCall(scanPath); call.Method != "GET" {
				t.Fatal("following never writes")
			}
		})
	}
}

func TestAFollowWithNoQueuedScanMakesNoCall(t *testing.T) {
	f := newFixture(time.Hour)
	res := f.step(t, scan.ExternalFollow).Body(context.Background(), process.NewRunContext("r-1", false, f.peers))
	if res.Status != process.StatusFailed || errOf(res) != "external.request handed over no scan id to follow" || res.Call != nil {
		t.Fatalf("got %+v %q", res, errOf(res))
	}
}

func TestAnInterruptedWaitEndsTheFollow(t *testing.T) {
	f := newFixture(time.Hour)
	f.peers.Answer(scanPath, testkit.OkAnswer(scanDoc("RUNNING", "")))
	f.proc.Sleeper = func(context.Context, time.Duration) error { return errors.New("shutting down") }
	res := f.step(t, scan.InternalFollow).Body(context.Background(), f.requested())
	if res.Status != process.StatusFailed || errOf(res) != "following scan "+scanID+" was interrupted while it was RUNNING" || !res.Interrupted {
		t.Fatalf("got %s %q", res.Status, errOf(res))
	}
}

func TestAFollowWithoutAClockOrSleeperUsesTheRealOnes(t *testing.T) {
	f := newFixture(time.Hour)
	f.proc.Now = nil
	f.proc.Sleeper = nil
	f.proc.Config.PollInterval = time.Millisecond
	f.peers.AnswerSequence(scanPath, testkit.OkAnswer(scanDoc("RUNNING", "")), testkit.OkAnswer(scanDoc("SUCCEEDED", "")))
	if res := f.step(t, scan.InternalFollow).Body(context.Background(), f.requested()); res.Status != process.StatusSucceeded {
		t.Fatalf("got %s %q", res.Status, errOf(res))
	}
	if err := scan.DefaultSleeper(context.Background(), 0); err != nil {
		t.Fatalf("a zero wait: %v", err)
	}
}
