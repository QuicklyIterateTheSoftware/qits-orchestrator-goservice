package gc_test

import (
	"context"
	"encoding/json"
	"fmt"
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

const staleURL = "http://dev-qits-projects:8080" + gc.StaleBranchesPath

func commitOf(n int) string { return fmt.Sprintf("%040x", n) }

// staleReport is an answer of qits-projects that names branches from..to of qits/qits-ci-service.
func staleReport(from, to, examined int, kept, errs string, more bool) string {
	removed := []map[string]any{}
	for n := from; n <= to; n++ {
		branch := fmt.Sprintf("ticket/qits-%d", n)
		removed = append(removed, map[string]any{"project": "qits", "repository": "qits-ci-service", "branch": branch,
			"item": fmt.Sprintf("qits-%d", n), "commit": commitOf(n), "lastCommitAt": "2026-11-01T10:00:00Z",
			"keptRef": "refs/qits/given-up/" + branch + "/" + commitOf(n)})
	}
	raw, _ := json.Marshal(map[string]any{"dryRun": false, "repositoriesExamined": 31, "branchesExamined": examined, "removed": removed,
		"kept": json.RawMessage("[" + kept + "]"), "errors": json.RawMessage("[" + errs + "]"), "more": more})
	return string(raw)
}

func named(n int) string {
	return fmt.Sprintf("qits/qits-ci-service ticket/qits-%d (qits-%d, commit %s)", n, n, commitOf(n))
}

// runStale runs the step alone, against answers in turn.
func runStale(t *testing.T, dryRun, onlyReport bool, answers ...testkit.ScriptedAnswer) (process.StepResult, *testkit.FakePeers) {
	t.Helper()
	peers := testkit.NewFakePeers()
	peers.AnswerSequence(gc.StaleBranchesPath, answers...)
	proc := gc.New(config.ShippedDefaults("").Gc)
	proc.StaleBranchesOnlyReport = onlyReport
	return gcStep(t, proc, gc.StepBranchesStale).Body(context.Background(), process.NewRunContext("run-1", dryRun, peers)), peers
}

func TestTheStaleBranchesAreRemovedUntilNothingIsLeft(t *testing.T) {
	res, peers := runStale(t, false, false,
		testkit.OkAnswer(staleReport(1, 2, 10, `{"reason":"YOUNG","count":8}`, "", true)),
		testkit.OkAnswer(staleReport(3, 3, 39, `{"reason":"NO_ITEM","count":30},{"reason":"YOUNG","count":7},{"reason":"NEW_REASON","count":1}`, "", false)))

	want := "removed 3 of 41 branches across 31 repositories in 2 calls; removed: " + named(1) + ", " + named(2) + ", " + named(3) +
		"; kept 38: 30 of no ticket or epic, 7 with a commit of the last 14 days, 1 NEW_REASON"
	if res.Status != process.StatusSucceeded || str(res.Summary) != want {
		t.Errorf("%s %q\nwant %q", res.Status, str(res.Summary), want)
	}
	if n := peers.CallsTo(gc.StaleBranchesPath); n != 2 {
		t.Errorf("%d calls", n)
	}
	if res.Call.URL != staleURL || str(res.Call.Body) != `{"dryRun":false}` {
		t.Errorf("sent %s %s", res.Call.URL, str(res.Call.Body))
	}
	// The answer has both calls' lists.
	for n := 1; n <= 3; n++ {
		if !strings.Contains(str(res.Answer.Body), `"keptRef":"refs/qits/given-up/ticket/qits-`+fmt.Sprint(n)+"/"+commitOf(n)) {
			t.Errorf("the answer lacks branch %d: %s", n, str(res.Answer.Body))
		}
	}
}

func TestTheStaleBranchesAreAskedForAgainOnlyWhileItHelps(t *testing.T) {
	const failed = `{"project":"qits","repository":"qits-ci-service","branch":"ticket/qits-9","error":"the git host did not answer"},
		{"project":"other","repository":null,"branch":null,"error":"unreadable"}`
	for name, c := range map[string]struct {
		answer string
		calls  int
		ends   string
	}{
		"never done":      {staleReport(1, 1, 5, "", "", true), gc.MaxStaleBranchCalls, "; more is left for the next run"},
		"nothing removed": {staleReport(1, 0, 5, "", "", true), 1, "removed 0 of 5 branches across 31 repositories; kept 0; more is left for the next run"},
		"errors": {staleReport(1, 1, 5, "", failed, true), 1,
			"; 2 errors: qits/qits-ci-service ticket/qits-9: the git host did not answer, other: unreadable; more is left for the next run"},
	} {
		res, peers := runStale(t, false, false, testkit.OkAnswer(c.answer))
		if n := peers.CallsTo(gc.StaleBranchesPath); n != c.calls {
			t.Errorf("%s: %d calls, want %d", name, n, c.calls)
		}
		if res.Status != process.StatusSucceeded || !strings.HasSuffix(str(res.Summary), c.ends) {
			t.Errorf("%s: %s %q", name, res.Status, str(res.Summary))
		}
	}
}

// After any failure nothing is asked again: a branch may have been deleted without its commit.
func TestAFailedCallForTheStaleBranchesIsTheLastOne(t *testing.T) {
	const lost = "The git host deleted ticket/qits-7 and does not keep its commit 00ff. Push it back within two weeks."
	first := testkit.OkAnswer(staleReport(1, 1, 5, "", "", true))
	for name, c := range map[string]struct {
		answer testkit.ScriptedAnswer
		want   string
	}{
		"not kept":     {testkit.StatusAnswer(502, `{"error":"COMMIT_NOT_KEPT","message":"`+lost+`"}`), staleURL + " answered 502: COMMIT_NOT_KEPT: " + lost},
		"unavailable":  {testkit.StatusAnswer(503, `{"message":"Nothing was changed; try again."}`), staleURL + " answered 503: Nothing was changed; try again."},
		"no JSON":      {testkit.StatusAnswer(500, "boom"), staleURL + " answered 500"},
		"another 409":  {testkit.StatusAnswer(409, `{"message":"no"}`), staleURL + " answered 409: no"},
		"older 404":    {testkit.StatusAnswer(404, "404 page not found"), staleURL + " answered 404 (a qits-projects from before qits-5441 has no such call)"},
		"older 405":    {testkit.StatusAnswer(405, ""), staleURL + " answered 405 (a qits-projects from before qits-5441 has no such call)"},
		"no answer":    {testkit.ScriptedAnswer{Error: "deadline exceeded"}, "deadline exceeded (if this call removed branches, the threads of their items name them)"},
		"not a report": {testkit.OkAnswer(`{"removed":[]}`), staleURL + " answered 200 with no report of a sweep (if this call removed branches, the threads of their items name them)"},
	} {
		t.Run(name, func(t *testing.T) {
			res, peers := runStale(t, false, false, c.answer)
			if res.Status != process.StatusFailed || str(res.Error) != c.want || res.Summary != nil || peers.CallsTo(gc.StaleBranchesPath) != 1 {
				t.Errorf("%s %q after %d calls, summary %q", res.Status, str(res.Error), peers.CallsTo(gc.StaleBranchesPath), str(res.Summary))
			}
			// The second call fails: what the first one removed stays readable.
			res, peers = runStale(t, false, false, first, c.answer)
			if res.Status != process.StatusFailed || str(res.Error) != c.want || peers.CallsTo(gc.StaleBranchesPath) != 2 {
				t.Errorf("second: %s %q after %d calls", res.Status, str(res.Error), peers.CallsTo(gc.StaleBranchesPath))
			}
			if s := str(res.Summary); !strings.Contains(s, named(1)) || !strings.HasSuffix(s, "; the call after that failed") {
				t.Errorf("second: summary %q", s)
			}
			if !strings.Contains(str(res.Answer.Body), commitOf(1)) {
				t.Errorf("second: answer %s", str(res.Answer.Body))
			}
		})
	}
}

func TestAnotherSweepOfTheStaleBranchesIsNoFailure(t *testing.T) {
	running := testkit.StatusAnswer(409, `{"error":"SWEEP_RUNNING","message":"Another call removes stale branches now. Nothing was changed."}`)
	res, peers := runStale(t, false, false, running)
	if res.Status != process.StatusSkipped || res.Skip != process.SkipPolicy || *res.Answer.HTTPStatus != 409 || res.Call == nil ||
		str(res.Error) != "another sweep removes stale branches now; this one changed nothing" || peers.CallsTo(gc.StaleBranchesPath) != 1 {
		t.Errorf("%s %q", res.Status, str(res.Error))
	}
	res, peers = runStale(t, false, false, testkit.OkAnswer(staleReport(1, 1, 5, "", "", true)), running)
	if res.Status != process.StatusSucceeded || res.Error != nil || peers.CallsTo(gc.StaleBranchesPath) != 2 || !strings.Contains(str(res.Summary), named(1)) ||
		!strings.HasSuffix(str(res.Summary), "; stopped, because another sweep removes stale branches now") {
		t.Errorf("second: %s %q %q", res.Status, str(res.Summary), str(res.Error))
	}
}

// A dry run, and every run while the step only reports, asks once and for a dry run.
func TestTheStaleBranchesAreOnlyReported(t *testing.T) {
	const note = "; nothing removed, this step only reports for now"
	answer := staleReport(1, 12, 340, `{"reason":"ITEM_OPEN","count":328}`, "", true)
	for _, c := range []struct{ dryRun, onlyReport bool }{{true, false}, {false, true}, {true, true}} {
		res, peers := runStale(t, c.dryRun, c.onlyReport, testkit.OkAnswer(answer))
		head := "would remove 12 of 340 branches across 31 repositories"
		if c.onlyReport {
			head += note
		}
		s := str(res.Summary)
		if res.Status != process.StatusSucceeded || !strings.HasPrefix(s, head+"; would remove: "+named(1)+", ") || !strings.Contains(s, named(12)) ||
			!strings.HasSuffix(s, "; kept 328: 328 of an unfinished item; not every branch was looked at, the time of the call was over") {
			t.Errorf("%+v: %s %q", c, res.Status, s)
		}
		if strings.Contains(s, note) != c.onlyReport {
			t.Errorf("%+v: %q", c, s)
		}
		if peers.CallsTo(gc.StaleBranchesPath) != 1 || str(res.Call.Body) != `{"dryRun":true}` || str(res.Answer.Body) != answer {
			t.Errorf("%+v: %d calls, sent %s", c, peers.CallsTo(gc.StaleBranchesPath), str(res.Call.Body))
		}
	}
}

// 400 branches with long names are stored whole; the summary names the first ones.
func TestAReportOfManyStaleBranchesIsStoredWhole(t *testing.T) {
	long := strings.ReplaceAll(staleReport(1, 400, 2600, "", "", false), "ticket/qits-", "ticket/a-project-with-a-long-name-"+strings.Repeat("x", 60)+"-")
	raw := peer.BoundBody([]byte(long)) // as internal/peer stores it
	if raw != long || len(raw) > peer.ResponseLimitBytes/3 {
		t.Errorf("%d bytes of %d", len(raw), peer.ResponseLimitBytes)
	}
	res, _ := runStale(t, false, true, testkit.OkAnswer(long))
	if str(res.Answer.Body) != long || strings.Count(str(res.Summary), ", commit ") != gc.NamedBranches ||
		!strings.Contains(str(res.Summary), ", and 380 more in the answer; kept 0") {
		t.Errorf("summary %q", str(res.Summary))
	}
}

// timed notes how long each POST may take, and can end the run after one.
type timed struct {
	*testkit.FakePeers
	timeouts []time.Duration
	cut      bool
}

func (p *timed) PostWithTimeout(ctx context.Context, target, path string, body *string, timeout time.Duration) peer.Exchange {
	p.timeouts = append(p.timeouts, timeout)
	ex := p.FakePeers.PostWithTimeout(ctx, target, path, body, timeout)
	if p.cut && len(p.timeouts) == 2 {
		msg := "was interrupted"
		ex.Answer = peer.Answer{Error: &msg, Interrupted: true}
	}
	return ex
}

func TestTheStaleBranchCallHasItsOwnTimeAndAnInterruptionKeepsWhatWasRemoved(t *testing.T) {
	peers := &timed{FakePeers: testkit.NewFakePeers(), cut: true}
	peers.Answer(gc.StaleBranchesPath, testkit.OkAnswer(staleReport(1, 1, 5, "", "", true)))
	proc := gc.New(config.ShippedDefaults("").Gc)
	proc.StaleBranchesOnlyReport = false
	res := gcStep(t, proc, gc.StepBranchesStale).Body(context.Background(), process.NewRunContext("run-1", false, peers))
	if !slices.Equal(peers.timeouts, []time.Duration{3 * time.Minute, 3 * time.Minute}) {
		t.Errorf("timeouts %v", peers.timeouts)
	}
	if !res.Interrupted || !strings.Contains(str(res.Summary), named(1)) || !strings.Contains(str(res.Answer.Body), commitOf(1)) {
		t.Errorf("%+v %q", res, str(res.Summary))
	}
}

func TestAFailedStaleBranchStepStopsNoOtherStep(t *testing.T) {
	peers := healthyPeers()
	peers.Answer(gc.StaleBranchesPath, testkit.StatusAnswer(502, `{"error":"COMMIT_NOT_KEPT","message":"lost"}`))
	run := runGc(t, peers, false)
	if !run.failed || run.status(gc.StepBranchesStale) != process.StatusFailed {
		t.Errorf("branches.stale = %s", run.status(gc.StepBranchesStale))
	}
	assertEveryOtherStepSucceeded(t, run, gc.StepBranchesStale)

	// Nor does it wait for the sweep of the merged branches.
	peers = healthyPeers()
	peers.Answer(pBranches, testkit.StatusAnswer(500, `{}`))
	assertEveryOtherStepSucceeded(t, runGc(t, peers, false), gc.StepBranchesSweep)
}
