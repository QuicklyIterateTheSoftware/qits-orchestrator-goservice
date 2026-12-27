package gc

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/peer"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
)

// The stale branches of finished work items (qits-5441). qits-projects decides which these are,
// deletes them and keeps their last commits. One call ends at its limit or after 90 seconds with
// more:true, and the next one starts from the beginning.

// staleBranchesOnlyReport: when true, branches.stale removes nothing, also in a real run. Set it to
// true before qits-githost goes back to a version from before qits-5025: that one deletes a branch
// without keeping its last commit.
const staleBranchesOnlyReport = false

const (
	// StaleBranchesPath is qits-projects' door.
	StaleBranchesPath = "/projects/api/work/stale-branches/sweep"
	// MaxStaleBranchCalls is how often one run asks; what is left waits for the next run.
	MaxStaleBranchCalls = 5
	// NamedBranches is how many branches the summary names; the answer has them all. The summary
	// outlives the answer (README.md, How long runs are kept).
	NamedBranches = 20
)

type staleBranchReport struct {
	RepositoriesExamined int `json:"repositoriesExamined"`
	BranchesExamined     int `json:"branchesExamined"`
	Removed              []struct {
		Project    string `json:"project"`
		Repository string `json:"repository"`
		Branch     string `json:"branch"`
		Item       string `json:"item"`
		Commit     string `json:"commit"`
	} `json:"removed"`
	Kept []struct {
		Reason string `json:"reason"`
		Count  int    `json:"count"`
	} `json:"kept"`
	Errors []struct {
		Project    string `json:"project"`
		Repository string `json:"repository"`
		Branch     string `json:"branch"`
		Error      string `json:"error"`
	} `json:"errors"`
	More *bool `json:"more"`
}

// keptBranch says why a branch stays, after a count.
var keptBranch = map[string]string{
	"NO_ITEM":         "of no ticket or epic",
	"AMBIGUOUS_NAME":  "with a name that fits two projects",
	"MERGED":          "with nothing that main lacks",
	"ITEM_OPEN":       "of an unfinished item",
	"YOUNG":           "with a commit of the last 14 days",
	"OLDER_THAN_ITEM": "with no commit since their item was created",
	"TAKEN_BACK":      "taken back after a removal",
	"AGENT":           "with an agent at work",
	"IN_RELEASE":      "in an open release request",
	"MOVED":           "changed during the sweep",
	"CANNOT_KEEP":     "with a name for which the git host cannot confirm a kept commit",
	"REFUSED":         "that the git host refuses to delete",
	"UNREADABLE":      "that could not be judged",
}

// askedStale is one call of the step, as the step's answer holds it when there were several.
type askedStale struct {
	HTTPStatus *int            `json:"httpStatus"`
	Answer     json.RawMessage `json:"answer,omitempty"`
	Error      *string         `json:"error,omitempty"`
}

// staleBranches asks until nothing is left. It never asks again after a call that failed: that one
// may have deleted a branch whose commit is not kept (502 COMMIT_NOT_KEPT), or still be at work.
func (p *Process) staleBranches(ctx context.Context, rc *process.RunContext) process.StepResult {
	dryRun := rc.DryRun || p.StaleBranchesOnlyReport
	body := fmt.Sprintf(`{"dryRun":%t}`, dryRun)
	var asked []askedStale
	var total staleBranchReport // removed by all calls; the rest is the last one's
	for {
		ex := rc.Peers.PostWithTimeout(ctx, peer.TargetProjects, StaleBranchesPath, &body, p.Config.StaleBranchesCallTimeout)
		res := process.Of(ex, func(peer.Answer) string { return "" })
		asked = append(asked, askedStale{HTTPStatus: ex.Answer.HTTPStatus, Answer: ex.Answer.RawJSON, Error: ex.Answer.Error})
		var report staleBranchReport
		if res.Status == process.StatusSucceeded &&
			(json.Unmarshal(ex.Answer.RawJSON, &report) != nil || report.Removed == nil || report.More == nil) {
			msg := fmt.Sprintf("%s answered %d with no report of a sweep", ex.Call.URL, statusOf(ex.Answer))
			res.Status, res.Error = process.StatusFailed, &msg
		}
		res.Summary = nil
		if len(asked) > 1 {
			raw, _ := json.Marshal(map[string]any{"calls": asked})
			bounded := peer.BoundBody(raw)
			res.Answer.RawJSON, res.Answer.Body = raw, &bounded
		}
		if res.Status != process.StatusSucceeded {
			return staleBranchesEnded(res, ex.Answer, total, len(asked)-1, dryRun)
		}

		report.BranchesExamined += len(total.Removed) // they are gone, so this call did not see them
		report.Removed = append(total.Removed, report.Removed...)
		added := len(report.Removed) - len(total.Removed)
		total = report
		if !dryRun && *total.More && added > 0 && len(total.Errors) == 0 && len(asked) < MaxStaleBranchCalls {
			continue
		}
		summary := p.staleBranchesSummary(total, len(asked), dryRun)
		res.Summary = &summary
		return res
	}
}

// staleBranchesEnded is the result after a call without a report; done calls before it had one.
func staleBranchesEnded(res process.StepResult, ans peer.Answer, total staleBranchReport, done int, dryRun bool) process.StepResult {
	var said struct {
		Error   string `json:"error"`
		Message string `json:"message"`
	}
	_ = json.Unmarshal(ans.RawJSON, &said)
	status := statusOf(ans)
	if status == http.StatusConflict && said.Error == "SWEEP_RUNNING" {
		// Nothing is wrong: another call does this very work, and this one changed nothing.
		if done == 0 {
			skipped := process.Skipped("another sweep removes stale branches now; this one changed nothing")
			skipped.Call, skipped.Answer = res.Call, res.Answer
			return skipped
		}
		ok := http.StatusOK
		res.Answer.HTTPStatus = &ok
		summary := staleBranchesLine(total, done, dryRun, "") + "; stopped, because another sweep removes stale branches now"
		res.Status, res.Error, res.Summary = process.StatusSucceeded, nil, &summary
		return res
	}
	msg := *res.Error
	for _, part := range []string{said.Error, said.Message} {
		if part = strings.TrimSpace(part); part != "" {
			msg += ": " + part
		}
	}
	switch {
	case status == http.StatusNotFound || status == http.StatusMethodNotAllowed:
		msg += " (a qits-projects from before qits-5441 has no such call)"
	case !dryRun && (ans.Error != nil || ans.OK()):
		msg += " (if this call removed branches, the threads of their items name them)"
	}
	res.Error = &msg
	if done > 0 {
		summary := staleBranchesLine(total, done, dryRun, "") + "; the call after that failed"
		res.Summary = &summary
	}
	return res
}

func (p *Process) staleBranchesSummary(r staleBranchReport, calls int, dryRun bool) string {
	note := ""
	if p.StaleBranchesOnlyReport {
		note = "; nothing removed, this step only reports for now"
	}
	line := staleBranchesLine(r, calls, dryRun, note)
	switch {
	case !*r.More:
	case dryRun:
		line += "; not every branch was looked at, the time of the call was over"
	default:
		line += "; more is left for the next run"
	}
	return line
}

// staleBranchesLine names what went, with all it takes to find a branch again.
func staleBranchesLine(r staleBranchReport, calls int, dryRun bool, note string) string {
	verb := "removed"
	if dryRun {
		verb = "would remove"
	}
	var b strings.Builder
	// A removal that an earlier sweep began is in removed and not counted as examined.
	examined := max(r.BranchesExamined, len(r.Removed))
	fmt.Fprintf(&b, "%s %d of %d %s across %d %s", verb, len(r.Removed), examined, plural(examined, "branch", "branches"),
		r.RepositoriesExamined, plural(r.RepositoriesExamined, "repository", "repositories"))
	if calls > 1 {
		fmt.Fprintf(&b, " in %d calls", calls)
	}
	b.WriteString(note)
	named := make([]string, 0, NamedBranches+1)
	for i, s := range r.Removed {
		if i == NamedBranches {
			named = append(named, fmt.Sprintf("and %d more in the answer", len(r.Removed)-i))
			break
		}
		named = append(named, fmt.Sprintf("%s/%s %s (%s, commit %s)", s.Project, s.Repository, s.Branch, s.Item, s.Commit))
	}
	if len(named) > 0 {
		b.WriteString("; " + verb + ": " + strings.Join(named, ", "))
	}
	kept, why := 0, make([]string, 0, len(r.Kept))
	for _, k := range r.Kept {
		words, ok := keptBranch[k.Reason]
		if !ok {
			words = k.Reason
		}
		kept += k.Count
		why = append(why, fmt.Sprintf("%d %s", k.Count, words))
	}
	fmt.Fprintf(&b, "; kept %d", kept)
	if len(why) > 0 {
		b.WriteString(": " + strings.Join(why, ", "))
	}
	if n := len(r.Errors); n > 0 {
		texts := make([]string, 0, NamedClients+1)
		for i, e := range r.Errors {
			if i == NamedClients {
				texts = append(texts, "…")
				break
			}
			at := e.Project
			if e.Repository != "" {
				at += "/" + e.Repository
			}
			if e.Branch != "" {
				at += " " + e.Branch
			}
			texts = append(texts, at+": "+e.Error)
		}
		fmt.Fprintf(&b, "; %d %s: %s", n, plural(n, "error", "errors"), strings.Join(texts, ", "))
	}
	return b.String()
}
