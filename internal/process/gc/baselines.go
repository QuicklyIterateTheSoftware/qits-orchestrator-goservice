package gc

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/peer"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
)

// The test baselines to keep (qits-5380). The git host reads every branch and every release the pins
// keep, and answers the SHA-256 of each baseline a .ref file there names. artifacts.plan and
// artifacts.sweep hand that answer to qits-artifacts, which deletes the other baselines.
//
// The answer is optional: without it qits-artifacts keeps every baseline and collects the rest as
// usual, so no step depends on pins.baselines.
//
// It reads before tags.sweep deletes. Either order gives the same list, because a tag that is only
// young keeps no baseline, and those are the only tags a later sweep still takes. Reading first is
// the safe side: the list can then name too much, never too little.
//
// The list is about 1 MB. The run holds it whole in memory; the audit log gets its length and digest,
// in this step's answer and in the two request bodies. A run is never resumed from the log: an
// interrupted one starts again from its first step and asks the git host again.

// baselinePinsMember is the answer's name in the pins of artifacts.plan and artifacts.sweep.
const baselinePinsMember = "baselines"

type baselinePins struct {
	GeneratedAt *string  `json:"generatedAt"`
	Refs        int      `json:"refs"`
	Blobs       []string `json:"blobs"`
}

func readBaselinePins(raw json.RawMessage) (baselinePins, bool) {
	var doc baselinePins
	if json.Unmarshal(raw, &doc) != nil || doc.GeneratedAt == nil || doc.Blobs == nil {
		return baselinePins{}, false
	}
	return doc, true
}

// logged is the answer as the audit log keeps it.
func (b baselinePins) logged() string {
	raw, _ := json.Marshal(map[string]any{
		"generatedAt": b.GeneratedAt,
		"refs":        b.Refs,
		"blobs":       map[string]any{"count": len(b.Blobs), "digest": digest(strings.Join(b.Blobs, "\n"))},
	})
	return string(raw)
}

func digest(text string) string { return fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(text))) }

// baselinePins asks the git host, with the pins tags.sweep sends.
func (p *Process) baselinePins(ctx context.Context, rc *process.RunContext) process.StepResult {
	pins := string(PinsObject(rc.Answer))
	body := `{"pins":` + pins + `}`
	res := process.OfKeepSet(
		rc.Peers.PostWithTimeout(ctx, peer.TargetGithost, BaselinePinsPath, &body, p.Config.BaselinePinsCallTimeout),
		func(a peer.Answer) string { return BaselinePins(a.RawJSON) },
	)
	// tags.sweep logs the same pins whole.
	logged := fmt.Sprintf(`{"pins":{"bytes":%d,"digest":%q}}`, len(pins), digest(pins))
	res.Call.Body = &logged
	if res.Status != process.StatusSucceeded {
		return res
	}
	list, ok := readBaselinePins(res.Answer.RawJSON)
	if !ok {
		errMsg := res.Call.URL + " answered no list of baselines (generatedAt and blobs)"
		return process.StepResult{Status: process.StatusFailed, Call: res.Call, Answer: res.Answer, Error: &errMsg}
	}
	short := list.logged()
	res.Answer.Body = &short // RawJSON stays whole for the steps that send it on
	return res
}

// postPins sends the pins with the images of the nodes, and the baselines if there are any, to one of qits-artifacts' two GC calls.
func (p *Process) postPins(
	ctx context.Context,
	rc *process.RunContext,
	path string,
	summarize, problems func(peer.Answer) string,
) process.StepResult {
	now := time.Now()
	if p.Now != nil {
		now = p.Now()
	}
	pins := RegistryPinsObjectAt(rc.Answer, now)
	with := func(baselines string) string {
		out := strings.TrimSuffix(string(pins), "}")
		if len(out) > 1 {
			out += ","
		}
		return `{"pins":` + out + `"` + baselinePinsMember + `":` + baselines + `}}`
	}
	sent, logged := `{"pins":`+string(pins)+`}`, ""
	// A failed read may have left an answer too, such as an error's body.
	failure, failed := rc.Failure(StepPinsBaselines)
	raw, _ := rc.Answer(StepPinsBaselines)
	list, ok := readBaselinePins(raw)
	if ok = ok && !failed; ok {
		sent, logged = with(string(raw)), with(list.logged())
	}
	res := process.OfReport(rc.Peers.Post(ctx, peer.TargetArtifacts, path, &sent), summarize, problems)
	if ok {
		res.Call.Body = &logged
		return res
	}
	return sentWithout(res, "baseline pins", StepPinsBaselines, failure, failed)
}

// sentWithout notes on a result that its request lacked an optional pin set, and why.
func sentWithout(res process.StepResult, what, stepID, failure string, failed bool) process.StepResult {
	reason := stepID + " gave no " + what
	if failed {
		reason = stepID + " failed: " + failure
	}
	absent := "sent without " + what + " (" + reason + ")"
	if res.Status == process.StatusSucceeded {
		sum := absent
		if res.Summary != nil {
			sum = absent + "; " + *res.Summary
		}
		res.Summary = &sum
		return res
	}
	errMsg := absent
	if res.Error != nil {
		errMsg = *res.Error + "; " + absent
	}
	res.Error = &errMsg
	return res
}
