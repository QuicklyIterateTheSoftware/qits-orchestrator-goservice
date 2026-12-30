package gc

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/peer"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
)

// The comparison of the two lists (qits-5958), as long as there is a qits-system: what
// qits-system says is in use, against the images of the nodes and of their agents. It names every
// difference, and has qits-artifacts plan with the new list alone what it would then do with each image
// that only qits-system names. The plan deletes nothing.
//
// In a dry run the step fails when such an image would be deleted or nobody can say, and when a machine has
// images in use that no node reports. In a real run it only says so while both lists keep. Once the nodes
// alone do, it fails there too, and artifacts.sweep then deletes nothing. A qits-system that cannot be
// reached is skipped: it is to go, and stops nothing. One that is there and has no list to give, as when a
// busy machine could not list its images, fails the step.

// What the plan with the new list alone says of an image that only qits-system names.
const (
	VerdictKept    = "KEPT"
	VerdictLost    = "LOST"    // it would be deleted
	VerdictAbsent  = "ABSENT"  // the registry does not have the tag
	VerdictUnknown = "UNKNOWN" // the plan does not say
)

// ImageDifference is one image that only qits-system names.
type ImageDifference struct {
	Image   string   `json:"image"`
	Targets []string `json:"targets"`
	Verdict string   `json:"verdict"`
	Rule    string   `json:"rule,omitempty"`
}

// ImagesComparison is the answer of the step pins.comparison.
type ImagesComparison struct {
	InBoth          int               `json:"inBoth"`
	OnlyQitsSystem  []ImageDifference `json:"onlyQitsSystem"`
	OnlyNodes       []string          `json:"onlyNodes"`
	TargetsNoNode   []string          `json:"targetsWithoutNode"`
	NodesNoTarget   []string          `json:"nodesWithoutTarget"`
	PlanProblem     string            `json:"planProblem,omitempty"`
	unreportedNodes []string          // of TargetsNoNode, those that have given a list
}

type systemImages struct {
	Pins []struct {
		Image   string          `json:"image"`
		Version string          `json:"version"`
		Targets json.RawMessage `json:"targets"`
	} `json:"pins"`
	Digests []struct {
		Image   string          `json:"image"`
		Digest  string          `json:"digest"`
		Targets json.RawMessage `json:"targets"`
	} `json:"digests"`
	Targets []struct {
		Name    string `json:"name"`
		Reading string `json:"reading"`
	} `json:"targets"`
}

// targetNames reads the two forms of a pin's targets: the names, or objects with one.
func targetNames(raw json.RawMessage) []string {
	var names []string
	if json.Unmarshal(raw, &names) == nil {
		return names
	}
	var rows []struct {
		Name string `json:"name"`
	}
	_ = json.Unmarshal(raw, &rows)
	names = nil
	for _, r := range rows {
		names = append(names, r.Name)
	}
	return names
}

func compareImages(answer func(string) (json.RawMessage, bool)) (ImagesComparison, error) {
	out := ImagesComparison{OnlyQitsSystem: []ImageDifference{}, OnlyNodes: []string{}, TargetsNoNode: []string{}, NodesNoTarget: []string{}}
	used := map[string][]string{} // image:tag or image@digest, and who uses it
	var machines systemImages
	for _, step := range []string{StepPinsRunnerImages, StepPinsImagesInUse} {
		raw, _ := answer(step)
		var doc systemImages
		if err := json.Unmarshal(raw, &doc); err != nil {
			return out, fmt.Errorf("the answer of %s cannot be compared: %w", step, err)
		}
		for _, p := range doc.Pins {
			name := p.Image + ":" + p.Version
			used[name] = append(used[name], targetNames(p.Targets)...)
		}
		for _, d := range doc.Digests {
			name := d.Image + "@" + d.Digest
			used[name] = append(used[name], targetNames(d.Targets)...)
		}
		machines.Targets = append(machines.Targets, doc.Targets...)
	}
	nodesRaw, _ := answer(StepPinsNodeImages)
	agentsRaw, _ := answer(StepPinsAgentImages)
	var nodes NodesAnswer
	var member NodesAnswer
	sent, ok := nodeImages(nodesRaw, agentsRaw)
	if !ok || json.Unmarshal(sent, &member) != nil || json.Unmarshal(nodesRaw, &nodes) != nil {
		return out, fmt.Errorf("the images of the nodes cannot be compared")
	}

	digests := map[string]bool{} // those that qits-system names too
	names := make([]string, 0, len(used))
	for name := range used {
		names = append(names, name)
	}
	slices.Sort(names)
	has := map[string]bool{}
	for _, p := range member.Pins {
		has[p.Image+":"+p.Version] = true
	}
	for _, d := range member.Digests {
		has[d] = true
	}
	for _, name := range names {
		key := name
		if _, digest, byDigest := strings.Cut(name, "@"); byDigest {
			key = digest
			digests[digest] = true
		}
		if has[key] {
			out.InBoth++
			continue
		}
		out.OnlyQitsSystem = append(out.OnlyQitsSystem, ImageDifference{Image: name, Targets: sortedNames(used[name]), Verdict: VerdictUnknown})
	}
	for name := range has {
		if _, known := used[name]; !known && !digests[name] {
			out.OnlyNodes = append(out.OnlyNodes, name)
		}
	}
	slices.Sort(out.OnlyNodes)

	reported := map[string]bool{}
	for _, n := range nodes.Nodes {
		reported[n.Name] = true
	}
	targets := map[string]bool{}
	for _, t := range machines.Targets {
		targets[t.Name] = true
		if reported[t.Name] {
			continue
		}
		out.TargetsNoNode = append(out.TargetsNoNode, t.Name)
		if t.Reading != ReadingNever {
			out.unreportedNodes = append(out.unreportedNodes, t.Name)
		}
	}
	for _, n := range nodes.Nodes {
		if !targets[n.Name] {
			out.NodesNoTarget = append(out.NodesNoTarget, n.Name)
		}
	}
	return out, nil
}

// judge takes the verdicts from the plan that qits-artifacts made with the new list alone.
func (c *ImagesComparison) judge(a peer.Answer) {
	var plan struct {
		Executable  bool     `json:"executable"`
		PinFailures []string `json:"pinFailures"`
		Types       []struct {
			Type  string         `json:"type"`
			Error *string        `json:"error"`
			Dead  []planIdentity `json:"dead"`
			Kept  []planIdentity `json:"kept"`
		} `json:"types"`
	}
	switch {
	case a.Error != nil:
		c.PlanProblem = *a.Error
	case !a.OK():
		c.PlanProblem = fmt.Sprintf("answered %d", statusOf(a))
	case len(a.RawJSON) == 0 || json.Unmarshal(a.RawJSON, &plan) != nil:
		c.PlanProblem = "the plan cannot be read"
	case !plan.Executable:
		c.PlanProblem = "qits-artifacts makes no plan from the images of the nodes alone; a version from before qits-5958 cannot (" + strings.Join(plan.PinFailures, "; ") + ")"
	}
	if c.PlanProblem != "" {
		return
	}
	verdicts := map[string]ImageDifference{}
	read := false
	for _, t := range plan.Types {
		if t.Type != "oci-images" {
			continue
		}
		if t.Error != nil {
			c.PlanProblem = "qits-artifacts could not plan the images: " + *t.Error
			return
		}
		read = true
		for _, k := range t.Kept {
			verdicts[k.name()] = ImageDifference{Verdict: VerdictKept, Rule: k.Rule}
		}
		for _, d := range t.Dead {
			verdicts[d.name()] = ImageDifference{Verdict: VerdictLost, Rule: d.Rule}
		}
	}
	if !read {
		c.PlanProblem = "the plan has no images"
		return
	}
	for i, d := range c.OnlyQitsSystem {
		v, ok := verdicts[d.Image]
		switch {
		case ok:
			c.OnlyQitsSystem[i].Verdict, c.OnlyQitsSystem[i].Rule = v.Verdict, v.Rule
		// A plan lists an image that has a tag by its tag only, so a digest may be behind one.
		case !strings.Contains(d.Image, "@"):
			c.OnlyQitsSystem[i].Verdict = VerdictAbsent
		}
	}
}

type planIdentity struct {
	Repository string `json:"repository"`
	Identity   string `json:"identity"`
	Rule       string `json:"rule"`
}

func (i planIdentity) name() string { return i.Repository + "/" + i.Identity }

func (c ImagesComparison) summary() string {
	out := fmt.Sprintf("%d images in both lists, %d only of qits-system, %d only of the nodes", c.InBoth, len(c.OnlyQitsSystem), len(c.OnlyNodes))
	for _, d := range c.OnlyQitsSystem {
		what := map[string]string{
			VerdictKept: "kept all the same", VerdictLost: "WOULD BE DELETED",
			VerdictAbsent: "not in the registry", VerdictUnknown: "NOT KNOWN whether it would be deleted",
		}[d.Verdict]
		if d.Verdict == VerdictKept && d.Rule != "" {
			what += ": " + d.Rule
		}
		out += "; only qits-system: " + d.Image
		if len(d.Targets) > 0 {
			out += " (" + strings.Join(d.Targets, ", ") + ")"
		}
		out += " — " + what
	}
	if len(c.TargetsNoNode) > 0 {
		out += "; targets that are no node: " + strings.Join(c.TargetsNoNode, ", ")
	}
	if len(c.NodesNoTarget) > 0 {
		out += "; nodes that are no target: " + strings.Join(c.NodesNoTarget, ", ")
	}
	if c.PlanProblem != "" {
		out += "; no plan with the nodes alone: " + c.PlanProblem
	}
	return out
}

// problem is why the images in use must not come from the nodes alone yet, or "".
func (c ImagesComparison) problem() string {
	var parts []string
	if c.PlanProblem != "" {
		parts = append(parts, c.PlanProblem)
	}
	for _, d := range c.OnlyQitsSystem {
		switch d.Verdict {
		case VerdictLost:
			parts = append(parts, d.Image+" is in use and would be deleted")
		case VerdictUnknown:
			parts = append(parts, d.Image+" is in use and may be deleted")
		}
	}
	for _, t := range c.unreportedNodes {
		parts = append(parts, t+" has images in use and is no node")
	}
	return strings.Join(parts, "; ")
}

// comparison is the step pins.comparison. No step depends on it: artifacts.sweep itself looks at it when the
// images in use come from the nodes alone. Then the step reads the lists of qits-system, as nothing else does.
func (p *Process) comparison(ctx context.Context, rc *process.RunContext) process.StepResult {
	alone, answerOf := fromNodesAlone(p.Config), rc.Answer
	if alone {
		read := map[string]json.RawMessage{}
		for _, src := range PinSources {
			if !ofQitsSystem(src.StepID) {
				continue
			}
			res := ReadPinSource(ctx, rc.Peers, src, p.Config.PinsRetryAttempts, p.Config.PinsRetryDelay, p.Sleeper)
			if res.Interrupted {
				return res
			}
			if res.Status != process.StatusSucceeded && (len(read) > 0 || !res.Answer.Unreached) {
				why := "the images in use come from the nodes alone, and qits-system is there but gave nothing to compare with: " + *res.Error
				res.Status, res.Error = process.StatusFailed, &why
				return res
			}
			if res.Status != process.StatusSucceeded {
				return process.Skipped("the images in use come from the nodes alone, and qits-system has nothing to compare with: " + *res.Error)
			}
			read[src.StepID] = res.Answer.RawJSON
		}
		answerOf = func(stepID string) (json.RawMessage, bool) {
			if raw, ok := read[stepID]; ok {
				return raw, true
			}
			return rc.Answer(stepID)
		}
	} else if rc.Trigger == process.TriggerEvent {
		return process.Skipped("a deployment-triggered run does not compare")
	}
	compared, err := compareImages(answerOf)
	if err != nil {
		return process.Refused(err.Error())
	}
	body := registryPinsBody(rc.Answer, true)
	asked := rc.Peers.Post(ctx, peer.TargetArtifacts, "/artifacts/api/gc/plan", &body)
	compared.judge(asked.Answer)
	raw, err := json.Marshal(compared)
	if err != nil {
		return process.Refused(err.Error())
	}
	status, answer, summary := http.StatusOK, peer.BoundBody(raw), compared.summary()
	call := asked.Call
	res := process.StepResult{Status: process.StatusSucceeded, Call: &call, Answer: &peer.Answer{HTTPStatus: &status, Body: &answer, RawJSON: raw}, Summary: &summary, Interrupted: asked.Answer.Interrupted}
	if why := compared.problem(); why != "" && (alone || rc.DryRun || res.Interrupted) {
		text := "the images in use must not come from the nodes alone: " + why
		res.Status, res.Error = process.StatusFailed, &text
	}
	return res
}
