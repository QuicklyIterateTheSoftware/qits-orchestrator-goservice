package gc

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/peer"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
)

// Host cleanup through qits-system (qits-4263). The five host steps (usage.before, usage.after,
// containers.images, containers.volumes, containers.build-cache) list the targets once
// (GET /system/api/targets) and then ask every connected one, in turn, through its own door:
//
//	GET  /system/api/targets/{id}/docker/disk-usage
//	POST /system/api/targets/{id}/docker/gc/images | volumes | build-cache
//
// Every target gets the same body, so the same deployment pins travel to each: an image that
// only lives on a deployment host is protected there, and elsewhere the pins match nothing.
//
// The step's answer is one document naming every target with its outcome (HostAnswer). A
// disconnected target is reported and not asked; a target that fails is reported and does not
// stop the others. The step fails only when no target answered: the target list could not be
// read, no target is connected, or every connected target failed.
const (
	TargetsPath = "/system/api/targets"

	DoorDiskUsage      = "disk-usage"
	DoorGcImages       = "gc/images"
	DoorGcVolumes      = "gc/volumes"
	DoorGcBuildCache   = "gc/build-cache"
	targetDoorTemplate = "/system/api/targets/{id}/docker/"
)

// Host outcome statuses, per target, in a step's HostAnswer.
const (
	HostAnswered     = "ANSWERED"
	HostFailed       = "FAILED"
	HostDisconnected = "DISCONNECTED"
)

// TargetDoorPath is the path of one target's docker door (door is DoorDiskUsage or a DoorGc*).
func TargetDoorPath(targetID, door string) string {
	return "/system/api/targets/" + url.PathEscape(targetID) + "/docker/" + door
}

// HostTarget is what the gc reads of one row of GET /system/api/targets.
type HostTarget struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	Connected   bool   `json:"connected"`
	HostCleanup string `json:"hostCleanup"`
}

// HostOutcome is one target's part of a host step's answer.
type HostOutcome struct {
	ID          string          `json:"id"`
	Name        string          `json:"name"`
	HostCleanup string          `json:"hostCleanup,omitempty"`
	Status      string          `json:"status"`
	HTTPStatus  *int            `json:"httpStatus"`
	Report      json.RawMessage `json:"report,omitempty"`
	Error       *string         `json:"error,omitempty"`

	interrupted bool // the run's shutdown ended the call
}

// HostAnswer is a host step's answer: every listed target, in qits-system's order (by name).
type HostAnswer struct {
	Targets []HostOutcome `json:"targets"`
}

// ListTargets reads GET /system/api/targets. The error is the step's failure text when the
// list cannot be read; the exchange is returned either way so the step can record it.
func ListTargets(ctx context.Context, peers peer.Client) ([]HostTarget, peer.Exchange, error) {
	ex := peers.Get(ctx, peer.TargetSystem, TargetsPath)
	ans := ex.Answer
	if ans.Error != nil {
		return nil, ex, fmt.Errorf("%s", *ans.Error)
	}
	if !ans.OK() {
		return nil, ex, fmt.Errorf("%s answered %d", ex.Call.URL, statusOf(ans))
	}
	var targets []HostTarget
	if len(ans.RawJSON) == 0 || json.Unmarshal(ans.RawJSON, &targets) != nil {
		return nil, ex, fmt.Errorf("%s answered %d with no target list", ex.Call.URL, statusOf(ans))
	}
	return targets, ex, nil
}

// hostDoor is one host step's call: which door, how, with what body, read how.
type hostDoor struct {
	method    string
	door      string
	body      *string
	timeout   time.Duration
	summarize func(json.RawMessage) string
}

// askEveryTarget lists the targets and asks every connected one through d, in turn.
func askEveryTarget(ctx context.Context, rc *process.RunContext, d hostDoor) process.StepResult {
	targets, listed, err := ListTargets(ctx, rc.Peers)
	if err != nil {
		call := listed.Call
		ans := listed.Answer
		msg := "the target list could not be read: " + err.Error()
		return process.StepResult{Status: process.StatusFailed, Call: &call, Answer: &ans, Error: &msg, Interrupted: ans.Interrupted}
	}
	outcomes := make([]HostOutcome, 0, len(targets))
	for _, t := range targets {
		outcomes = append(outcomes, askTarget(ctx, rc.Peers, t, d))
	}
	return hostResult(rc.Peers.URL(peer.TargetSystem, targetDoorTemplate+d.door), d, outcomes)
}

// askTarget asks one target through d; a disconnected target is not asked.
func askTarget(ctx context.Context, peers peer.Client, t HostTarget, d hostDoor) HostOutcome {
	out := HostOutcome{ID: t.ID, Name: t.Name, HostCleanup: t.HostCleanup}
	if !t.Connected {
		out.Status = HostDisconnected
		return out
	}
	path := TargetDoorPath(t.ID, d.door)
	var ex peer.Exchange
	if d.method == http.MethodGet {
		ex = peers.GetWithTimeout(ctx, peer.TargetSystem, path, d.timeout)
	} else {
		ex = peers.PostWithTimeout(ctx, peer.TargetSystem, path, d.body, d.timeout)
	}
	ans := ex.Answer
	out.HTTPStatus = ans.HTTPStatus
	out.interrupted = ans.Interrupted
	switch {
	case ans.Error != nil:
		out.Status = HostFailed
		e := *ans.Error
		out.Error = &e
	case !ans.OK():
		out.Status = HostFailed
		e := fmt.Sprintf("answered %d%s", statusOf(ans), refusal(ans.RawJSON))
		out.Error = &e
	case len(ans.RawJSON) == 0:
		out.Status = HostFailed
		e := fmt.Sprintf("answered %d with no JSON report", statusOf(ans))
		out.Error = &e
	default:
		out.Status = HostAnswered
		out.Report = ans.RawJSON
	}
	return out
}

// hostResult folds the outcomes into the step's result: SUCCEEDED when at least one target
// answered, FAILED otherwise. The recorded call names the per-target door with {id}.
func hostResult(doorURL string, d hostDoor, outcomes []HostOutcome) process.StepResult {
	call := peer.Call{Method: d.method, URL: doorURL, Body: d.body}
	raw, _ := json.Marshal(HostAnswer{Targets: outcomes})
	bounded := peer.BoundBody(raw)
	answered := 0
	interrupted := false
	for _, o := range outcomes {
		interrupted = interrupted || o.interrupted
		if o.Status == HostAnswered {
			answered++
		}
	}
	ans := peer.Answer{Body: &bounded, RawJSON: raw, Truncated: false}
	if answered > 0 {
		status := http.StatusOK
		ans.HTTPStatus = &status
	}
	summary := HostSummary(outcomes, d.summarize)
	if answered == 0 {
		msg := "no target answered: " + summary
		return process.StepResult{Status: process.StatusFailed, Call: &call, Answer: &ans, Summary: &summary, Error: &msg, Interrupted: interrupted}
	}
	return process.StepResult{Status: process.StatusSucceeded, Call: &call, Answer: &ans, Summary: &summary, Interrupted: interrupted}
}

// HostSummary names every target with its outcome: "2 of 3 targets answered — lab (OWN): …;
// edge: disconnected, not asked; node-2 (NODE): failed — answered 409: …".
func HostSummary(outcomes []HostOutcome, summarize func(json.RawMessage) string) string {
	if len(outcomes) == 0 {
		return "no target is declared"
	}
	connected, answered := 0, 0
	parts := make([]string, 0, len(outcomes))
	for _, o := range outcomes {
		label := o.Name
		if label == "" {
			label = o.ID
		}
		scope := reportScope(o.Report)
		if scope == "" {
			scope = o.HostCleanup
		}
		if scope != "" {
			label += " (" + scope + ")"
		}
		switch o.Status {
		case HostDisconnected:
			parts = append(parts, label+": disconnected, not asked")
			continue
		case HostAnswered:
			answered++
			line := "answered"
			if summarize != nil {
				line = safeSummary(summarize, o.Report)
			}
			parts = append(parts, label+": "+line)
		default:
			e := "failed"
			if o.Error != nil {
				e = "failed — " + *o.Error
			}
			parts = append(parts, label+": "+e)
		}
		connected++
	}
	head := fmt.Sprintf("%d of %d %s answered", answered, len(outcomes), plural(len(outcomes), "target", "targets"))
	if connected == 0 {
		head = fmt.Sprintf("no target connected of %d", len(outcomes))
	}
	return head + " — " + strings.Join(parts, "; ")
}

func safeSummary(summarize func(json.RawMessage) string, raw json.RawMessage) (line string) {
	defer func() {
		if rec := recover(); rec != nil {
			line = fmt.Sprintf("answered; the report could not be read: %v", rec)
		}
	}()
	return summarize(raw)
}

func reportScope(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var doc struct {
		Scope string `json:"scope"`
	}
	if json.Unmarshal(raw, &doc) != nil {
		return ""
	}
	return doc.Scope
}

// refusal is ": <message>" from a qits-system error body {code, message}, or "".
func refusal(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var doc struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	}
	if json.Unmarshal(raw, &doc) != nil {
		return ""
	}
	msg := strings.TrimSpace(doc.Message)
	code := strings.TrimSpace(doc.Code)
	switch {
	case code != "" && msg != "":
		return ": " + code + " " + msg
	case msg != "":
		return ": " + msg
	case code != "":
		return ": " + code
	}
	return ""
}

func statusOf(a peer.Answer) int {
	if a.HTTPStatus == nil {
		return 0
	}
	return *a.HTTPStatus
}

func plural(n int, one, many string) string {
	if n == 1 {
		return one
	}
	return many
}
