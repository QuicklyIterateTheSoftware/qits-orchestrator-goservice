// Package scan implements qits-orchestrator's nightly manifest scan process.
package scan

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/peer"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
)

const (
	Kind            = "scan"
	InternalRequest = "internal.request"
	InternalFollow  = "internal.follow"
	ExternalRequest = "external.request"
	ExternalFollow  = "external.follow"
	ScansPath       = "/maintenance/api/scans"
)

// Sleeper waits between poll reads; tests inject a controllable sleeper.
type Sleeper func(ctx context.Context, d time.Duration) error

// DefaultSleeper sleeps for d or returns ctx.Err() if cancelled.
func DefaultSleeper(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// Process is the scan TechnicalProcess.
type Process struct {
	Config  config.ScanConfig
	Sleeper Sleeper
	Now     func() time.Time
}

// New creates a scan Process.
func New(cfg config.ScanConfig) *Process {
	return &Process{
		Config:  cfg,
		Sleeper: DefaultSleeper,
		Now:     func() time.Time { return time.Now().UTC() },
	}
}

func (p *Process) Kind() string { return Kind }
func (p *Process) Name() string { return "Manifest scan" }
func (p *Process) Description() string {
	return "Asks qits-maintenance to re-scan every repository's manifests and refresh the latest" +
		" versions: first the platform's own artifacts (INTERNAL), then everything published" +
		" elsewhere (EXTERNAL), each followed until it ends. Bumps nothing — what is out of" +
		" date is what the next release request's pre-run bumps."
}
func (p *Process) DryRunnable() bool    { return false }
func (p *Process) AgentStartable() bool { return false }

func (p *Process) Steps() []process.StepDefinition {
	return []process.StepDefinition{
		p.requestStep(InternalRequest, "Request the internal scan", "INTERNAL"),
		p.followStep(InternalFollow, "Follow the internal scan", InternalRequest),
		p.requestStep(ExternalRequest, "Request the external scan", "EXTERNAL"),
		p.followStep(ExternalFollow, "Follow the external scan", ExternalRequest),
	}
}

func (p *Process) requestStep(id, name, scope string) process.StepDefinition {
	return process.StepDefinition{
		ID:        id,
		Name:      name,
		Target:    peer.TargetMaintenance,
		DependsOn: []string{},
		Body: func(ctx context.Context, rc *process.RunContext) process.StepResult {
			return requestScan(ctx, rc, scope)
		},
	}
}

func (p *Process) followStep(id, name, requestStep string) process.StepDefinition {
	return process.StepDefinition{
		ID:        id,
		Name:      name,
		Target:    peer.TargetMaintenance,
		DependsOn: []string{requestStep},
		Body: func(ctx context.Context, rc *process.RunContext) process.StepResult {
			return p.follow(ctx, rc, requestStep)
		},
	}
}

func requestScan(ctx context.Context, rc *process.RunContext, scope string) process.StepResult {
	body := fmt.Sprintf(`{"scope":%q}`, scope)
	ex := rc.Peers.Post(ctx, peer.TargetMaintenance, ScansPath, &body)
	res := process.Of(ex, func(a peer.Answer) string { return summaryRequested(a.RawJSON) })
	if res.Status == process.StatusSucceeded && scanID(ex.Answer.RawJSON) == "" {
		status := 0
		if ex.Answer.HTTPStatus != nil {
			status = *ex.Answer.HTTPStatus
		}
		errMsg := fmt.Sprintf("%s answered %d with no scan id", ex.Call.URL, status)
		return process.StepResult{
			Status: process.StatusFailed,
			Call:   res.Call,
			Answer: res.Answer,
			Error:  &errMsg,
		}
	}
	return res
}

func (p *Process) follow(ctx context.Context, rc *process.RunContext, requestStep string) process.StepResult {
	rawReq, ok := rc.Answer(requestStep)
	id := ""
	if ok {
		id = scanID(rawReq)
	}
	if id == "" {
		return process.Refused(requestStep + " handed over no scan id to follow")
	}
	path := ScansPath + "/" + id
	nowFn := p.Now
	if nowFn == nil {
		nowFn = func() time.Time { return time.Now().UTC() }
	}
	sleeper := p.Sleeper
	if sleeper == nil {
		sleeper = DefaultSleeper
	}
	timeout := p.Config.FollowTimeout
	deadline := nowFn().Add(timeout)

	for {
		ex := rc.Peers.Get(ctx, peer.TargetMaintenance, path)
		read := process.Of(ex, func(a peer.Answer) string { return summaryFinished(a.RawJSON) })
		if read.Status != process.StatusSucceeded {
			return read
		}
		var doc struct {
			Status  *string `json:"status"`
			Message *string `json:"message"`
		}
		if len(ex.Answer.RawJSON) > 0 {
			_ = json.Unmarshal(ex.Answer.RawJSON, &doc)
		}
		status := ""
		if doc.Status != nil {
			status = *doc.Status
		}
		switch status {
		case "SUCCEEDED":
			return read
		case "FAILED":
			msg := "qits-maintenance gave no message"
			if doc.Message != nil && strings.TrimSpace(*doc.Message) != "" {
				msg = *doc.Message
			}
			return failedExchange(ex, fmt.Sprintf("scan %s FAILED: %s", id, msg))
		case "REQUESTED", "RUNNING":
			if !nowFn().Before(deadline) {
				return failedExchange(ex, fmt.Sprintf(
					"scan %s is still %s after %s (qits.orchestrator.scan.follow-timeout); it is left to qits-maintenance",
					id, status, config.FormatISODuration(timeout),
				))
			}
			if err := sleeper(ctx, p.Config.PollInterval); err != nil {
				res := failedExchange(ex, fmt.Sprintf("following scan %s was interrupted while it was %s", id, status))
				res.Interrupted = true
				return res
			}
		default:
			desc := "absent"
			if doc.Status != nil {
				desc = "'" + *doc.Status + "'"
			}
			return failedExchange(ex, fmt.Sprintf("%s answered a scan whose status is %s", ex.Call.URL, desc))
		}
	}
}

func failedExchange(ex peer.Exchange, errMsg string) process.StepResult {
	call := ex.Call
	ans := ex.Answer
	return process.StepResult{
		Status: process.StatusFailed,
		Call:   &call,
		Answer: &ans,
		Error:  &errMsg,
	}
}

func scanID(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var doc struct {
		ID string `json:"id"`
	}
	if json.Unmarshal(raw, &doc) != nil {
		return ""
	}
	return strings.TrimSpace(doc.ID)
}

func summaryRequested(raw json.RawMessage) string {
	var doc struct {
		ID string `json:"id"`
	}
	if len(raw) > 0 {
		_ = json.Unmarshal(raw, &doc)
	}
	return "queued scan " + doc.ID
}

func summaryFinished(raw json.RawMessage) string {
	var doc struct {
		Scope  string `json:"scope"`
		Status string `json:"status"`
	}
	if len(raw) > 0 {
		_ = json.Unmarshal(raw, &doc)
	}
	return doc.Scope + " scan " + doc.Status
}
