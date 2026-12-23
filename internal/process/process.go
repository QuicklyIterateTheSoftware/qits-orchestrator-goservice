// Package process defines the technical process abstraction, run statuses,
// triggers, step definitions, step results, run context, and domain errors.
package process

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strings"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/peer"
)

// RunStatus is the status vocabulary shared by runs and steps.
type RunStatus string

const (
	StatusPending   RunStatus = "PENDING"
	StatusRunning   RunStatus = "RUNNING"
	StatusSucceeded RunStatus = "SUCCEEDED"
	StatusFailed    RunStatus = "FAILED"
	StatusSkipped   RunStatus = "SKIPPED"
	// StatusInterrupted is a run, and the step it was in, that its own process's shutdown cut short
	// (qits-4829). It is not a failure, and the next process runs it again.
	StatusInterrupted RunStatus = "INTERRUPTED"
)

// RunTrigger is what started a run.
type RunTrigger string

const (
	TriggerManual    RunTrigger = "manual"
	TriggerScheduled RunTrigger = "scheduled"
	TriggerEvent     RunTrigger = "event"
)

// SkipKind distinguishes a policy skip (dry run) from a cascading failure skip.
type SkipKind string

const (
	SkipNone    SkipKind = ""
	SkipPolicy  SkipKind = "POLICY"
	SkipFailure SkipKind = "FAILURE"
)

// DomainError is a refusal carrying an HTTP status code and operator message.
type DomainError struct {
	Status      int
	Message     string
	ActiveRunID string // populated for RunAlreadyActiveError
}

func (e *DomainError) Error() string { return e.Message }

// NoSuchProcessError is a 404 for an unknown process kind.
func NoSuchProcessError(kind string) *DomainError {
	return &DomainError{Status: http.StatusNotFound, Message: fmt.Sprintf("no technical process of kind '%s'", kind)}
}

// NoSuchRunError is a 404 for an unknown or malformed run id.
func NoSuchRunError(id string) *DomainError {
	return &DomainError{Status: http.StatusNotFound, Message: fmt.Sprintf("no run '%s'", id)}
}

// NoSuchStepError is a 404 when a run has no step with stepId.
func NoSuchStepError(runID, stepID string) *DomainError {
	return &DomainError{Status: http.StatusNotFound, Message: fmt.Sprintf("run '%s' has no step '%s'", runID, stepID)}
}

// DryRunNotOfferedError is a 400 when dryRun=true is asked of a process without dry-run support.
func DryRunNotOfferedError(kind string) *DomainError {
	return &DomainError{
		Status: http.StatusBadRequest,
		Message: fmt.Sprintf(
			`the %s process has no dry run: the peer door it calls has no dry-run mode, so a run of it always does the real work; start it with {"dryRun":false}`,
			kind,
		),
	}
}

// RunAlreadyActiveError is a 409 when a run of kind is already RUNNING.
func RunAlreadyActiveError(kind, activeRunID string) *DomainError {
	return &DomainError{
		Status:      http.StatusConflict,
		Message:     fmt.Sprintf("a %s run is already active: %s", kind, activeRunID),
		ActiveRunID: activeRunID,
	}
}

// StartNotAllowedError is a 403 when a qits:agent tries to start a process not open to agents.
func StartNotAllowedError(kind string) *DomainError {
	return &DomainError{
		Status:  http.StatusForbidden,
		Message: fmt.Sprintf("a commissioned agent may not start a %s run; only the gc process is open to qits:agent", kind),
	}
}

// StepResult is the outcome of one step execution.
type StepResult struct {
	Status  RunStatus
	Call    *peer.Call
	Answer  *peer.Answer
	Summary *string
	Error   *string
	Skip    SkipKind
	// Interrupted: the end of the step's context cut its work short, whatever Status says of the
	// rest of it. A target's own failure or timeout never sets it.
	Interrupted bool
}

// Skipped produces a policy-skipped result (does not cascade to dependents).
func Skipped(reason string) StepResult {
	r := reason
	return StepResult{Status: StatusSkipped, Error: &r, Skip: SkipPolicy}
}

// Refused produces a FAILED result when a step refuses to make a call.
func Refused(reason string) StepResult {
	r := reason
	return StepResult{Status: StatusFailed, Error: &r}
}

// SkippedByFailure produces a failure-cascading SKIPPED result naming the failing origin step.
func SkippedByFailure(origin string) StepResult {
	r := "skipped: " + origin + " failed"
	return StepResult{Status: StatusSkipped, Error: &r, Skip: SkipFailure}
}

// Of turns a PeerExchange into a StepResult, judging 2xx as SUCCEEDED.
func Of(exchange peer.Exchange, summarize func(peer.Answer) string) StepResult {
	call := exchange.Call
	ans := exchange.Answer
	if ans.Error != nil {
		e := *ans.Error
		return StepResult{Status: StatusFailed, Call: &call, Answer: &ans, Error: &e, Interrupted: ans.Interrupted}
	}
	if !ans.OK() {
		status := 0
		if ans.HTTPStatus != nil {
			status = *ans.HTTPStatus
		}
		e := fmt.Sprintf("%s answered %d", call.URL, status)
		return StepResult{Status: StatusFailed, Call: &call, Answer: &ans, Error: &e}
	}
	var line string
	func() {
		defer func() {
			if rec := recover(); rec != nil {
				status := 0
				if ans.HTTPStatus != nil {
					status = *ans.HTTPStatus
				}
				line = fmt.Sprintf("answered %d; the summary could not be read: %v", status, rec)
			}
		}()
		line = summarize(ans)
	}()
	return StepResult{Status: StatusSucceeded, Call: &call, Answer: &ans, Summary: &line}
}

// OfReport is Of for a peer that returns 200 even when reporting problems in its body.
func OfReport(
	exchange peer.Exchange,
	summarize func(peer.Answer) string,
	problems func(peer.Answer) string,
) StepResult {
	res := Of(exchange, summarize)
	if res.Status != StatusSucceeded {
		return res
	}
	var problem string
	func() {
		defer func() {
			if recover() != nil {
				problem = ""
			}
		}()
		if problems != nil {
			problem = problems(exchange.Answer)
		}
	}()
	if strings.TrimSpace(problem) == "" {
		return res
	}
	status := 0
	if exchange.Answer.HTTPStatus != nil {
		status = *exchange.Answer.HTTPStatus
	}
	errMsg := fmt.Sprintf("%s answered %d and reported: %s", exchange.Call.URL, status, problem)
	return StepResult{
		Status:  StatusFailed,
		Call:    res.Call,
		Answer:  res.Answer,
		Summary: res.Summary,
		Error:   &errMsg,
	}
}

// OfKeepSet is Of for a keep-set pin read: fails closed if truncated or not valid JSON.
func OfKeepSet(exchange peer.Exchange, summarize func(peer.Answer) string) StepResult {
	res := Of(exchange, summarize)
	if res.Status != StatusSucceeded {
		return res
	}
	ans := exchange.Answer
	url := exchange.Call.URL
	if ans.Truncated {
		errMsg := url + " answered more than the parse limit; a pin set that cannot be read whole is not a pin set"
		return StepResult{Status: StatusFailed, Call: res.Call, Answer: res.Answer, Error: &errMsg}
	}
	if len(ans.RawJSON) == 0 {
		status := 0
		if ans.HTTPStatus != nil {
			status = *ans.HTTPStatus
		}
		errMsg := fmt.Sprintf("%s answered %d with a body that is not JSON; a pin set that cannot be parsed is not a pin set", url, status)
		return StepResult{Status: StatusFailed, Call: res.Call, Answer: res.Answer, Error: &errMsg}
	}
	return res
}

// RunContext carries a run's id, dry-run flag, peer client, and prior step answers.
type RunContext struct {
	RunID  string
	DryRun bool
	// Trigger is what started the run (qits-4367: a step may behave differently for a run the platform
	// started on its own, such as gc's host-sizing steps). Empty where a caller did not say, which
	// every step reads as manual.
	Trigger  RunTrigger
	Peers    peer.Client
	answers  map[string]json.RawMessage
	bodies   map[string]string
	failures map[string]string
}

// NewRunContext creates a RunContext for one run.
func NewRunContext(runID string, dryRun bool, peers peer.Client) *RunContext {
	return &RunContext{
		RunID:    runID,
		DryRun:   dryRun,
		Peers:    peers,
		answers:  make(map[string]json.RawMessage),
		bodies:   make(map[string]string),
		failures: make(map[string]string),
	}
}

// Record stores a step's parsed JSON and raw body text for downstream steps.
func (c *RunContext) Record(stepID string, rawJSON json.RawMessage, body *string) {
	if len(rawJSON) > 0 {
		c.answers[stepID] = append(json.RawMessage(nil), rawJSON...)
	}
	if body != nil {
		c.bodies[stepID] = *body
	}
}

// RecordFailure records that a step failed and why.
func (c *RunContext) RecordFailure(stepID string, errMsg *string) {
	if errMsg == nil || *errMsg == "" {
		c.failures[stepID] = "failed"
		return
	}
	c.failures[stepID] = *errMsg
}

// Failure returns why stepID failed, if it did.
func (c *RunContext) Failure(stepID string) (string, bool) {
	v, ok := c.failures[stepID]
	return v, ok
}

// Answer returns stepID's parsed JSON answer, if present.
func (c *RunContext) Answer(stepID string) (json.RawMessage, bool) {
	v, ok := c.answers[stepID]
	return v, ok
}

// Body returns stepID's stored body text, if present.
func (c *RunContext) Body(stepID string) (string, bool) {
	v, ok := c.bodies[stepID]
	return v, ok
}

// StepBody runs one step and returns its result.
type StepBody func(ctx context.Context, rc *RunContext) StepResult

// StepDefinition declares one step of a technical process.
type StepDefinition struct {
	ID        string
	Name      string
	Target    string
	DependsOn []string
	Body      StepBody
}

// TechnicalProcess is one registered multi-step process (gc, scan, sbom-check).
type TechnicalProcess interface {
	Kind() string
	Name() string
	Description() string
	DryRunnable() bool
	AgentStartable() bool
	Steps() []StepDefinition
}

// Registry holds all registered TechnicalProcesses sorted stably by kind.
type Registry struct {
	ordered []TechnicalProcess
	byKind  map[string]TechnicalProcess
}

// NewRegistry creates a Registry sorted by kind, panicking on duplicate kinds.
func NewRegistry(processes ...TechnicalProcess) *Registry {
	byKind := make(map[string]TechnicalProcess, len(processes))
	ordered := make([]TechnicalProcess, 0, len(processes))
	for _, p := range processes {
		if _, exists := byKind[p.Kind()]; exists {
			panic(fmt.Sprintf("two technical processes claim the kind '%s'", p.Kind()))
		}
		byKind[p.Kind()] = p
		ordered = append(ordered, p)
	}
	sort.Slice(ordered, func(i, j int) bool {
		return ordered[i].Kind() < ordered[j].Kind()
	})
	return &Registry{ordered: ordered, byKind: byKind}
}

// All returns every registered process sorted by kind.
func (r *Registry) All() []TechnicalProcess {
	out := make([]TechnicalProcess, len(r.ordered))
	copy(out, r.ordered)
	return out
}

// ByKind looks up a process by kind.
func (r *Registry) ByKind(kind string) (TechnicalProcess, bool) {
	p, ok := r.byKind[kind]
	return p, ok
}
