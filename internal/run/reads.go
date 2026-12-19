package run

import (
	"context"
	"strings"
	"time"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/store"
)

// ProcessDto matches ProcessDto in docs/openapi.yml.
type ProcessDto struct {
	Kind        string    `json:"kind"`
	Name        string    `json:"name"`
	Description string    `json:"description"`
	DryRunnable bool      `json:"dryRunnable"`
	Steps       []StepDto `json:"steps"`
}

// StepDto matches StepDto in docs/openapi.yml.
type StepDto struct {
	ID        string   `json:"id"`
	Name      string   `json:"name"`
	Target    string   `json:"target"`
	DependsOn []string `json:"dependsOn"`
}

// RunSummaryDto matches RunSummaryDto in docs/openapi.yml.
type RunSummaryDto struct {
	ID         string     `json:"id"`
	Kind       string     `json:"kind"`
	Trigger    string     `json:"trigger"`
	DryRun     bool       `json:"dryRun"`
	Status     string     `json:"status"`
	StartedAt  time.Time  `json:"startedAt"`
	FinishedAt *time.Time `json:"finishedAt"`
	Summary    *string    `json:"summary"`
}

// RequestDto matches RequestDto in docs/openapi.yml.
type RequestDto struct {
	Method string  `json:"method"`
	URL    string  `json:"url"`
	Body   *string `json:"body"`
}

// RunStepDto matches RunStepDto in docs/openapi.yml.
// Nullable fields serialize explicitly as null (no omitempty) to match Java Jackson.
type RunStepDto struct {
	ID            string      `json:"id"`
	Name          string      `json:"name"`
	Target        string      `json:"target"`
	DependsOn     []string    `json:"dependsOn"`
	Status        string      `json:"status"`
	StartedAt     *time.Time  `json:"startedAt"`
	FinishedAt    *time.Time  `json:"finishedAt"`
	HTTPStatus    *int32      `json:"httpStatus"`
	Request       *RequestDto `json:"request"`
	Response      *string     `json:"response"`
	ResponseBytes *int        `json:"responseBytes"`
	Error         *string     `json:"error"`
	Summary       *string     `json:"summary"`
}

// RunDetailDto matches RunDetailDto in docs/openapi.yml.
type RunDetailDto struct {
	ID         string       `json:"id"`
	Kind       string       `json:"kind"`
	Trigger    string       `json:"trigger"`
	DryRun     bool         `json:"dryRun"`
	Status     string       `json:"status"`
	StartedAt  time.Time    `json:"startedAt"`
	FinishedAt *time.Time   `json:"finishedAt"`
	Summary    *string      `json:"summary"`
	Steps      []RunStepDto `json:"steps"`
}

// Reads is the read facade serving GET /processes, /processes/{kind}/runs, /runs/{id}, /runs/{id}/steps/{stepId}.
type Reads struct {
	registry *process.Registry
	store    *store.RunStore
}

// NewReads creates a Reads facade.
func NewReads(registry *process.Registry, runStore *store.RunStore) *Reads {
	return &Reads{registry: registry, store: runStore}
}

// Processes returns every registered technical process with its steps.
func (r *Reads) Processes() []ProcessDto {
	all := r.registry.All()
	out := make([]ProcessDto, 0, len(all))
	for _, p := range all {
		steps := p.Steps()
		stepDtos := make([]StepDto, 0, len(steps))
		for _, s := range steps {
			deps := s.DependsOn
			if deps == nil {
				deps = []string{}
			}
			stepDtos = append(stepDtos, StepDto{
				ID:        s.ID,
				Name:      s.Name,
				Target:    s.Target,
				DependsOn: deps,
			})
		}
		out = append(out, ProcessDto{
			Kind:        p.Kind(),
			Name:        p.Name(),
			Description: p.Description(),
			DryRunnable: p.DryRunnable(),
			Steps:       stepDtos,
		})
	}
	return out
}

// Runs returns the newest runs of kind, up to limit, or NoSuchProcessError if kind is unknown.
func (r *Reads) Runs(ctx context.Context, kind string, limit int) ([]RunSummaryDto, error) {
	if _, ok := r.registry.ByKind(kind); !ok {
		return nil, process.NoSuchProcessError(kind)
	}
	rows, err := r.store.ListRuns(ctx, kind, limit)
	if err != nil {
		return nil, err
	}
	out := make([]RunSummaryDto, 0, len(rows))
	for _, row := range rows {
		out = append(out, RunSummaryDto{
			ID:         row.ID,
			Kind:       row.Kind,
			Trigger:    row.Trigger,
			DryRun:     row.DryRun,
			Status:     row.Status,
			StartedAt:  row.StartedAt.UTC(),
			FinishedAt: utcPtr(row.FinishedAt),
			Summary:    row.Summary,
		})
	}
	return out, nil
}

// Run returns one run with all of its steps; bodies=false omits request.body and response while keeping responseBytes.
func (r *Reads) Run(ctx context.Context, id string, bodies bool) (*RunDetailDto, error) {
	row, err := r.store.GetRun(ctx, id)
	if err != nil {
		return nil, err
	}
	if row == nil {
		return nil, process.NoSuchRunError(id)
	}
	stepRows, err := r.store.ListSteps(ctx, id)
	if err != nil {
		return nil, err
	}
	steps := make([]RunStepDto, 0, len(stepRows))
	for _, s := range stepRows {
		steps = append(steps, describeStep(s, bodies))
	}
	return &RunDetailDto{
		ID:         row.ID,
		Kind:       row.Kind,
		Trigger:    row.Trigger,
		DryRun:     row.DryRun,
		Status:     row.Status,
		StartedAt:  row.StartedAt.UTC(),
		FinishedAt: utcPtr(row.FinishedAt),
		Summary:    row.Summary,
		Steps:      steps,
	}, nil
}

// Step returns one step of run id with full bodies.
func (r *Reads) Step(ctx context.Context, id, stepID string) (*RunStepDto, error) {
	row, err := r.store.GetRun(ctx, id)
	if err != nil {
		return nil, err
	}
	if row == nil {
		return nil, process.NoSuchRunError(id)
	}
	s, err := r.store.GetStep(ctx, id, stepID)
	if err != nil {
		return nil, err
	}
	if s == nil {
		return nil, process.NoSuchStepError(id, stepID)
	}
	dto := describeStep(*s, true)
	return &dto, nil
}

func describeStep(s store.OpStep, bodies bool) RunStepDto {
	var req *RequestDto
	if s.RequestUrl != nil {
		method := ""
		if s.RequestMethod != nil {
			method = *s.RequestMethod
		}
		var reqBody *string
		if bodies {
			reqBody = s.RequestBody
		}
		req = &RequestDto{
			Method: method,
			URL:    *s.RequestUrl,
			Body:   reqBody,
		}
	}
	var resp *string
	var respBytes *int
	if s.ResponseBody != nil {
		n := len(*s.ResponseBody)
		respBytes = &n
		if bodies {
			resp = s.ResponseBody
		}
	}
	return RunStepDto{
		ID:            s.StepID,
		Name:          s.Name,
		Target:        s.Target,
		DependsOn:     splitDependsOn(s.DependsOn),
		Status:        s.Status,
		StartedAt:     utcPtr(s.StartedAt),
		FinishedAt:    utcPtr(s.FinishedAt),
		HTTPStatus:    s.HttpStatus,
		Request:       req,
		Response:      resp,
		ResponseBytes: respBytes,
		Error:         s.Error,
		Summary:       s.Summary,
	}
}

func splitDependsOn(stored *string) []string {
	if stored == nil || strings.TrimSpace(*stored) == "" {
		return []string{}
	}
	parts := strings.Split(*stored, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if t := strings.TrimSpace(p); t != "" {
			out = append(out, t)
		}
	}
	return out
}

func utcPtr(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	u := t.UTC()
	return &u
}
