// Package server wires all HTTP REST endpoints, health probes, and OpenAPI
// serving for qits-orchestrator-goservice.
package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"qits.wohlben.eu/qits-integrations-golib/apicall"
	"qits.wohlben.eu/qits-integrations-golib/apidocs"
	"qits.wohlben.eu/qits-integrations-golib/auth"
	"qits.wohlben.eu/qits-integrations-golib/health"
	"qits.wohlben.eu/qits-integrations-golib/httpx"
	"qits.wohlben.eu/qits-orchestrator-goservice/docs"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/apigen"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/peer"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/backup"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/gc"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/run"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/store"
)

const (
	defaultLimit = 20
	maxLimit     = 200
)

// Roles matching qits-orchestrator-service @RolesAllowed sets.
var (
	AllRoles = []string{
		"qits:admin",
		"qits:admin-agent",
		"qits:desk-admin",
		"qits:system",
		"qits:agent",
	}
	FullStartRoles = []string{
		"qits:admin",
		"qits:admin-agent",
		"qits:desk-admin",
		"qits:system",
	}
	AdminRoles = []string{
		"qits:admin",
	}
)

// Deps are the dependencies injected into the HTTP server.
type Deps struct {
	Auth             *auth.Validator
	Registry         *process.Registry
	Reads            *run.Reads
	Executor         *run.Executor
	RunStore         *store.RunStore
	Cleanup          *gc.ArtifactsCleanup
	BackupStore      *store.BackupStore
	BackupRunner     backup.Runner
	BackupRepository string
	Peers            peer.Client
	RestoreScalePoll time.Duration
	RestoreScaleWait time.Duration
	Probes           *health.Registry
	Log              *slog.Logger
}

// Mux is the subset of *http.ServeMux needed to register routes (compatible with contracts.Mux).
type Mux interface {
	Handle(pattern string, handler http.Handler)
	HandleFunc(pattern string, handler func(http.ResponseWriter, *http.Request))
}

// New builds the HTTP handler with httpx middleware and all /orchestrator routes.
func New(d Deps) http.Handler {
	mux := http.NewServeMux()
	Register(mux, d)
	return httpx.Middleware(mux)
}

// Register registers every route of qits-orchestrator-goservice on mux.
func Register(mux Mux, d Deps) {
	// Non-application subtree: health probes + OpenAPI document.
	q := http.NewServeMux()
	if d.Probes != nil {
		d.Probes.Register(q)
	}
	q.Handle("GET /q/openapi", apidocs.Handler(docs.OpenAPI))
	q.HandleFunc("GET /q/health/started", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, health.Response{Status: health.Up, Checks: []health.CheckResult{}})
	})
	mux.Handle("/orchestrator/q/", http.StripPrefix("/orchestrator", q))

	require := func(...string) func(http.Handler) http.Handler {
		return func(next http.Handler) http.Handler { return next }
	}
	if d.Auth != nil {
		require = d.Auth.Middleware
	}
	a, gate := &api{d}, apicall.Roles(require, roles)
	apigen.RegisterProcessController(mux, a, gate, a.failed, wire)
	apigen.RegisterRunController(mux, a, gate, a.failed, wire)
	apigen.RegisterArtifactsCleanupController(mux, a, gate, a.failed, wire)
	apigen.RegisterBackupController(mux, a, gate, a.failed, wire)
}

// wire is how callers know this service: an empty number or boolean counts as not given, and
// an answer ends with its JSON.
var wire = apicall.Options{LooseParameters: true, NoNewline: true, ShortBooleans: true}

var roles = map[apicall.Operation][]string{
	apigen.OpListProcesses:                    AllRoles,
	apigen.OpListProcessRuns:                  AllRoles,
	apigen.OpStartProcessRun:                  AllRoles,
	apigen.OpGetProcessRun:                    AllRoles,
	apigen.OpGetProcessRunStep:                AllRoles,
	apigen.OpListArtifactsCleanupRepositories: AllRoles,
	apigen.OpListBackups:                      AllRoles,
	apigen.OpGetComponentBackup:               AllRoles,
	apigen.OpRestoreComponentBackup:           AdminRoles,
}

// api answers the operations of docs/openapi.yml.
type api struct{ d Deps }

// ListProcesses is every technical process.
func (a *api) ListProcesses(context.Context, apigen.ListProcessesCall) (apigen.ListProcessesAnswer, error) {
	return apigen.ListProcesses200(a.d.Reads.Processes()), nil
}

// ListProcessRuns is one process's runs, newest first.
func (a *api) ListProcessRuns(ctx context.Context, call apigen.ListProcessRunsCall) (none apigen.ListProcessRunsAnswer, _ error) {
	list, err := a.d.Reads.Runs(ctx, call.Kind(), limitOf(call.Limit()))
	if m, ok := refused(err, http.StatusNotFound); ok {
		return apigen.ListProcessRuns404(m), nil
	}
	if err != nil {
		return none, err
	}
	return apigen.ListProcessRuns200(list), nil
}

// limitOf is the limit parameter within its bounds, the default when it is no number.
func limitOf(asked *int32, err error) int {
	limit := defaultLimit
	var wrong *apicall.ParameterError
	if asked != nil {
		limit = int(*asked)
	} else if errors.As(err, &wrong) {
		if n, err := strconv.Atoi(wrong.Value); err == nil { // a number above int32
			limit = n
		}
	}
	return min(max(limit, 1), maxLimit)
}

// StartProcessRun starts a run of a process.
func (a *api) StartProcessRun(ctx context.Context, call apigen.StartProcessRunCall) (none apigen.StartProcessRunAnswer, _ error) {
	kind := call.Kind()
	body, err := call.Body(1 << 20)
	if err != nil {
		message := "could not read request body"
		if errors.As(err, new(*json.SyntaxError)) || errors.As(err, new(*json.UnmarshalTypeError)) || errors.As(err, new(*http.MaxBytesError)) {
			message = "invalid JSON request body"
		}
		return apigen.StartProcessRun400(apigen.Message{Message: message}), nil
	}
	dryRun := body != nil && body.DryRun != nil && *body.DryRun

	// Mirror ProcessController.start: check agentStartable for qits:agent-only callers.
	if proc, ok := a.d.Registry.ByKind(kind); ok && !proc.AgentStartable() {
		if claims := auth.ClaimsFrom(ctx); claims != nil && !hasAnyRole(claims, FullStartRoles) {
			return apigen.StartProcessRun403(messageOf(process.StartNotAllowedError(kind))), nil
		}
	}

	id, err := a.d.Executor.Start(ctx, kind, process.TriggerManual, dryRun)
	if m, ok := refused(err, http.StatusBadRequest); ok {
		return apigen.StartProcessRun400(m), nil
	}
	if m, ok := refused(err, http.StatusForbidden); ok {
		return apigen.StartProcessRun403(m), nil
	}
	if m, ok := refused(err, http.StatusNotFound); ok {
		return apigen.StartProcessRun404(m), nil
	}
	if m, ok := refused(err, http.StatusConflict); ok {
		return apigen.StartProcessRun409(m), nil
	}
	if err != nil {
		return none, err
	}
	return apigen.StartProcessRun202(apigen.StartProcessRunResponse{ID: id}), nil
}

// GetProcessRun is one run with its steps, or one step of it.
func (a *api) GetProcessRun(ctx context.Context, call apigen.GetProcessRunCall) (none apigen.GetProcessRunAnswer, _ error) {
	id, err := uuid.Parse(call.ID())
	if err != nil {
		return apigen.GetProcessRun404(messageOf(process.NoSuchRunError(call.ID()))), nil
	}
	if call.HasStep() {
		step, err := a.d.Reads.Step(ctx, id.String(), strings.TrimSpace(call.Step()))
		if m, ok := refused(err, http.StatusNotFound); ok {
			return apigen.GetProcessRun404(m), nil
		}
		if err != nil {
			return none, err
		}
		return apigen.GetProcessRun200AsRunStepDto(*step), nil
	}
	bodies, err := call.Bodies()
	detail, err := a.d.Reads.Run(ctx, id.String(), err != nil || bodies == nil || *bodies)
	if m, ok := refused(err, http.StatusNotFound); ok {
		return apigen.GetProcessRun404(m), nil
	}
	if err != nil {
		return none, err
	}
	return apigen.GetProcessRun200AsRunDetailDto(*detail), nil
}

// GetProcessRunStep is one step of a run, with its bodies.
func (a *api) GetProcessRunStep(ctx context.Context, call apigen.GetProcessRunStepCall) (none apigen.GetProcessRunStepAnswer, _ error) {
	id, err := uuid.Parse(call.ID())
	if err != nil {
		return apigen.GetProcessRunStep404(messageOf(process.NoSuchRunError(call.ID()))), nil
	}
	step, err := a.d.Reads.Step(ctx, id.String(), call.StepID())
	if m, ok := refused(err, http.StatusNotFound); ok {
		return apigen.GetProcessRunStep404(m), nil
	}
	if err != nil {
		return none, err
	}
	return apigen.GetProcessRunStep200(*step), nil
}

// ListArtifactsCleanupRepositories is raw: qits-artifacts' answer as it came.
func (a *api) ListArtifactsCleanupRepositories(w http.ResponseWriter, r *http.Request) {
	passThrough(w, a.d.Cleanup.Repositories(r.Context()))
}

func hasAnyRole(claims *auth.Claims, roles []string) bool {
	for _, role := range roles {
		if claims.HasRole(role) {
			return true
		}
	}
	return false
}

// passThrough forwards qits-artifacts' status and body verbatim, or answers 502
// when qits-artifacts could not be reached, refused this service's bearer, or exceeded ParseLimitBytes.
func passThrough(w http.ResponseWriter, ex peer.Exchange) {
	ans := ex.Answer
	if ans.Error != nil || ans.HTTPStatus == nil {
		detail := ex.Call.URL + " gave no answer"
		if ans.Error != nil {
			detail = *ans.Error
		}
		writeMessage(w, http.StatusBadGateway, "qits-artifacts could not be asked: "+detail)
		return
	}
	status := *ans.HTTPStatus
	if status == http.StatusUnauthorized || status == http.StatusForbidden {
		writeMessage(w, http.StatusBadGateway, fmt.Sprintf("%s refused qits-orchestrator's own credential with %d", ex.Call.URL, status))
		return
	}
	if ans.Truncated {
		writeMessage(w, http.StatusBadGateway, fmt.Sprintf("%s answered more than %d bytes, which this service does not hand on", ex.Call.URL, peer.ParseLimitBytes))
		return
	}
	var body []byte
	if peer.Bounded(ans.Body) {
		if len(ans.RawJSON) > 0 {
			body = ans.RawJSON
		}
	} else if ans.Body != nil {
		body = []byte(*ans.Body)
	}
	if len(body) > 0 {
		if len(ans.RawJSON) > 0 {
			w.Header().Set("Content-Type", "application/json")
		} else {
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		}
	}
	w.WriteHeader(status)
	if len(body) > 0 {
		_, _ = w.Write(body)
	}
}

// refused is what a domain refusal of the status says; false for any other error.
func refused(err error, status int) (apigen.Message, bool) {
	var domErr *process.DomainError
	if !errors.As(err, &domErr) || domErr.Status != status {
		return apigen.Message{Message: ""}, false
	}
	return messageOf(domErr), true
}

func messageOf(e *process.DomainError) apigen.Message {
	if strings.TrimSpace(e.Message) == "" {
		return apigen.Message{Message: http.StatusText(e.Status)}
	}
	return apigen.Message{Message: e.Message}
}

// failed is the body of a 500.
func (a *api) failed(r *http.Request, err error) any {
	if a.d.Log != nil {
		level := slog.LevelError
		if httpx.CallerGone(r, err) {
			level = slog.LevelDebug // the caller left; nothing is wrong here (qits-4800)
		}
		a.d.Log.Log(r.Context(), level, "unhandled server error", "error", err)
	}
	return apigen.Message{Message: "internal server error"}
}

func writeMessage(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, apigen.Message{Message: message})
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	b, err := json.Marshal(payload)
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(b)
}
