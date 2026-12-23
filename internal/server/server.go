// Package server wires all HTTP REST endpoints, health probes, and OpenAPI
// serving for qits-orchestrator-goservice.
package server

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"

	"github.com/google/uuid"

	"qits.wohlben.eu/qits-integrations-golib/apidocs"
	"qits.wohlben.eu/qits-integrations-golib/auth"
	"qits.wohlben.eu/qits-integrations-golib/health"
	"qits.wohlben.eu/qits-integrations-golib/httpx"
	"qits.wohlben.eu/qits-orchestrator-goservice/docs"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/peer"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/gc"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/run"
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
)

// Deps are the dependencies injected into the HTTP server.
type Deps struct {
	Auth     *auth.Validator
	Registry *process.Registry
	Reads    *run.Reads
	Executor *run.Executor
	Cleanup  *gc.ArtifactsCleanup
	Probes   *health.Registry
	Log      *slog.Logger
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

	gate := func(fn http.HandlerFunc) http.Handler {
		var h http.Handler = fn
		if d.Auth != nil {
			h = d.Auth.Middleware(AllRoles...)(h)
		}
		return h
	}

	mux.Handle("GET /orchestrator/api/processes", gate(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, d.Reads.Processes())
	}))

	mux.Handle("GET /orchestrator/api/processes/{kind}/runs", gate(func(w http.ResponseWriter, r *http.Request) {
		kind := r.PathValue("kind")
		limit := defaultLimit
		if raw := strings.TrimSpace(r.URL.Query().Get("limit")); raw != "" {
			if n, err := strconv.Atoi(raw); err == nil {
				limit = n
			}
		}
		if limit < 1 {
			limit = 1
		}
		if limit > maxLimit {
			limit = maxLimit
		}
		list, err := d.Reads.Runs(r.Context(), kind, limit)
		if err != nil {
			writeError(w, r, err, d.Log)
			return
		}
		writeJSON(w, http.StatusOK, list)
	}))

	mux.Handle("POST /orchestrator/api/processes/{kind}/runs", gate(func(w http.ResponseWriter, r *http.Request) {
		kind := r.PathValue("kind")
		var req struct {
			DryRun bool `json:"dryRun"`
		}
		if r.Body != nil {
			bodyBytes, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
			if err != nil {
				writeMessage(w, http.StatusBadRequest, "could not read request body")
				return
			}
			if len(strings.TrimSpace(string(bodyBytes))) > 0 {
				if err := json.Unmarshal(bodyBytes, &req); err != nil {
					writeMessage(w, http.StatusBadRequest, "invalid JSON request body")
					return
				}
			}
		}

		// Mirror ProcessController.start: check agentStartable for qits:agent-only callers.
		if proc, ok := d.Registry.ByKind(kind); ok && !proc.AgentStartable() {
			if claims := auth.ClaimsFrom(r.Context()); claims != nil && !hasAnyRole(claims, FullStartRoles) {
				writeError(w, r, process.StartNotAllowedError(kind), d.Log)
				return
			}
		}

		id, err := d.Executor.Start(r.Context(), kind, process.TriggerManual, req.DryRun)
		if err != nil {
			writeError(w, r, err, d.Log)
			return
		}
		writeJSON(w, http.StatusAccepted, struct {
			ID string `json:"id"`
		}{ID: id})
	}))

	mux.Handle("GET /orchestrator/api/runs/{id}", gate(func(w http.ResponseWriter, r *http.Request) {
		rawID := r.PathValue("id")
		parsedID, err := uuid.Parse(rawID)
		if err != nil {
			writeError(w, r, process.NoSuchRunError(rawID), d.Log)
			return
		}
		if q := r.URL.Query(); q.Has("step") {
			step, err := d.Reads.Step(r.Context(), parsedID.String(), strings.TrimSpace(q.Get("step")))
			if err != nil {
				writeError(w, r, err, d.Log)
				return
			}
			writeJSON(w, http.StatusOK, step)
			return
		}
		bodies := true
		if raw := strings.TrimSpace(r.URL.Query().Get("bodies")); raw != "" {
			if b, err := strconv.ParseBool(raw); err == nil {
				bodies = b
			}
		}
		detail, err := d.Reads.Run(r.Context(), parsedID.String(), bodies)
		if err != nil {
			writeError(w, r, err, d.Log)
			return
		}
		writeJSON(w, http.StatusOK, detail)
	}))

	mux.Handle("GET /orchestrator/api/runs/{id}/steps/{stepId}", gate(func(w http.ResponseWriter, r *http.Request) {
		rawID := r.PathValue("id")
		parsedID, err := uuid.Parse(rawID)
		if err != nil {
			writeError(w, r, process.NoSuchRunError(rawID), d.Log)
			return
		}
		stepID := r.PathValue("stepId")
		step, err := d.Reads.Step(r.Context(), parsedID.String(), stepID)
		if err != nil {
			writeError(w, r, err, d.Log)
			return
		}
		writeJSON(w, http.StatusOK, step)
	}))

	mux.Handle("GET /orchestrator/api/artifacts/repositories", gate(func(w http.ResponseWriter, r *http.Request) {
		passThrough(w, d.Cleanup.Repositories(r.Context()))
	}))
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

func writeError(w http.ResponseWriter, r *http.Request, err error, log *slog.Logger) {
	var domErr *process.DomainError
	if errors.As(err, &domErr) {
		msg := domErr.Message
		if strings.TrimSpace(msg) == "" {
			msg = http.StatusText(domErr.Status)
		}
		writeMessage(w, domErr.Status, msg)
		return
	}
	if log != nil {
		level := slog.LevelError
		if httpx.CallerGone(r, err) {
			level = slog.LevelDebug // the caller left; nothing is wrong here (qits-4800)
		}
		log.Log(r.Context(), level, "unhandled server error", "error", err)
	}
	writeMessage(w, http.StatusInternalServerError, "internal server error")
}

func writeMessage(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"message": message})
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
