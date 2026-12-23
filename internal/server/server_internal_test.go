package server

import (
	"bytes"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/peer"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
)

func intPtr(v int) *int       { return &v }
func strPtr(v string) *string { return &v }

func TestPassThroughHandsOnOrRefusesQitsArtifactsAnswer(t *testing.T) {
	call := peer.Call{Method: http.MethodPost, URL: "http://dev-qits-artifacts:8080/artifacts/api/gc/repositories"}
	bounded := strings.Repeat("x", 8) + peer.TruncationMarker
	cases := []struct {
		name        string
		answer      peer.Answer
		wantStatus  int
		wantType    string
		wantBody    string
		wantMessage string
	}{
		{
			name:        "unreachable names the transport error",
			answer:      peer.Answer{Error: strPtr("dial tcp: no route")},
			wantStatus:  http.StatusBadGateway,
			wantMessage: "qits-artifacts could not be asked: dial tcp: no route",
		},
		{
			name:        "no status and no error says no answer",
			answer:      peer.Answer{},
			wantStatus:  http.StatusBadGateway,
			wantMessage: call.URL + " gave no answer",
		},
		{
			name:        "401 is this service's credential refused",
			answer:      peer.Answer{HTTPStatus: intPtr(401)},
			wantStatus:  http.StatusBadGateway,
			wantMessage: "refused qits-orchestrator's own credential with 401",
		},
		{
			name:        "403 is this service's credential refused",
			answer:      peer.Answer{HTTPStatus: intPtr(403)},
			wantStatus:  http.StatusBadGateway,
			wantMessage: "refused qits-orchestrator's own credential with 403",
		},
		{
			name:        "over the parse limit is not handed on",
			answer:      peer.Answer{HTTPStatus: intPtr(200), Truncated: true},
			wantStatus:  http.StatusBadGateway,
			wantMessage: "which this service does not hand on",
		},
		{
			name:       "JSON is handed on verbatim",
			answer:     peer.Answer{HTTPStatus: intPtr(200), Body: strPtr(`{"a":  1}`), RawJSON: json.RawMessage(`{"a":  1}`)},
			wantStatus: http.StatusOK,
			wantType:   "application/json",
			wantBody:   `{"a":  1}`,
		},
		{
			name:       "text is handed on as text",
			answer:     peer.Answer{HTTPStatus: intPtr(409), Body: strPtr("busy")},
			wantStatus: http.StatusConflict,
			wantType:   "text/plain; charset=utf-8",
			wantBody:   "busy",
		},
		{
			name:       "a bounded copy hands on the whole parsed JSON",
			answer:     peer.Answer{HTTPStatus: intPtr(200), Body: &bounded, RawJSON: json.RawMessage(`{"whole":true}`)},
			wantStatus: http.StatusOK,
			wantType:   "application/json",
			wantBody:   `{"whole":true}`,
		},
		{
			name:       "a bounded copy without JSON hands on no body",
			answer:     peer.Answer{HTTPStatus: intPtr(200), Body: &bounded},
			wantStatus: http.StatusOK,
		},
		{
			name:       "an empty answer has no body and no type",
			answer:     peer.Answer{HTTPStatus: intPtr(204)},
			wantStatus: http.StatusNoContent,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			passThrough(rec, peer.Exchange{Call: call, Answer: tc.answer})
			if rec.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d", rec.Code, tc.wantStatus)
			}
			if tc.wantMessage != "" {
				var msg struct{ Message string }
				if err := json.Unmarshal(rec.Body.Bytes(), &msg); err != nil || !strings.Contains(msg.Message, tc.wantMessage) {
					t.Fatalf("message = %q (%v), want it to contain %q", msg.Message, err, tc.wantMessage)
				}
				return
			}
			if got := rec.Header().Get("Content-Type"); got != tc.wantType {
				t.Fatalf("content type = %q, want %q", got, tc.wantType)
			}
			if got := rec.Body.String(); got != tc.wantBody {
				t.Fatalf("body = %q, want %q", got, tc.wantBody)
			}
		})
	}
}

func TestWriteErrorMapsDomainErrorsAndHidesOthers(t *testing.T) {
	var logged bytes.Buffer
	log := slog.New(slog.NewTextHandler(&logged, nil))
	cases := []struct {
		name       string
		err        error
		log        *slog.Logger
		wantStatus int
		wantMsg    string
	}{
		{"domain error keeps its message", process.NoSuchProcessError("nope"), log, 404, "no technical process of kind 'nope'"},
		{"blank domain message is the status text", &process.DomainError{Status: 418, Message: "  "}, log, 418, http.StatusText(418)},
		{"other errors are a bare 500", errors.New("db down"), log, 500, "internal server error"},
		{"other errors without a logger", errors.New("db down"), nil, 500, "internal server error"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			writeError(rec, httptest.NewRequest(http.MethodGet, "/", nil), tc.err, tc.log)
			var msg struct{ Message string }
			_ = json.Unmarshal(rec.Body.Bytes(), &msg)
			if rec.Code != tc.wantStatus || msg.Message != tc.wantMsg {
				t.Fatalf("got %d %q, want %d %q", rec.Code, msg.Message, tc.wantStatus, tc.wantMsg)
			}
		})
	}
	if !strings.Contains(logged.String(), "db down") {
		t.Fatalf("the unhandled error was not logged: %q", logged.String())
	}
}

func TestWriteJSONThatCannotBeEncodedIsA500(t *testing.T) {
	rec := httptest.NewRecorder()
	writeJSON(rec, http.StatusOK, map[string]any{"ch": make(chan int)})
	if rec.Code != http.StatusInternalServerError || rec.Body.Len() != 0 {
		t.Fatalf("got %d %q", rec.Code, rec.Body.String())
	}
}

type failingBody struct{}

func (failingBody) Read([]byte) (int, error) { return 0, errors.New("connection reset") }
func (failingBody) Close() error             { return nil }

func TestStartWithAnUnreadableBodyIs400(t *testing.T) {
	mux := http.NewServeMux()
	Register(mux, Deps{})
	req := httptest.NewRequest(http.MethodPost, "/orchestrator/api/processes/gc/runs", nil)
	req.Body = failingBody{}
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "could not read request body") {
		t.Fatalf("got %d %q", rec.Code, rec.Body.String())
	}
}
