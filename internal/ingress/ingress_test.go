package ingress

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"qits.wohlben.eu/qits-integrations-golib/auth"
)

func TestWrapEmptyAndWithCORSGateAndSession(t *testing.T) {
	base := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok:" + r.URL.Path))
	})

	// Empty options pass requests straight through.
	h := Wrap(base, Options{})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/orchestrator/api/processes", nil))
	if rec.Code != http.StatusOK || rec.Body.String() != "ok:/orchestrator/api/processes" {
		t.Fatalf("empty wrap failed: %d %q", rec.Code, rec.Body.String())
	}

	// Provide IDP client credentials + domain env so auth.FromEnv and SessionGate initialize cleanly.
	t.Setenv("QITS_DOMAIN", "example.test")
	t.Setenv("QITS_RESOURCE_IDP_CLIENT_ID", "test-orch")
	t.Setenv("QITS_RESOURCE_IDP_CLIENT_SECRET", "test-secret")
	t.Setenv("QITS_RESOURCE_IDP_URL", "http://127.0.0.1:1")
	tokens, err := auth.FromEnv()
	if err != nil {
		t.Fatalf("auth.FromEnv: %v", err)
	}

	// Full middleware stack: CORS + SessionGate + Normalizer.
	wrapped := Wrap(base, Options{
		CORS:    true,
		Domain:  "example.test",
		Gate:    &auth.Normalizer{Validator: auth.NewValidator(), Client: tokens},
		Session: &auth.SessionGate{Client: tokens, Paths: SessionPaths},
	})

	// Health path bypasses auth gate.
	rec = httptest.NewRecorder()
	wrapped.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/orchestrator/q/health/ready", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("health path should pass without credential, got %d", rec.Code)
	}

	// Unauthenticated API path is rejected by Normalizer with 401.
	rec = httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/orchestrator/api/processes", nil)
	req.Header.Set("Origin", "https://qits.example.test")
	wrapped.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 on unauthenticated API path, got %d", rec.Code)
	}
	if got := rec.Header().Get("Vary"); got == "" {
		t.Fatalf("expected CORS Vary header to be set")
	}

	// Unauthenticated browser session path (/orchestrator/q/openapi) is gated by SessionGate.
	rec = httptest.NewRecorder()
	wrapped.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/orchestrator/q/openapi", nil))
	if rec.Code != http.StatusUnauthorized && rec.Code != http.StatusFound && rec.Code != http.StatusForbidden {
		t.Fatalf("expected SessionGate refusal on /orchestrator/q/openapi without cookie, got %d", rec.Code)
	}
}
