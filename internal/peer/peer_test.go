package peer

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
)

func TestNewHTTPClientClearsClientTimeoutForPerCallDeadlines(t *testing.T) {
	c := NewHTTPClient(config.Targets{}, 5*time.Minute, nil, nil)
	if c.HTTP == nil {
		t.Fatal("expected non-nil HTTP client")
	}
	if c.HTTP.Timeout != 0 {
		t.Fatalf("expected HTTP.Timeout == 0 so per-call context deadlines govern long sweeps, got %v", c.HTTP.Timeout)
	}
	if c.CallTimeout != 5*time.Minute {
		t.Fatalf("expected CallTimeout 5m, got %v", c.CallTimeout)
	}
	def := NewHTTPClient(config.Targets{}, 0, nil, nil)
	if def.CallTimeout != 120*time.Second {
		t.Fatalf("expected default CallTimeout 120s, got %v", def.CallTimeout)
	}
}

func TestSendFailClosedWhenNoBearer(t *testing.T) {
	called := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		called = true
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	// Nil token source refuses without making an HTTP call.
	c := NewHTTPClient(config.Targets{Artifacts: srv.URL}, time.Second, nil, slog.Default())
	ex := c.Get(context.Background(), TargetArtifacts, "/test")
	if called {
		t.Fatal("peer must not be called when token source is nil")
	}
	if ex.Answer.OK() || ex.Answer.Error == nil || !strings.Contains(*ex.Answer.Error, "no bearer for artifacts") {
		t.Fatalf("unexpected answer: %+v", ex.Answer)
	}

	// Token source returning an error also refuses fail-closed.
	c.Tokens = TokenFunc(func(context.Context) (string, error) { return "", errors.New("idp down") })
	ex = c.Get(context.Background(), TargetArtifacts, "/test")
	if called || ex.Answer.Error == nil || !strings.Contains(*ex.Answer.Error, "no bearer for artifacts") {
		t.Fatalf("expected noBearer on token error, got %+v", ex.Answer)
	}
}

func TestSendSuccessPostTruncatedAndErrors(t *testing.T) {
	var gotMethod, gotAuth, gotCT string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		gotAuth = r.Header.Get("Authorization")
		gotCT = r.Header.Get("Content-Type")
		switch r.URL.Path {
		case "/ok":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"ok":true}`))
		case "/plain":
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte("boom"))
		case "/huge":
			_, _ = w.Write([]byte(`{"data":"` + strings.Repeat("a", 500) + `"}`))
		case "/slow":
			<-r.Context().Done()
		}
	}))
	defer srv.Close()

	tok := TokenFunc(func(context.Context) (string, error) { return "tok-123", nil })
	c := &HTTPClient{
		Targets:         config.Targets{Artifacts: srv.URL},
		CallTimeout:     5 * time.Second,
		ParseLimitBytes: 128,
		Tokens:          tok,
		HTTP:            srv.Client(),
	}

	// Successful POST sets Authorization and Content-Type and parses RawJSON.
	body := `{"dryRun":true}`
	ex := c.Post(context.Background(), TargetArtifacts, "/ok", &body)
	if !ex.Answer.OK() || gotMethod != http.MethodPost || gotAuth != "Bearer tok-123" || gotCT != "application/json" {
		t.Fatalf("unexpected POST exchange: %+v method=%s auth=%s ct=%s", ex.Answer, gotMethod, gotAuth, gotCT)
	}
	if string(ex.Answer.RawJSON) != `{"ok":true}` {
		t.Fatalf("unexpected RawJSON: %s", ex.Answer.RawJSON)
	}

	// Non-JSON 500 response preserves status and body, leaves RawJSON nil.
	ex = c.Get(context.Background(), TargetArtifacts, "/plain")
	if ex.Answer.OK() || ex.Answer.HTTPStatus == nil || *ex.Answer.HTTPStatus != 500 || ex.Answer.RawJSON != nil {
		t.Fatalf("unexpected 500 answer: %+v", ex.Answer)
	}

	// Response exceeding ParseLimitBytes sets Truncated=true and omits RawJSON.
	ex = c.Get(context.Background(), TargetArtifacts, "/huge")
	if !ex.Answer.Truncated || ex.Answer.RawJSON != nil {
		t.Fatalf("expected truncated answer without RawJSON: %+v", ex.Answer)
	}

	// Cancelled parent context produces "was interrupted".
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(20 * time.Millisecond)
		cancel()
	}()
	ex = c.Get(ctx, TargetArtifacts, "/slow")
	if ex.Answer.Error == nil || !strings.Contains(*ex.Answer.Error, "was interrupted") {
		t.Fatalf("expected interrupted error, got %+v", ex.Answer)
	}
	if !ex.Answer.Interrupted {
		t.Fatal("the end of the caller's context is not marked as an interruption")
	}

	// The call's own timeout is the peer's failure, not an interruption.
	ex = c.GetWithTimeout(context.Background(), TargetArtifacts, "/slow", 20*time.Millisecond)
	if ex.Answer.Error == nil || ex.Answer.Interrupted {
		t.Fatalf("expected a plain failure at the call's own timeout, got %+v", ex.Answer)
	}

	// An unreachable peer is one too, even when the caller's context ends meanwhile.
	down := &HTTPClient{Targets: c.Targets, CallTimeout: c.CallTimeout, Tokens: c.Tokens}
	down.HTTP = &http.Client{Transport: roundTrip(func(*http.Request) (*http.Response, error) {
		return nil, errors.New("connection refused")
	})}
	ex = down.Get(ctx, TargetArtifacts, "/slow")
	if ex.Answer.Error == nil || !strings.Contains(*ex.Answer.Error, "connection refused") || ex.Answer.Interrupted {
		t.Fatalf("expected the peer's own failure, got %+v", ex.Answer)
	}

	// Transport error produces "could not be called".
	c.Targets.Toggles = "http://127.0.0.1:1"
	ex = c.Get(context.Background(), TargetToggles, "/down")
	if ex.Answer.Error == nil || !strings.Contains(*ex.Answer.Error, "could not be called") {
		t.Fatalf("expected transport error, got %+v", ex.Answer)
	}

	// Invalid URL fails request construction cleanly.
	c.Targets.Projects = "http://[::1]:namedport"
	ex = c.Get(context.Background(), TargetProjects, "/bad")
	if ex.Answer.Error == nil || !strings.Contains(*ex.Answer.Error, "could not be called") {
		t.Fatalf("expected invalid URL error, got %+v", ex.Answer)
	}
}

func TestBoundBodyUTF8BoundaryAndBounded(t *testing.T) {
	short := BoundBody([]byte("hello"))
	if short != "hello" || Bounded(&short) {
		t.Fatalf("short body should not be bounded: %q", short)
	}
	if Bounded(nil) {
		t.Fatal("nil body must not be bounded")
	}

	// Place a 3-byte UTF-8 rune ('€' = 0xE2 0x82 0xAC) straddling ResponseLimitBytes.
	prefix := strings.Repeat("a", ResponseLimitBytes-1)
	raw := []byte(prefix + "€tail")
	out := BoundBody(raw)
	if !Bounded(&out) {
		t.Fatal("oversized body must carry TruncationMarker")
	}
	if !utf8.ValidString(out) {
		t.Fatal("truncated body must remain valid UTF-8")
	}
	if !strings.HasPrefix(out, prefix+TruncationMarker) {
		t.Fatal("truncation must back off to rune start before appending marker")
	}
}

func TestAllTargetBasesAndUnknownPanics(t *testing.T) {
	c := NewHTTPClient(config.TestTargets(), time.Second, nil, nil)
	for _, target := range []string{
		TargetArtifacts, TargetDeployments, TargetProjects,
		TargetGithost, TargetWorkspaces, TargetMaintenance, TargetIdp, TargetToggles, TargetNodes, TargetRelease,
	} {
		if u := c.URL(target, "/x"); !strings.HasSuffix(u, "/x") || !strings.HasPrefix(u, "http://") {
			t.Fatalf("URL(%s) = %q", target, u)
		}
	}
	defer func() {
		if recover() == nil {
			t.Fatal("expected panic on unknown peer target")
		}
	}()
	_ = c.URL("unknown", "/x")
}

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
