package peer

// Ports of PeerClientTest (the real client against a loopback server) and PeerTokensTest (one
// bearer for every peer, and none when the client cannot mint one).

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
)

// loopback is the peer: it records what arrived and answers what the test set.
type loopback struct {
	mu      sync.Mutex
	status  int
	body    string
	headers []http.Header
	bodies  []string
	srv     *httptest.Server
}

func newLoopback(t *testing.T) *loopback {
	t.Helper()
	l := &loopback{status: http.StatusOK, body: `{"ok":true}`}
	l.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var b strings.Builder
		if r.Body != nil {
			buf := make([]byte, 4096)
			for {
				n, err := r.Body.Read(buf)
				b.Write(buf[:n])
				if err != nil {
					break
				}
			}
		}
		l.mu.Lock()
		l.headers = append(l.headers, r.Header.Clone())
		l.bodies = append(l.bodies, b.String())
		status, body := l.status, l.body
		l.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(l.srv.Close)
	return l
}

func everyTarget(base string) config.Targets {
	return config.Targets{
		Artifacts: base, System: base, Deployments: base, Projects: base, Githost: base,
		Workspaces: base, Maintenance: base, Idp: base, Toggles: base, Nodes: base,
	}
}

var allTargets = []string{
	TargetArtifacts, TargetSystem, TargetDeployments, TargetProjects, TargetGithost,
	TargetWorkspaces, TargetMaintenance, TargetIdp, TargetToggles, TargetNodes,
}

func minted(token string) TokenSource {
	return TokenFunc(func(context.Context) (string, error) { return token, nil })
}

func (l *loopback) client(tokens TokenSource) *HTTPClient {
	return NewHTTPClient(everyTarget(l.srv.URL), 10*time.Second, tokens, nil)
}

func TestEveryCallCarriesTheBearerAloneAndNoForwardAuthPair(t *testing.T) {
	l := newLoopback(t)
	ex := l.client(minted("a-minted-token")).Get(context.Background(), TargetSystem, "/system/api/targets")
	if !ex.Answer.OK() || *ex.Answer.HTTPStatus != 200 || ex.Answer.RawJSON == nil {
		t.Fatalf("answer = %+v", ex.Answer)
	}
	if len(l.headers) != 1 {
		t.Fatalf("calls = %d", len(l.headers))
	}
	h := l.headers[0]
	if h.Get("X-Qits-User") != "" || h.Get("X-Qits-Roles") != "" || h.Get("Authorization") != "Bearer a-minted-token" {
		t.Fatalf("headers = %v", h)
	}
}

func TestNoBearerFailsClosedWithNoCallMade(t *testing.T) {
	l := newLoopback(t)
	for name, tokens := range map[string]TokenSource{
		"no client":       nil,
		"an empty bearer": minted("  "),
		"a failed mint":   TokenFunc(func(context.Context) (string, error) { return "", fmt.Errorf("idp down") }),
	} {
		t.Run(name, func(t *testing.T) {
			a := l.client(tokens).Get(context.Background(), TargetSystem, "/system/api/targets").Answer
			if a.HTTPStatus != nil || a.Error == nil || !strings.Contains(*a.Error, "was not called") {
				t.Fatalf("answer = %+v", a)
			}
		})
	}
	if len(l.headers) != 0 {
		t.Fatal("the call must never reach the peer with no bearer")
	}
}

func TestAPostSendsTheBodyItRecordsAndTheUrlIsTheTargetPlusThePath(t *testing.T) {
	l := newLoopback(t)
	body := `{"pins":{}}`
	ex := l.client(minted("t")).Post(context.Background(), TargetArtifacts, "/artifacts/api/gc/plan", &body)
	if ex.Call.Method != "POST" || *ex.Call.Body != body || ex.Call.URL != l.srv.URL+"/artifacts/api/gc/plan" {
		t.Fatalf("call = %+v", ex.Call)
	}
	if l.bodies[0] != body || l.headers[0].Get("Content-Type") != "application/json" {
		t.Fatalf("sent %q with %q", l.bodies[0], l.headers[0].Get("Content-Type"))
	}
}

func TestABodyOverTheBoundIsCutOnACharacterBoundaryAndSaysSo(t *testing.T) {
	l := newLoopback(t)
	l.body = `"` + strings.Repeat("é", ResponseLimitBytes) + `"`
	a := l.client(minted("t")).Get(context.Background(), TargetDeployments, "/deployments/api/pins").Answer
	if !strings.Contains(*a.Body, "truncated by qits-platform-orchestrator") || len(*a.Body) >= len(l.body) {
		t.Fatal("a body over the bound must be cut and say so")
	}
	var whole string
	if err := json.Unmarshal(a.RawJSON, &whole); err != nil || len([]rune(whole)) != ResponseLimitBytes {
		t.Fatalf("the tree is parsed from the whole answer: %v", err)
	}
	if a.Truncated || a.Error != nil {
		t.Fatalf("answer = truncated %v error %v", a.Truncated, a.Error)
	}
}

func TestAPinAnswerOverOneMebibyteParsesWhole(t *testing.T) {
	l := newLoopback(t)
	const count = 20_000
	var b strings.Builder
	b.WriteString(`{"pins":[`)
	for i := 0; i < count; i++ {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, `{"name":"eu.wohlben.qits:lib-%d","version":"2026.1010.%d","repository":"qits-some-repository-service"}`, i, i)
	}
	b.WriteString(`]}`)
	l.body = b.String()
	if len(l.body) <= ResponseLimitBytes {
		t.Fatal("the fixture must pass 1 MiB")
	}
	a := l.client(minted("t")).Get(context.Background(), TargetDeployments, "/deployments/api/pins").Answer
	var doc struct{ Pins []struct{ Name string } }
	if a.Truncated || json.Unmarshal(a.RawJSON, &doc) != nil || len(doc.Pins) != count ||
		doc.Pins[count-1].Name != fmt.Sprintf("eu.wohlben.qits:lib-%d", count-1) {
		t.Fatalf("parsed %d pins, truncated %v", len(doc.Pins), a.Truncated)
	}
	if !Bounded(a.Body) {
		t.Fatal("the stored copy is cut")
	}
}

func TestAnAnswerOverTheParseLimitIsMarkedTruncatedWithNoTree(t *testing.T) {
	l := newLoopback(t)
	l.body = `{"pins":["` + strings.Repeat("x", 4096) + `"]}`
	c := l.client(minted("t"))
	c.ParseLimitBytes = 1024
	a := c.Get(context.Background(), TargetDeployments, "/deployments/api/pins").Answer
	if *a.HTTPStatus != 200 || !a.Truncated || a.RawJSON != nil || a.Error != nil {
		t.Fatalf("answer = %+v", a)
	}
}

func TestAnUnreachablePeerIsAnAnswerWithASentence(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	c := NewHTTPClient(everyTarget("http://"+addr), time.Second, minted("t"), nil)
	a := c.Get(context.Background(), TargetDeployments, "/deployments/api/pins").Answer
	if a.HTTPStatus != nil || a.Error == nil || !strings.Contains(*a.Error, "could not be called") {
		t.Fatalf("answer = %+v", a)
	}
}

func TestANonJsonBodyIsKeptAsTextAndTheTreeIsSimplyAbsent(t *testing.T) {
	l := newLoopback(t)
	l.status, l.body = 502, "<html>a gateway said no</html>"
	a := l.client(minted("t")).Get(context.Background(), TargetSystem, "/system/api/targets").Answer
	if *a.HTTPStatus != 502 || *a.Body != l.body || a.RawJSON != nil || a.Error != nil {
		t.Fatalf("answer = %+v", a)
	}
}

// TestEveryPeerReadsTheSameBearerFromTheOneClient ports PeerTokensTest: one token source answers
// for every target, maintenance and the idp included.
func TestEveryPeerReadsTheSameBearerFromTheOneClient(t *testing.T) {
	l := newLoopback(t)
	c := l.client(minted("a-minted-token"))
	for _, target := range allTargets {
		if a := c.Get(context.Background(), target, "/x").Answer; !a.OK() {
			t.Fatalf("%s: %+v", target, a)
		}
	}
	for i, h := range l.headers {
		if h.Get("Authorization") != "Bearer a-minted-token" {
			t.Fatalf("no bearer for target %s", allTargets[i])
		}
	}
	none := l.client(nil)
	for _, target := range []string{TargetMaintenance, TargetIdp} {
		if a := none.Get(context.Background(), target, "/x").Answer; a.Error == nil || !strings.Contains(*a.Error, "no bearer for "+target) {
			t.Fatalf("%s: %+v", target, a)
		}
	}
}

func TestTheTimeoutsAndClientsFallBackToTheirDefaults(t *testing.T) {
	l := newLoopback(t)
	c := &HTTPClient{Targets: everyTarget(l.srv.URL), Tokens: minted("t")} // no HTTP client, no limits
	if a := c.GetWithTimeout(context.Background(), TargetToggles, "/x", 0).Answer; !a.OK() {
		t.Fatalf("defaults: %+v", a)
	}
	c.CallTimeout = time.Second
	if a := c.GetWithTimeout(context.Background(), TargetToggles, "/x", -1).Answer; !a.OK() {
		t.Fatalf("call timeout: %+v", a)
	}
	c.Targets.Toggles = "http://bad host"
	if a := c.Get(context.Background(), TargetToggles, "/x").Answer; a.Error == nil || !strings.Contains(*a.Error, "could not be called") {
		t.Fatalf("a malformed url: %+v", a)
	}
}

func TestAnAnswerCutOffMidBodyCouldNotBeCalled(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", "100")
		_, _ = w.Write([]byte(`{"cut":`))
	}))
	t.Cleanup(srv.Close)
	c := NewHTTPClient(everyTarget(srv.URL), time.Second, minted("t"), nil)
	if a := c.Get(context.Background(), TargetArtifacts, "/x").Answer; a.Error == nil || !strings.Contains(*a.Error, "could not be called") {
		t.Fatalf("answer = %+v", a)
	}
}
