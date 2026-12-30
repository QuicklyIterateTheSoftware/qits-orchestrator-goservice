package server_test

// Ports of AdminAgentAccessTest, AgentReadAccessTest, DeskAdminParityTest, BearerIssuerTest and
// the refusals of TokenValidationBootstrapIT: who may knock on which door.

import (
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"qits.wohlben.eu/qits-integrations-golib/auth"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/server"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/testkit"
)

// door is one route Register mounts behind the role gate.
type door struct {
	method, path, body string
}

func guardedDoors() []door {
	const run = "00000000-0000-4000-8000-0000000000aa"
	return []door{
		{http.MethodGet, "/orchestrator/api/processes", ""},
		{http.MethodGet, "/orchestrator/api/processes/gc/runs", ""},
		{http.MethodPost, "/orchestrator/api/processes/gc/runs", `{"dryRun":true}`},
		{http.MethodGet, "/orchestrator/api/runs/" + run, ""},
		{http.MethodGet, "/orchestrator/api/runs/" + run + "?bodies=false", ""},
		{http.MethodGet, "/orchestrator/api/runs/" + run + "/steps/artifacts.plan", ""},
		{http.MethodGet, "/orchestrator/api/artifacts/repositories", ""},
	}
}

func scriptListingPins(env *testkit.Env) {
	env.Peers.Answer("/deployments/api/pins", testkit.OkAnswer(`{"pins":[]}`))
	env.Peers.Answer("/maintenance/api/pins", testkit.OkAnswer(`{"repositories":[],"pins":[]}`))
	env.Peers.Answer("/workspaces/api/pins", testkit.OkAnswer(`{"pins":[]}`))
	env.Peers.Answer("/projects/api/pins", testkit.OkAnswer(`{"pins":[]}`))
	env.Peers.Answer("/system/api/pins", testkit.OkAnswer(`{"pins":[]}`))
	env.Peers.Answer("/system/api/pins/images-in-use", testkit.OkAnswer(`{"pins":[],"targets":[]}`))
	env.Peers.AnswerNodes(testkit.ANode("laptop"))
	env.Peers.Answer("/nodes/api/pins/images", testkit.OkAnswer(`{"pins":[]}`))
	env.Peers.Answer("/artifacts/api/gc/repositories", testkit.OkAnswer(`{"executable":true,"repositories":[]}`))
}

// TestEveryDoorAdmitsEveryRoleOfTheBoundaryAndRefusesTheRest covers AdminAgentAccessTest,
// AgentReadAccessTest, DeskAdminParityTest (no refusal set: desk-admin is admitted wherever
// admin-agent is) and PackagedSurfaceIT#thereIsNoAnonymousSurface on every route.
func TestEveryDoorAdmitsEveryRoleOfTheBoundaryAndRefusesTheRest(t *testing.T) {
	env := testkit.Start(t)
	for _, role := range server.AllRoles {
		tok := env.Idp.Mint(t, "caller-"+role, role)
		for _, d := range guardedDoors() {
			t.Run(role+" "+d.method+" "+d.path, func(t *testing.T) {
				env.Reset(t)
				scriptListingPins(env)
				resp := doReq(t, d.method, env.URL+d.path, tok, d.body)
				resp.Body.Close()
				if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
					t.Fatalf("%s was refused with %d", role, resp.StatusCode)
				}
				if d.method == http.MethodPost && resp.StatusCode != http.StatusAccepted {
					t.Fatalf("%s starting a gc run = %d, want 202", role, resp.StatusCode)
				}
			})
		}
	}
	env.Reset(t)

	reader := env.Idp.Mint(t, "someone", "qits:reader")
	for _, d := range guardedDoors() {
		t.Run("refused "+d.method+" "+d.path, func(t *testing.T) {
			for _, tc := range []struct {
				name, token string
				want        int
			}{
				{"anonymous", "", http.StatusUnauthorized},
				{"not a jwt", "not-a-token", http.StatusUnauthorized},
				{"qits:reader", reader, http.StatusForbidden},
			} {
				resp := doReq(t, d.method, env.URL+d.path, tc.token, d.body)
				resp.Body.Close()
				if resp.StatusCode != tc.want {
					t.Fatalf("%s = %d, want %d", tc.name, resp.StatusCode, tc.want)
				}
			}
		})
	}
	// A refused caller costs no pin read and starts nothing (ArtifactsCleanupApiTest#aRoleOutsideTheSetIsRefused).
	if n := env.Peers.CallsTo("/deployments/api/pins"); n != 0 {
		t.Fatalf("a refused caller read the pins %d times", n)
	}
	if active, err := env.Store.ActiveRun(t.Context(), "gc"); err != nil || active != nil {
		t.Fatalf("a refused caller started a run: %+v %v", active, err)
	}
}

// TestAnAgentMayStartGcButNotAScanOrAnSbomCheck ports AgentReadAccessTest#anAgentStartsAGcRun and
// #anAgentMayNotStartAScanOrAnSbomCheck: the 403 names the kind and nothing is started.
func TestAnAgentMayStartGcButNotAScanOrAnSbomCheck(t *testing.T) {
	env := testkit.Start(t)
	agent := env.Idp.Mint(t, "dyn-workspace-agent", "qits:agent")

	resp := doReq(t, http.MethodPost, env.URL+"/orchestrator/api/processes/gc/runs", agent, `{"dryRun":true}`)
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("agent gc start = %d, want 202", resp.StatusCode)
	}
	env.AwaitNoActiveRun(t)

	for _, kind := range []string{"scan", "sbom-check"} {
		resp := doReq(t, http.MethodPost, env.URL+"/orchestrator/api/processes/"+kind+"/runs", agent, `{"dryRun":false}`)
		var msg struct{ Message string }
		_ = json.NewDecoder(resp.Body).Decode(&msg)
		resp.Body.Close()
		if resp.StatusCode != http.StatusForbidden || !strings.Contains(msg.Message, "a commissioned agent may not start a "+kind+" run") {
			t.Fatalf("%s: %d %q", kind, resp.StatusCode, msg.Message)
		}
		if active, err := env.Store.ActiveRun(t.Context(), kind); err != nil || active != nil {
			t.Fatalf("%s: something was started: %+v %v", kind, active, err)
		}
	}

	// Any of the full start roles beside qits:agent lifts the restriction.
	both := env.Idp.Mint(t, "both", "qits:agent", "qits:desk-admin")
	env.Peers.Answer("/maintenance/api/sbom-check/runs", testkit.StatusAnswer(202, `{"filed":true,"entries":[],"warnings":[],"tickets":[]}`))
	resp = doReq(t, http.MethodPost, env.URL+"/orchestrator/api/processes/sbom-check/runs", both, `{"dryRun":false}`)
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("desk-admin agent sbom-check start = %d, want 202", resp.StatusCode)
	}
	env.AwaitNoActiveRun(t)
}

// mockIdp is an idp whose tokens the test shapes claim by claim (BearerIssuerTest's MockIdp).
type mockIdp struct {
	url string
	key *rsa.PrivateKey
}

func newMockIdp(t *testing.T) *mockIdp {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	m := &mockIdp{key: key}
	mux := http.NewServeMux()
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	m.url = srv.URL + "/idp"
	mux.HandleFunc("GET /idp/.well-known/openid-configuration", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]string{"issuer": m.url, "jwks_uri": m.url + "/jwks"})
	})
	mux.HandleFunc("GET /idp/jwks", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"keys": []map[string]string{{
			"kty": "RSA", "kid": "k1", "use": "sig",
			"n": base64.RawURLEncoding.EncodeToString(key.N.Bytes()),
			"e": base64.RawURLEncoding.EncodeToString(big.NewInt(int64(key.E)).Bytes()),
		}}})
	})
	return m
}

func (m *mockIdp) mint(t *testing.T, key *rsa.PrivateKey, edit func(jwt.MapClaims)) string {
	t.Helper()
	c := jwt.MapClaims{
		"iss":    m.url,
		"aud":    auth.Audience,
		"sub":    "a-platform-service",
		"exp":    time.Now().Add(time.Hour).Unix(),
		"iat":    time.Now().Unix(),
		"groups": []string{"qits:system"},
	}
	if edit != nil {
		edit(c)
	}
	tok := jwt.NewWithClaims(jwt.SigningMethodRS256, c)
	tok.Header["kid"] = "k1"
	s, err := tok.SignedString(key)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// TestOnlyTheIssuerTheIdpPublishesIsAccepted ports BearerIssuerTest and the refusals of
// TokenValidationBootstrapIT#aStrangersTokenIsRefused: only a bearer from the published issuer,
// signed by a published key and addressed to the platform audience, opens a door.
func TestOnlyTheIssuerTheIdpPublishesIsAccepted(t *testing.T) {
	env := testkit.Start(t)
	idp := newMockIdp(t)
	ts := httptest.NewServer(server.New(server.Deps{
		Auth:     &auth.Validator{IdpURL: idp.url},
		Registry: env.Registry,
		Reads:    env.Reads,
		Executor: env.Executor,
		Cleanup:  env.Cleanup,
	}))
	t.Cleanup(ts.Close)
	stranger, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name  string
		token string
		want  int
	}{
		{"the published issuer", idp.mint(t, idp.key, nil), http.StatusOK},
		{"another issuer", idp.mint(t, idp.key, func(c jwt.MapClaims) { c["iss"] = "http://dev-qits-idp:8080/idp" }), http.StatusUnauthorized},
		{"an unknown key", idp.mint(t, stranger, nil), http.StatusUnauthorized},
		{"an off-platform audience", idp.mint(t, idp.key, func(c jwt.MapClaims) { c["aud"] = "somebody-else" }), http.StatusUnauthorized},
		{"expired", idp.mint(t, idp.key, func(c jwt.MapClaims) { c["exp"] = time.Now().Add(-time.Hour).Unix() }), http.StatusUnauthorized},
		{"a real caller with the wrong role", idp.mint(t, idp.key, func(c jwt.MapClaims) { c["groups"] = []string{"qits:reader"} }), http.StatusForbidden},
		{"nobody", "", http.StatusUnauthorized},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp := doReq(t, http.MethodGet, ts.URL+"/orchestrator/api/processes", tc.token, "")
			resp.Body.Close()
			if resp.StatusCode != tc.want {
				t.Fatalf("status = %d, want %d", resp.StatusCode, tc.want)
			}
		})
	}
}
