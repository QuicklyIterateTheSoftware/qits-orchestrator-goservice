package testkit

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-integrations-golib/auth"
	"qits.wohlben.eu/qits-integrations-golib/pgtest"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/bus"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/peer"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/sbomcheck"
	orchrun "qits.wohlben.eu/qits-orchestrator-goservice/internal/run"
)

func TestMain(m *testing.M) { Main(m) }

func TestOpenDBIsMigratedFrugalAndDroppedAfterTheTest(t *testing.T) {
	ctx := context.Background()
	var name string
	t.Run("open", func(t *testing.T) {
		pool := OpenDB(t)
		if err := pool.QueryRow(ctx, "SELECT current_database()").Scan(&name); err != nil {
			t.Fatal(err)
		}
		var migrated bool
		if err := pool.QueryRow(ctx, "SELECT to_regclass('op_run') IS NOT NULL AND to_regclass('op_step') IS NOT NULL").Scan(&migrated); err != nil || !migrated {
			t.Fatalf("op_run/op_step migrated = %v, %v", migrated, err)
		}
		for setting, want := range map[string]string{
			"max_parallel_workers_per_gather":  "0",
			"max_parallel_maintenance_workers": "0",
			"track_counts":                     "off",
		} {
			var got string
			if err := pool.QueryRow(ctx, "SELECT current_setting($1)", setting).Scan(&got); err != nil || got != want {
				t.Fatalf("%s = %q, %v; want %q", setting, got, err, want)
			}
		}
		// A second database in the same test is a different one.
		var other string
		if err := OpenDB(t).QueryRow(ctx, "SELECT current_database()").Scan(&other); err != nil || other == name {
			t.Fatalf("second OpenDB = %q, %v; want a database other than %q", other, err, name)
		}
	})

	conn, err := pgx.Connect(ctx, pgtest.DSN(t))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close(ctx) }()
	var left bool
	if err := conn.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = $1)", name).Scan(&left); err != nil {
		t.Fatal(err)
	}
	if left {
		t.Fatalf("database %s outlived its test", name)
	}
}

func TestFrugalAndDropDatabaseFailuresAreContained(t *testing.T) {
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, pgtest.DSN(t))
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.Close(ctx)
	// A server not yet tuned, over a closed connection, reports the statement.
	if err := frugal(ctx, conn, "postgres://never-tuned"); err == nil || !strings.Contains(err.Error(), "ALTER SYSTEM SET") {
		t.Fatalf("frugal on a closed connection = %v", err)
	}
	// A tuned server is not asked again.
	tuned.Store("postgres://tuned", true)
	if err := frugal(ctx, conn, "postgres://tuned"); err != nil {
		t.Fatalf("frugal on a tuned server = %v", err)
	}
	// An unreachable server only leaves the database behind.
	dropDatabase("postgres://127.0.0.1:1/postgres?connect_timeout=1", "orch_test_none")
}

func TestFakePeersAnswerRecordAndReset(t *testing.T) {
	ctx := context.Background()
	f := NewFakePeers()

	if _, ok := f.LastCall("/a"); ok {
		t.Fatal("LastCall before any call")
	}
	ex := f.Get(ctx, peer.TargetArtifacts, "/a")
	if ex.Answer.Error == nil || !strings.Contains(*ex.Answer.Error, "no scripted fake answer for GET /a") {
		t.Fatalf("unscripted answer = %+v", ex.Answer)
	}

	f.Answer("/a", OkAnswer(` {"ok":true} `))
	ex = f.GetWithTimeout(ctx, peer.TargetArtifacts, "/a", time.Second)
	if *ex.Answer.HTTPStatus != 200 || *ex.Answer.Body != ` {"ok":true} ` || string(ex.Answer.RawJSON) != `{"ok":true}` {
		t.Fatalf("ok answer = %+v", ex.Answer)
	}
	// A persistent answer repeats.
	if ex = f.Get(ctx, peer.TargetArtifacts, "/a"); *ex.Answer.HTTPStatus != 200 {
		t.Fatalf("repeated answer = %+v", ex.Answer)
	}

	body := `{"keep":[]}`
	f.AnswerSequence("/b", StatusAnswer(503, "busy"), ScriptedAnswer{Error: "reset by peer"}, OkAnswer(""))
	ex = f.Post(ctx, peer.TargetSystem, "/b", &body)
	if *ex.Answer.HTTPStatus != 503 || ex.Answer.RawJSON != nil {
		t.Fatalf("first of sequence = %+v", ex.Answer)
	}
	ex = f.PostWithTimeout(ctx, peer.TargetSystem, "/b", nil, time.Second)
	if ex.Answer.Error == nil || *ex.Answer.Error != "reset by peer" || ex.Answer.HTTPStatus != nil {
		t.Fatalf("second of sequence = %+v", ex.Answer)
	}
	for i := 0; i < 2; i++ { // the last answer repeats
		if ex = f.Post(ctx, peer.TargetSystem, "/b", nil); *ex.Answer.HTTPStatus != 200 || ex.Answer.RawJSON != nil {
			t.Fatalf("tail of sequence = %+v", ex.Answer)
		}
	}

	if n := f.CallsTo("/a"); n != 3 {
		t.Fatalf("CallsTo(/a) = %d, want 3", n)
	}
	if n := f.CallsTo("/b"); n != 4 {
		t.Fatalf("CallsTo(/b) = %d, want 4", n)
	}
	first := f.calls["/b"]
	if first[0].Method != http.MethodPost || first[0].Body == nil || *first[0].Body != body {
		t.Fatalf("first /b call = %+v", first[0])
	}
	last, ok := f.LastCall("/b")
	if !ok || last.Method != http.MethodPost || last.URL != strings.TrimRight(f.Targets.System, "/")+"/b" || last.Body != nil {
		t.Fatalf("LastCall(/b) = %+v, %v", last, ok)
	}

	f.Reset()
	if f.CallsTo("/a") != 0 || f.CallsTo("/b") != 0 {
		t.Fatal("Reset kept recorded calls")
	}
	if ex = f.Get(ctx, peer.TargetArtifacts, "/a"); ex.Answer.Error == nil {
		t.Fatal("Reset kept scripted answers")
	}
}

func TestFakePeersURLResolvesEveryTarget(t *testing.T) {
	f := NewFakePeers()
	cases := map[string]string{
		peer.TargetArtifacts:   f.Targets.Artifacts,
		peer.TargetSystem:      f.Targets.System,
		peer.TargetDeployments: f.Targets.Deployments,
		peer.TargetProjects:    f.Targets.Projects,
		peer.TargetGithost:     f.Targets.Githost,
		peer.TargetWorkspaces:  f.Targets.Workspaces,
		peer.TargetMaintenance: f.Targets.Maintenance,
		peer.TargetIdp:         f.Targets.Idp,
		peer.TargetToggles:     f.Targets.Toggles,
		"elsewhere":            "http://dev-qits-elsewhere:8080",
	}
	for target, base := range cases {
		if base == "" {
			t.Fatalf("no %%test base for %s", target)
		}
		if got, want := f.URL(target, "/x/y"), strings.TrimRight(base, "/")+"/x/y"; got != want {
			t.Errorf("URL(%s) = %s, want %s", target, got, want)
		}
	}
}

func TestIdpServesDiscoveryJWKSAndVerifiableTokens(t *testing.T) {
	idp := NewIdp(t)
	var disc struct {
		Issuer  string `json:"issuer"`
		JWKSURI string `json:"jwks_uri"`
	}
	getJSON(t, idp.URL+"/.well-known/openid-configuration", &disc)
	if disc.Issuer != idp.URL || disc.JWKSURI != idp.URL+"/jwks" {
		t.Fatalf("discovery = %+v", disc)
	}
	var jwks struct {
		Keys []map[string]string `json:"keys"`
	}
	getJSON(t, disc.JWKSURI, &jwks)
	if len(jwks.Keys) != 1 || jwks.Keys[0]["kid"] != "k1" || jwks.Keys[0]["kty"] != "RSA" || jwks.Keys[0]["n"] == "" {
		t.Fatalf("jwks = %+v", jwks)
	}

	raw := idp.Mint(t, "operator", "qits:admin", "qits:system")
	claims := jwt.MapClaims{}
	tok, err := jwt.ParseWithClaims(raw, claims, func(tok *jwt.Token) (any, error) { return &idp.key.PublicKey, nil },
		jwt.WithValidMethods([]string{"RS256"}), jwt.WithIssuer(idp.URL), jwt.WithAudience(auth.Audience))
	if err != nil || !tok.Valid {
		t.Fatalf("minted token does not verify: %v", err)
	}
	if tok.Header["kid"] != "k1" || claims["sub"] != "operator" {
		t.Fatalf("token header/claims = %v / %v", tok.Header, claims)
	}
	groups, _ := claims["groups"].([]any)
	if len(groups) != 2 || groups[0] != "qits:admin" || groups[1] != "qits:system" {
		t.Fatalf("groups = %v", claims["groups"])
	}
}

func TestStartWiresTheServiceAndResetClearsIt(t *testing.T) {
	env := Start(t)
	for name, v := range map[string]any{
		"Pool": env.Pool, "Store": env.Store, "Peers": env.Peers, "Registry": env.Registry, "Gc": env.Gc,
		"Scan": env.Scan, "SbomCheck": env.SbomCheck, "Executor": env.Executor, "Reads": env.Reads,
		"Cleanup": env.Cleanup, "Announcer": env.Announcer, "Idp": env.Idp, "Server": env.Server,
	} {
		if v == nil {
			t.Fatalf("Env.%s is nil", name)
		}
	}
	if env.URL != env.Server.URL {
		t.Fatalf("URL = %s, server at %s", env.URL, env.Server.URL)
	}
	// The sleepers are stubbed so retries do not wait.
	if err := env.Gc.Sleeper(context.Background(), time.Hour); err != nil {
		t.Fatal(err)
	}
	if err := env.Scan.Sleeper(context.Background(), time.Hour); err != nil {
		t.Fatal(err)
	}
	if err := env.Cleanup.Sleeper(context.Background(), time.Hour); err != nil {
		t.Fatal(err)
	}

	// The API is behind the fake IdP: no token is refused, a minted one is let in.
	resp, err := http.Get(env.URL + "/orchestrator/api/processes")
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("anonymous GET = %d, want 401", resp.StatusCode)
	}
	bearer := env.Idp.Mint(t, "operator", "qits:admin")
	var procs []map[string]any
	if code := do(t, http.MethodGet, env.URL+"/orchestrator/api/processes", bearer, &procs); code != http.StatusOK || len(procs) != 3 {
		t.Fatalf("GET processes = %d, %d processes", code, len(procs))
	}
	if ready := do(t, http.MethodGet, env.URL+"/orchestrator/q/health/ready", "", nil); ready != http.StatusOK {
		t.Fatalf("readiness = %d", ready)
	}

	// A run started over HTTP goes through the executor, the store and the fake peers.
	var started struct {
		ID string `json:"id"`
	}
	if code := do(t, http.MethodPost, env.URL+"/orchestrator/api/processes/"+sbomcheck.Kind+"/runs", bearer, &started); code != http.StatusAccepted || started.ID == "" {
		t.Fatalf("POST run = %d, %+v", code, started)
	}
	env.AwaitNoActiveRun(t)
	run, err := env.Store.GetRun(context.Background(), started.ID)
	if err != nil || run == nil || run.Status == string(process.StatusRunning) {
		t.Fatalf("run after await = %+v, %v", run, err)
	}
	published := env.DrainPublished()
	if !containsName(published, bus.EventProcessRunChanged) {
		t.Fatalf("published = %v, want %s", published, bus.EventProcessRunChanged)
	}
	if again := env.DrainPublished(); len(again) != 0 {
		t.Fatalf("DrainPublished did not clear: %v", again)
	}

	env.Peers.Answer("/x", OkAnswer("{}"))
	env.Peers.Get(context.Background(), peer.TargetSystem, "/x")
	env.Announcer.RunChanged(context.Background(), orchrun.RunChange{Kind: sbomcheck.Kind, RunID: started.ID, ChangedAt: time.Now()})
	env.Reset(t)
	if runs, _ := env.Store.ListRuns(context.Background(), sbomcheck.Kind, 20); len(runs) != 0 {
		t.Fatalf("Reset kept %d runs", len(runs))
	}
	if env.Peers.CallsTo("/x") != 0 || len(env.DrainPublished()) != 0 {
		t.Fatal("Reset kept peer calls or published events")
	}
}

func TestAwaitNoActiveRunWaitsForTheRunToClose(t *testing.T) {
	env := Start(t)
	ctx := context.Background()
	id, err := env.Store.Open(ctx, sbomcheck.Kind, process.TriggerManual, false, nil, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	closed := make(chan struct{})
	go func() {
		defer close(closed)
		time.Sleep(50 * time.Millisecond)
		_ = env.Store.Close(ctx, id, process.StatusSucceeded, "done", time.Now())
	}()
	env.AwaitNoActiveRun(t)
	<-closed
	if active, _ := env.Store.ActiveRun(ctx, sbomcheck.Kind); active != nil {
		t.Fatal("AwaitNoActiveRun returned while a run was active")
	}
}

func getJSON(t *testing.T, url string, into any) {
	t.Helper()
	if code := do(t, http.MethodGet, url, "", into); code != http.StatusOK {
		t.Fatalf("GET %s = %d", url, code)
	}
}

func do(t *testing.T, method, url, bearer string, into any) int {
	t.Helper()
	req, err := http.NewRequest(method, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if into != nil && resp.StatusCode < 300 {
		if err := json.NewDecoder(resp.Body).Decode(into); err != nil {
			t.Fatalf("decode %s %s: %v", method, url, err)
		}
	}
	return resp.StatusCode
}

func containsName(names []string, want string) bool {
	for _, n := range names {
		if n == want {
			return true
		}
	}
	return false
}
