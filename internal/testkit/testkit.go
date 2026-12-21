// Package testkit provides an isolated migrated PostgreSQL pool, fake peers,
// fake IdP, and a fully wired HTTP test server backed by pgtest.
package testkit

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"qits.wohlben.eu/qits-integrations-golib/auth"
	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/health"
	"qits.wohlben.eu/qits-integrations-golib/pgtest"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/bus"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/peer"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/gc"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/sbomcheck"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/scan"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/run"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/server"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/store"
	"qits.wohlben.eu/qits-orchestrator-goservice/migrations"
)

var dbSeq atomic.Int64

// Main runs a test package with an embedded Postgres lifecycle.
func Main(m *testing.M) {
	os.Exit(pgtest.Run(m))
}

// OpenDB creates a fresh database on embedded Postgres and runs migrations.
func OpenDB(t *testing.T) *db.Pool {
	t.Helper()
	ctx := context.Background()
	adminDSN := pgtest.DSN(t)

	dbName := fmt.Sprintf("orch_test_%d_%d", os.Getpid(), dbSeq.Add(1))
	conn, err := pgx.Connect(ctx, adminDSN)
	if err != nil {
		t.Fatalf("connect admin postgres: %v", err)
	}
	if err := frugal(ctx, conn, adminDSN); err != nil {
		_ = conn.Close(ctx)
		t.Fatalf("tune test postgres: %v", err)
	}
	if _, err := conn.Exec(ctx, "CREATE DATABASE "+dbName); err != nil {
		_ = conn.Close(ctx)
		t.Fatalf("create test db %s: %v", dbName, err)
	}
	_ = conn.Close(ctx)

	u, err := url.Parse(adminDSN)
	if err != nil {
		t.Fatalf("parse admin dsn: %v", err)
	}
	u.Path = "/" + dbName

	poolCfg, err := pgxpool.ParseConfig(u.String())
	if err != nil {
		t.Fatalf("parse pool config %s: %v", dbName, err)
	}
	pool, err := db.Open(ctx, poolCfg)
	if err != nil {
		t.Fatalf("open test pool %s: %v", dbName, err)
	}
	t.Cleanup(func() {
		pool.Close()
		dropDatabase(adminDSN, dbName)
	})

	if _, err := migrations.Apply(ctx, pool); err != nil {
		t.Fatalf("apply migrations on %s: %v", dbName, err)
	}
	return pool
}

// tuned remembers the servers frugal already set up, by admin DSN.
var tuned sync.Map

// frugal makes a package's Postgres spend as little dynamic shared memory as it
// can, once per server. The test servers of every package run at once and
// share the container's small /dev/shm (64 MB in CI): parallel workers and the
// per-table statistics of many throwaway databases each take segments there,
// and a full /dev/shm fails whichever test asks next with "could not resize
// shared memory segment ... No space left on device" (qits-4301, qits-4304).
func frugal(ctx context.Context, conn *pgx.Conn, adminDSN string) error {
	if _, done := tuned.Load(adminDSN); done {
		return nil
	}
	for _, stmt := range []string{
		"ALTER SYSTEM SET max_parallel_workers_per_gather = 0",
		"ALTER SYSTEM SET max_parallel_maintenance_workers = 0",
		"ALTER SYSTEM SET track_counts = off",
		"SELECT pg_reload_conf()",
	} {
		if _, err := conn.Exec(ctx, stmt); err != nil {
			return fmt.Errorf("%s: %w", stmt, err)
		}
	}
	tuned.Store(adminDSN, true)
	return nil
}

// dropDatabase drops a test's database once its pool is closed, so a package
// that makes many of them does not keep them, and their statistics, alive
// until the server stops. A failure only leaves the database behind.
func dropDatabase(adminDSN, dbName string) {
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, adminDSN)
	if err != nil {
		return
	}
	defer func() { _ = conn.Close(ctx) }()
	_, _ = conn.Exec(ctx, "DROP DATABASE IF EXISTS "+dbName+" WITH (FORCE)")
}

// ScriptedAnswer is one fake peer response.
type ScriptedAnswer struct {
	Status int
	Body   string
	Error  string
}

// OkAnswer creates a 200 JSON scripted answer.
func OkAnswer(body string) ScriptedAnswer { return ScriptedAnswer{Status: 200, Body: body} }

// StatusAnswer creates a scripted answer with a specific HTTP status.
func StatusAnswer(status int, body string) ScriptedAnswer {
	return ScriptedAnswer{Status: status, Body: body}
}

// FakePeers implements peer.Client with programmable answers by path.
type FakePeers struct {
	Targets config.Targets

	mu      sync.Mutex
	answers map[string][]ScriptedAnswer
	calls   map[string][]peer.Call
}

// NewFakePeers creates a FakePeers with %test default URLs.
func NewFakePeers() *FakePeers {
	return &FakePeers{
		Targets: config.TestTargets(),
		answers: make(map[string][]ScriptedAnswer),
		calls:   make(map[string][]peer.Call),
	}
}

// Reset clears all scripted answers and recorded calls.
func (f *FakePeers) Reset() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.answers = make(map[string][]ScriptedAnswer)
	f.calls = make(map[string][]peer.Call)
}

// Answer scripts a persistent response for path.
func (f *FakePeers) Answer(path string, ans ScriptedAnswer) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.answers[path] = []ScriptedAnswer{ans}
}

// AnswerSequence scripts a sequence of responses for path (the last repeats).
func (f *FakePeers) AnswerSequence(path string, seq ...ScriptedAnswer) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.answers[path] = append([]ScriptedAnswer(nil), seq...)
}

// CallsTo returns how many times path was called.
func (f *FakePeers) CallsTo(path string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls[path])
}

// LastCall returns the last call recorded for path.
func (f *FakePeers) LastCall(path string) (peer.Call, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	list := f.calls[path]
	if len(list) == 0 {
		return peer.Call{}, false
	}
	return list[len(list)-1], true
}

// URL resolves path against the configured %test base URL of target.
func (f *FakePeers) URL(target, path string) string {
	var base string
	switch target {
	case peer.TargetArtifacts:
		base = f.Targets.Artifacts
	case peer.TargetSystem:
		base = f.Targets.System
	case peer.TargetDeployments:
		base = f.Targets.Deployments
	case peer.TargetProjects:
		base = f.Targets.Projects
	case peer.TargetGithost:
		base = f.Targets.Githost
	case peer.TargetWorkspaces:
		base = f.Targets.Workspaces
	case peer.TargetMaintenance:
		base = f.Targets.Maintenance
	case peer.TargetIdp:
		base = f.Targets.Idp
	case peer.TargetToggles:
		base = f.Targets.Toggles
	default:
		base = "http://dev-qits-" + target + ":8080"
	}
	return strings.TrimRight(base, "/") + path
}

func (f *FakePeers) Get(_ context.Context, target, path string) peer.Exchange {
	return f.exchange(http.MethodGet, target, path, nil)
}

func (f *FakePeers) GetWithTimeout(_ context.Context, target, path string, _ time.Duration) peer.Exchange {
	return f.exchange(http.MethodGet, target, path, nil)
}

func (f *FakePeers) Post(_ context.Context, target, path string, body *string) peer.Exchange {
	return f.exchange(http.MethodPost, target, path, body)
}

func (f *FakePeers) PostWithTimeout(_ context.Context, target, path string, body *string, _ time.Duration) peer.Exchange {
	return f.exchange(http.MethodPost, target, path, body)
}

func (f *FakePeers) exchange(method, target, path string, body *string) peer.Exchange {
	call := peer.Call{Method: method, URL: f.URL(target, path), Body: body}
	f.mu.Lock()
	f.calls[path] = append(f.calls[path], call)
	seq := f.answers[path]
	var scripted ScriptedAnswer
	found := len(seq) > 0
	if found {
		scripted = seq[0]
		if len(seq) > 1 {
			f.answers[path] = seq[1:]
		}
	}
	f.mu.Unlock()

	if !found {
		msg := fmt.Sprintf("no scripted fake answer for %s %s", method, path)
		return peer.Exchange{Call: call, Answer: peer.Answer{Error: &msg}}
	}
	if scripted.Error != "" {
		msg := scripted.Error
		return peer.Exchange{Call: call, Answer: peer.Answer{Error: &msg}}
	}
	status := scripted.Status
	bodyStr := scripted.Body
	var parsed json.RawMessage
	if trimmed := bytes.TrimSpace([]byte(bodyStr)); len(trimmed) > 0 && json.Valid(trimmed) {
		parsed = append(json.RawMessage(nil), trimmed...)
	}
	return peer.Exchange{
		Call: call,
		Answer: peer.Answer{
			HTTPStatus: &status,
			Body:       &bodyStr,
			RawJSON:    parsed,
		},
	}
}

// Idp is a fake qits-idp signing RS256 tokens for contract and integration tests.
type Idp struct {
	URL string
	key *rsa.PrivateKey
	srv *httptest.Server
}

// NewIdp starts a fake qits-idp for the duration of t.
func NewIdp(t testing.TB) *Idp {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	idp := &Idp{key: key}
	mux := http.NewServeMux()
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	idp.srv = srv
	idp.URL = srv.URL + "/idp"
	mux.HandleFunc("GET /idp/.well-known/openid-configuration", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]string{
			"issuer":   idp.URL,
			"jwks_uri": idp.URL + "/jwks",
		})
	})
	mux.HandleFunc("GET /idp/jwks", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"keys": []map[string]string{{
				"kty": "RSA",
				"kid": "k1",
				"use": "sig",
				"n":   base64.RawURLEncoding.EncodeToString(key.N.Bytes()),
				"e":   base64.RawURLEncoding.EncodeToString(big.NewInt(int64(key.E)).Bytes()),
			}},
		})
	})
	return idp
}

// Mint signs a JWT for sub holding roles.
func (i *Idp) Mint(t testing.TB, sub string, roles ...string) string {
	t.Helper()
	c := jwt.MapClaims{
		"iss":    i.URL,
		"aud":    auth.Audience,
		"sub":    sub,
		"exp":    time.Now().Add(time.Hour).Unix(),
		"iat":    time.Now().Unix(),
		"groups": roles,
	}
	tok := jwt.NewWithClaims(jwt.SigningMethodRS256, c)
	tok.Header["kid"] = "k1"
	s, err := tok.SignedString(i.key)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// Env is a full test harness for qits-orchestrator-goservice.
type Env struct {
	Pool      *db.Pool
	Store     *store.RunStore
	Peers     *FakePeers
	Registry  *process.Registry
	Gc        *gc.Process
	Scan      *scan.Process
	SbomCheck *sbomcheck.Process
	Executor  *run.Executor
	Reads     *run.Reads
	Cleanup   *gc.ArtifactsCleanup
	Announcer *bus.Announcer
	Idp       *Idp
	Server    *httptest.Server
	URL       string

	pubMu     sync.Mutex
	published []string
}

// Start boots a migrated test DB, fake peers, fake IdP, executor, and HTTP server.
func Start(t *testing.T) *Env {
	t.Helper()
	pool := OpenDB(t)
	cfg := config.ShippedDefaults("")
	runStore := store.NewRunStore(pool, cfg.RunsAbandonAfter, nil)
	fakePeers := NewFakePeers()

	gcProc := gc.New(cfg.Gc)
	gcProc.Sleeper = func(context.Context, time.Duration) error { return nil }
	scanProc := scan.New(cfg.Scan)
	scanProc.Sleeper = func(context.Context, time.Duration) error { return nil }
	sbomProc := sbomcheck.New(cfg.SbomCheck)
	reg := process.NewRegistry(gcProc, scanProc, sbomProc)

	announcer := bus.NewAnnouncer(nil)
	env := &Env{
		Pool:      pool,
		Store:     runStore,
		Peers:     fakePeers,
		Registry:  reg,
		Gc:        gcProc,
		Scan:      scanProc,
		SbomCheck: sbomProc,
		Announcer: announcer,
	}
	announcer.SetObserver(func(name string) {
		env.pubMu.Lock()
		env.published = append(env.published, name)
		env.pubMu.Unlock()
	})

	exec := run.NewExecutor(reg, runStore, fakePeers, announcer, nil)
	t.Cleanup(func() { exec.Shutdown(5 * time.Second) })
	reads := run.NewReads(reg, runStore)
	cleanup := gc.NewArtifactsCleanup(cfg.Gc, fakePeers)
	cleanup.Sleeper = func(context.Context, time.Duration) error { return nil }

	idp := NewIdp(t)
	validator := &auth.Validator{IdpURL: idp.URL}
	var probes health.Registry
	probes.AddReadiness("database", pool.Ping)

	h := server.New(server.Deps{
		Auth:     validator,
		Registry: reg,
		Reads:    reads,
		Executor: exec,
		Cleanup:  cleanup,
		Probes:   &probes,
	})
	ts := httptest.NewServer(h)
	t.Cleanup(ts.Close)

	env.Executor = exec
	env.Reads = reads
	env.Cleanup = cleanup
	env.Idp = idp
	env.Server = ts
	env.URL = ts.URL
	return env
}

// DrainPublished returns and clears event names published since the last call.
func (e *Env) DrainPublished() []string {
	e.pubMu.Lock()
	defer e.pubMu.Unlock()
	out := append([]string(nil), e.published...)
	e.published = nil
	return out
}

// Reset truncates op_step and op_run, clears fake peers, and clears recorded events.
func (e *Env) Reset(t *testing.T) {
	t.Helper()
	e.AwaitNoActiveRun(t)
	if _, err := e.Pool.Exec(context.Background(), "TRUNCATE TABLE op_step, op_run"); err != nil {
		t.Fatalf("truncate op_step, op_run: %v", err)
	}
	e.Peers.Reset()
	e.DrainPublished()
}

// AwaitNoActiveRun waits until no process kind has an active RUNNING row.
func (e *Env) AwaitNoActiveRun(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		allIdle := true
		for _, proc := range e.Registry.All() {
			active, err := e.Store.ActiveRun(context.Background(), proc.Kind())
			if err != nil {
				t.Fatalf("check active run for %s: %v", proc.Kind(), err)
			}
			if active != nil {
				allIdle = false
				break
			}
		}
		if allIdle {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for active run to finish")
}
