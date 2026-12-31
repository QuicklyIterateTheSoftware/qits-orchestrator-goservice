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
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"qits.wohlben.eu/qits-integrations-golib/auth"
	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/health"
	"qits.wohlben.eu/qits-integrations-golib/pgtest"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/bus"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/peer"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/backup"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/gc"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/restoretest"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/sbomcheck"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/scan"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/run"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/server"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/store"
	"qits.wohlben.eu/qits-orchestrator-goservice/migrations"
)

// Main runs a test package attached to the shared test Postgres.
func Main(m *testing.M) {
	os.Exit(pgtest.Run(m))
}

// OpenDB opens a fresh database of the shared test Postgres with every
// migration applied. The pool is closed and the database dropped when t ends.
func OpenDB(t *testing.T) *db.Pool {
	t.Helper()
	pool := OpenEmptyDB(t)
	if _, err := migrations.Apply(context.Background(), pool); err != nil {
		t.Fatalf("apply migrations: %v", err)
	}
	return pool
}

// OpenEmptyDB is OpenDB without the migrations.
func OpenEmptyDB(t *testing.T) *db.Pool {
	t.Helper()
	cfg, err := pgxpool.ParseConfig(pgtest.Database(t, nil))
	if err != nil {
		t.Fatalf("parse test database dsn: %v", err)
	}
	pool, err := db.Open(context.Background(), cfg)
	if err != nil {
		t.Fatalf("open test database: %v", err)
	}
	t.Cleanup(pool.Close) // runs before pgtest drops the database
	return pool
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
	case peer.TargetNodes:
		base = f.Targets.Nodes
	case peer.TargetRelease:
		base = f.Targets.Release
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

func (f *FakePeers) Put(_ context.Context, target, path string, body *string) peer.Exchange {
	return f.exchange(http.MethodPut, target, path, body)
}

func (f *FakePeers) PutWithTimeout(_ context.Context, target, path string, body *string, _ time.Duration) peer.Exchange {
	return f.exchange(http.MethodPut, target, path, body)
}

func (f *FakePeers) Delete(_ context.Context, target, path string) peer.Exchange {
	return f.exchange(http.MethodDelete, target, path, nil)
}

func (f *FakePeers) DeleteWithTimeout(_ context.Context, target, path string, _ time.Duration) peer.Exchange {
	return f.exchange(http.MethodDelete, target, path, nil)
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

// FakeBackupRunner is an in-memory backup.Runner for integration and contract tests.
type FakeBackupRunner struct {
	mu                sync.Mutex
	Snapshots         []backup.SnapshotRecord
	Forgotten         []string
	RepoTotal         int64
	DumpDataAdded     int64
	RestoreDBErr      error
	RestoreDirErr     error
	RestoredDBs       []backup.RestoreLiveDBRequest
	RestoredDirs      []backup.RestoreLiveDirRequest
	RestoredFilesTest []backup.RestoreFilesRequest
}

func (r *FakeBackupRunner) EnsureRepository(context.Context) error { return nil }

func (r *FakeBackupRunner) DumpDatabase(_ context.Context, req backup.DumpRequest) (backup.DumpResult, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	id := fmt.Sprintf("snap-%s-%d", req.Database, len(r.Snapshots)+1)
	now := time.Now().UTC()
	r.Snapshots = append(r.Snapshots, backup.SnapshotRecord{
		ID:          id,
		RunID:       req.RunID,
		ProjectSlug: req.ProjectSlug,
		Component:   req.Component,
		Kind:        backup.ItemKindDatabase,
		ItemName:    req.Database,
		CreatedAt:   now,
		Policy:      req.Policy,
		RetainUntil: req.RetainUntil,
	})
	return backup.DumpResult{
		SnapshotID: id,
		CreatedAt:  now,
		SizeBytes:  4096,
		DataAdded:  r.DumpDataAdded,
		Filename:   backup.StdinFilename(req.Component, req.Database),
	}, nil
}

func (r *FakeBackupRunner) BackupDirectory(_ context.Context, req backup.BackupDirectoryRequest) (backup.BackupDirectoryResult, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	id := fmt.Sprintf("snap-%s-%s-%d", req.Component, req.DirName, len(r.Snapshots)+1)
	now := time.Now().UTC()
	r.Snapshots = append(r.Snapshots, backup.SnapshotRecord{
		ID:          id,
		RunID:       req.RunID,
		ProjectSlug: req.ProjectSlug,
		Component:   req.Component,
		Kind:        backup.ItemKindDirectory,
		ItemName:    req.DirName,
		CreatedAt:   now,
		Policy:      req.Policy,
		RetainUntil: req.RetainUntil,
	})
	return backup.BackupDirectoryResult{
		SnapshotID: id,
		CreatedAt:  now,
		SizeBytes:  8192,
		DataAdded:  2048,
	}, nil
}

func (r *FakeBackupRunner) ListSnapshots(context.Context) ([]backup.SnapshotRecord, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]backup.SnapshotRecord(nil), r.Snapshots...), nil
}

func (r *FakeBackupRunner) ForgetAndPrune(_ context.Context, ids []string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.Forgotten = append(r.Forgotten, ids...)
	drop := make(map[string]bool, len(ids))
	for _, id := range ids {
		drop[id] = true
	}
	kept := r.Snapshots[:0]
	for _, s := range r.Snapshots {
		if !drop[s.ID] {
			kept = append(kept, s)
		}
	}
	r.Snapshots = kept
	return nil
}

func (r *FakeBackupRunner) RepoStats(context.Context) (backup.RepoStatsResult, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	total := r.RepoTotal
	if total == 0 {
		total = int64(len(r.Snapshots)) * 4096
	}
	return backup.RepoStatsResult{
		TotalBytes:    total,
		SnapshotCount: int32(len(r.Snapshots)),
	}, nil
}

func (r *FakeBackupRunner) CheckRepository(context.Context) (string, error) {
	return "no errors were found", nil
}

func (r *FakeBackupRunner) RestoreDatabaseTest(_ context.Context, req backup.RestoreDBRequest) (backup.RestoreDBResult, error) {
	return backup.RestoreDBResult{
		VerifiedTables:      3,
		ExcludedTablesEmpty: true,
		Detail:              fmt.Sprintf("restored 3 tables for %s", req.Database),
	}, nil
}

func (r *FakeBackupRunner) RestoreFilesTest(_ context.Context, req backup.RestoreFilesRequest) (backup.RestoreFilesResult, error) {
	r.mu.Lock()
	r.RestoredFilesTest = append(r.RestoredFilesTest, req)
	r.mu.Unlock()
	var repos int32
	detail := fmt.Sprintf("restored 5 file(s) from %s", req.SnapshotID)
	if req.VerifyGit {
		repos = 2
		detail = fmt.Sprintf("restored 5 file(s) and verified %d bare git repo(s) with git fsck --connectivity-only", repos)
	}
	return backup.RestoreFilesResult{
		RestoredFiles: 5,
		VerifiedRepos: repos,
		Detail:        detail,
	}, nil
}

func (r *FakeBackupRunner) RestoreDatabase(_ context.Context, req backup.RestoreLiveDBRequest) (backup.RestoreLiveDBResult, error) {
	r.mu.Lock()
	r.RestoredDBs = append(r.RestoredDBs, req)
	err := r.RestoreDBErr
	r.mu.Unlock()
	if err != nil {
		return backup.RestoreLiveDBResult{}, err
	}
	return backup.RestoreLiveDBResult{
		Detail: fmt.Sprintf("restored database %s from snapshot %s", req.Database, req.SnapshotID),
	}, nil
}

func (r *FakeBackupRunner) RestoreDirectory(_ context.Context, req backup.RestoreLiveDirRequest) (backup.RestoreLiveDirResult, error) {
	r.mu.Lock()
	r.RestoredDirs = append(r.RestoredDirs, req)
	err := r.RestoreDirErr
	r.mu.Unlock()
	if err != nil {
		return backup.RestoreLiveDirResult{}, err
	}
	return backup.RestoreLiveDirResult{
		Detail: fmt.Sprintf("restored directory %s (%s) from snapshot %s", req.DirName, req.HostPath, req.SnapshotID),
	}, nil
}

// Env is a full test harness for qits-orchestrator-goservice.
type Env struct {
	Pool         *db.Pool
	Store        *store.RunStore
	BackupStore  *store.BackupStore
	BackupRunner *FakeBackupRunner
	Peers        *FakePeers
	Registry     *process.Registry
	Gc           *gc.Process
	Scan         *scan.Process
	SbomCheck    *sbomcheck.Process
	Backup       *backup.Process
	RestoreTest  *restoretest.Process
	Executor     *run.Executor
	Reads        *run.Reads
	Cleanup      *gc.ArtifactsCleanup
	Announcer    *bus.Announcer
	Idp          *Idp
	Server       *httptest.Server
	URL          string

	pubMu     sync.Mutex
	published []string
}

// Start boots a migrated test DB, fake peers, fake IdP, executor, and HTTP server.
func Start(t *testing.T) *Env {
	t.Helper()
	pool := OpenDB(t)
	cfg := config.ShippedDefaults("")
	runStore := store.NewRunStore(pool, cfg.RunsAbandonAfter, nil)
	backupStore := store.NewBackupStore(pool)
	fakeRunner := &FakeBackupRunner{}
	fakePeers := NewFakePeers()

	gcProc := gc.New(cfg.Gc)
	gcProc.Sleeper = func(context.Context, time.Duration) error { return nil }
	scanProc := scan.New(cfg.Scan)
	scanProc.Sleeper = func(context.Context, time.Duration) error { return nil }
	sbomProc := sbomcheck.New(cfg.SbomCheck)
	backupProc := backup.New(cfg.Backup, backupStore, fakeRunner)
	restoreTestProc := restoretest.New(cfg.RestoreTest, backupStore, fakeRunner)
	reg := process.NewRegistry(gcProc, scanProc, sbomProc, backupProc, restoreTestProc)

	announcer := bus.NewAnnouncer(nil)
	env := &Env{
		Pool:         pool,
		Store:        runStore,
		BackupStore:  backupStore,
		BackupRunner: fakeRunner,
		Peers:        fakePeers,
		Registry:     reg,
		Gc:           gcProc,
		Scan:         scanProc,
		SbomCheck:    sbomProc,
		Backup:       backupProc,
		RestoreTest:  restoreTestProc,
		Announcer:    announcer,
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
		Auth:             validator,
		Registry:         reg,
		Reads:            reads,
		Executor:         exec,
		RunStore:         runStore,
		Cleanup:          cleanup,
		BackupStore:      backupStore,
		BackupRunner:     fakeRunner,
		BackupRepository: cfg.Backup.Repository,
		Peers:            fakePeers,
		RestoreScalePoll: 5 * time.Millisecond,
		RestoreScaleWait: 2 * time.Second,
		Probes:           &probes,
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

// Reset truncates all tables, clears fake peers, and clears recorded events.
func (e *Env) Reset(t *testing.T) {
	t.Helper()
	e.AwaitNoActiveRun(t)
	if _, err := e.Pool.Exec(context.Background(), "TRUNCATE TABLE op_step, op_run, backup_item, backup_component, backup_snapshot, backup_repo_stats, backup_restore_test"); err != nil {
		t.Fatalf("truncate tables: %v", err)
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
