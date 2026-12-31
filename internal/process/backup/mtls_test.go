package backup

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/nodescontrol"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/peer"
)

func TestRedactRepositoryURL(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"", ""},
		{"/srv/qits/orchestrator/backup", "/srv/qits/orchestrator/backup"},
		{"rest:https://ws-proof.nodes.wohlben.eu/", "rest:https://ws-proof.nodes.wohlben.eu/"},
		{"rest:https://user:super-secret@ws-proof.nodes.wohlben.eu/", "rest:https://ws-proof.nodes.wohlben.eu/"},
		{"rest:http://admin:pw@100.97.0.2:8000/repo", "rest:http://100.97.0.2:8000/repo"},
		{"https://tok:pass@backup.example.test/data", "https://backup.example.test/data"},
		{"s3:https://key:secret@s3.example.test/bucket", "s3:https://s3.example.test/bucket"},
	}
	for _, tc := range cases {
		if got := RedactRepositoryURL(tc.in); got != tc.want {
			t.Errorf("RedactRepositoryURL(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestFormatResticRestURLAndIsHTTPS(t *testing.T) {
	if got := FormatResticRestURL("https://ws-proof.nodes.wohlben.eu/"); got != "rest:https://ws-proof.nodes.wohlben.eu/" {
		t.Fatalf("FormatResticRestURL = %q", got)
	}
	if got := FormatResticRestURL("rest:https://ws-proof.nodes.wohlben.eu/"); got != "rest:https://ws-proof.nodes.wohlben.eu/" {
		t.Fatalf("FormatResticRestURL idempotent = %q", got)
	}
	if !IsHTTPSRepository("rest:https://ws-proof.nodes.wohlben.eu/") {
		t.Fatal("expected rest:https:// to be HTTPS")
	}
	if IsHTTPSRepository("rest:http://100.97.0.2:8000/") || IsHTTPSRepository("/srv/qits/orchestrator/backup") {
		t.Fatal("expected http/local not to be HTTPS")
	}
}

func makeTestTLSCert(t *testing.T, notBefore, notAfter time.Time) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(42),
		Subject:      pkix.Name{CommonName: "qits-orchestrator"},
		NotBefore:    notBefore,
		NotAfter:     notAfter,
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create cert: %v", err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parse cert: %v", err)
	}
	return tls.Certificate{
		Certificate: [][]byte{der},
		PrivateKey:  key,
		Leaf:        leaf,
	}
}

func TestWorkloadCertCacheMintCacheAndRenew(t *testing.T) {
	now := time.Date(2026, 12, 31, 10, 0, 0, 0, time.UTC)
	var issued atomic.Int32
	cache := &WorkloadCertCache{
		Now: func() time.Time { return now },
		IssueFunc: func(context.Context) (tls.Certificate, error) {
			issued.Add(1)
			return makeTestTLSCert(t, now.Add(-time.Minute), now.Add(24*time.Hour)), nil
		},
	}

	pem1, err := cache.CombinedPEM(context.Background())
	if err != nil {
		t.Fatalf("first CombinedPEM: %v", err)
	}
	if issued.Load() != 1 {
		t.Fatalf("issued = %d, want 1", issued.Load())
	}
	// Verify combined PEM contains both CERTIFICATE and PRIVATE KEY blocks.
	block1, rest := pem.Decode(pem1)
	if block1 == nil || block1.Type != "CERTIFICATE" {
		t.Fatalf("expected CERTIFICATE first block, got %v", block1)
	}
	block2, _ := pem.Decode(rest)
	if block2 == nil || block2.Type != "PRIVATE KEY" {
		t.Fatalf("expected PRIVATE KEY second block, got %v", block2)
	}

	// Within 2/3 of 24h (10h elapsed < 16h): cache hit.
	now = now.Add(10 * time.Hour)
	pem2, err := cache.CombinedPEM(context.Background())
	if err != nil {
		t.Fatalf("cached CombinedPEM: %v", err)
	}
	if issued.Load() != 1 || string(pem2) != string(pem1) {
		t.Fatalf("expected cached cert, issued=%d", issued.Load())
	}

	// Past 2/3 of 24h (17h elapsed >= 16h): renews automatically.
	now = now.Add(7 * time.Hour)
	if _, err := cache.CombinedPEM(context.Background()); err != nil {
		t.Fatalf("renewed CombinedPEM: %v", err)
	}
	if issued.Load() != 2 {
		t.Fatalf("expected renewal at 17h, issued=%d", issued.Load())
	}
}

func TestWriteTempTLSFilesMode0600(t *testing.T) {
	dir, certPath, caPath, err := WriteTempTLSFiles([]byte("CERT-PEM"), []byte("CA-PEM"))
	if err != nil {
		t.Fatalf("WriteTempTLSFiles: %v", err)
	}
	defer os.RemoveAll(dir)

	for _, p := range []string{certPath, caPath} {
		info, err := os.Stat(p)
		if err != nil {
			t.Fatalf("stat %s: %v", p, err)
		}
		if perm := info.Mode().Perm(); perm != 0o600 {
			t.Errorf("%s mode = %o, want 0600", p, perm)
		}
	}
}

func TestResolveRepositoryFromNodesControlAndFallback(t *testing.T) {
	var (
		mu     sync.Mutex
		status int
		body   string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		st, b := status, body
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(st)
		_, _ = w.Write([]byte(b))
	}))
	defer srv.Close()

	targets := config.TestTargets()
	targets.Nodes = srv.URL
	tok := peer.TokenFunc(func(context.Context) (string, error) { return "test-bearer", nil })
	peers := peer.NewHTTPClient(targets, 5*time.Second, tok, nil)
	peers.HTTP = srv.Client()

	runner := NewExecRunner(config.BackupConfig{
		Repository: "/srv/qits/orchestrator/backup",
	}, config.RestoreTestConfig{})
	runner.Peers = peers

	// 1. nodes-control returns configured backupHost -> rest:<url>
	mu.Lock()
	status = http.StatusOK
	body = `{"backupHost":{"nodeId":"n1","target":"ws-proof","url":"https://ws-proof.nodes.wohlben.eu/","path":"/srv/backup","state":"serving"},"restoreTestNodes":[]}`
	mu.Unlock()
	if got, err := runner.ResolveRepository(context.Background()); err != nil || got != "rest:https://ws-proof.nodes.wohlben.eu/" {
		t.Fatalf("ResolveRepository with backupHost = %q, err=%v", got, err)
	}

	// 2. nodes-control reports backupHost == null -> falls back to QITS_BACKUP_REPOSITORY
	mu.Lock()
	status = http.StatusOK
	body = `{"backupHost":null,"restoreTestNodes":[]}`
	mu.Unlock()
	if got, err := runner.ResolveRepository(context.Background()); err != nil || got != "/srv/qits/orchestrator/backup" {
		t.Fatalf("ResolveRepository without backupHost = %q, err=%v", got, err)
	}

	// 3. nodes-control returns 500 -> returns error (does NOT silently fall back to local disk)
	mu.Lock()
	status = http.StatusInternalServerError
	body = `{"message":"boom"}`
	mu.Unlock()
	if _, err := runner.ResolveRepository(context.Background()); err == nil {
		t.Fatal("expected error on 500 from GET /nodes/api/backup")
	}
}

func TestNodesJobsMTLSAndRestoreTestContainers(t *testing.T) {
	var (
		mu       sync.Mutex
		putReqs  []NodesContainerRequest
		nextLogs string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == nodescontrol.BackupPath {
			_ = json.NewEncoder(w).Encode(nodescontrol.BackupResponse{
				BackupHost: &nodescontrol.BackupHost{
					NodeID: "n1",
					Target: "ws-proof",
					URL:    "https://ws-proof.nodes.wohlben.eu/",
					Path:   "/srv/backup",
					State:  "serving",
				},
			})
			return
		}
		rest := strings.TrimPrefix(r.URL.Path, "/nodes/api/containers/")
		switch {
		case r.Method == http.MethodPut:
			var req NodesContainerRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			putReqs = append(putReqs, req)
			zero := int32(0)
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(NodesContainerState{ID: rest, State: "exited", ExitCode: &zero})
		case r.Method == http.MethodGet && strings.HasSuffix(rest, "/logs"):
			var lines []NodesContainerLogLine
			for _, ln := range strings.Split(nextLogs, "\n") {
				if ln != "" {
					lines = append(lines, NodesContainerLogLine{At: time.Now().UTC(), Stream: "stdout", Text: ln})
				}
			}
			_ = json.NewEncoder(w).Encode(NodesContainerLogs{Lines: lines})
		case r.Method == http.MethodDelete:
			w.WriteHeader(http.StatusNoContent)
		default:
			http.Error(w, "unexpected "+r.Method+" "+r.URL.Path, http.StatusNotFound)
		}
	}))
	defer srv.Close()

	targets := config.TestTargets()
	targets.Nodes = srv.URL
	tok := peer.TokenFunc(func(context.Context) (string, error) { return "test-bearer", nil })
	peers := peer.NewHTTPClient(targets, 10*time.Second, tok, nil)
	peers.HTTP = srv.Client()

	now := time.Now().UTC()
	runner := NewExecRunner(config.BackupConfig{
		Repository:     "/srv/fallback",
		Password:       "repo-pass",
		RunnerImage:    "registry.qits.example.test/qits/build-images/backup-runner:2026.1231.103218",
		CommandTimeout: 30 * time.Second,
	}, config.RestoreTestConfig{
		CommandTimeout: 30 * time.Second,
		MemoryMb:       1024,
	})
	runner.Peers = peers
	runner.PollInterval = 5 * time.Millisecond
	runner.TrustAnchorsPEM = func() string { return "-----BEGIN CERTIFICATE-----\nCA\n-----END CERTIFICATE-----" }
	runner.WorkloadCert = &WorkloadCertCache{
		Now: func() time.Time { return now },
		IssueFunc: func(context.Context) (tls.Certificate, error) {
			return makeTestTLSCert(t, now.Add(-time.Minute), now.Add(24*time.Hour)), nil
		},
	}

	// 1. Directory backup on node with HTTPS backup host wraps command with mTLS preamble & passes PEM secrets.
	mu.Lock()
	nextLogs = `{"message_type":"summary","snapshot_id":"snap-dir-1","total_bytes_processed":2048,"data_added":512}`
	mu.Unlock()
	dirRes, err := runner.BackupDirectory(context.Background(), BackupDirectoryRequest{
		RunID:       "r1",
		ProjectSlug: "qits",
		Component:   "qits-githost",
		DirName:     "data",
		HostPath:    "/srv/qits/qits-githost/data",
		Node:        "ubuntu-16gb-fsn1-1",
		Policy:      DefaultCopies(),
		RetainUntil: now.Add(7 * 24 * time.Hour),
	})
	if err != nil || dirRes.SnapshotID != "snap-dir-1" {
		t.Fatalf("BackupDirectory: res=%+v err=%v", dirRes, err)
	}

	// 2. CheckRepositoryOnNode
	mu.Lock()
	nextLogs = "no errors were found"
	mu.Unlock()
	checkOut, err := runner.CheckRepositoryOnNode(context.Background(), "qits-laptop")
	if err != nil || checkOut != "no errors were found" {
		t.Fatalf("CheckRepositoryOnNode: out=%q err=%v", checkOut, err)
	}

	// 3. RestoreDatabasesTestOnNode
	mu.Lock()
	nextLogs = strings.Join([]string{
		"some noisy log line",
		`QITS_RESTORE_RESULT:{"projectSlug":"qits","component":"qits-release","database":"qits_release","snapshotId":"snap-1","verifiedTables":14,"excludedTablesEmpty":true,"detail":"restored 14 tables into rt_1","error":""}`,
		`QITS_RESTORE_RESULT:{"projectSlug":"qits","component":"qits-projects","database":"qits_projects","snapshotId":"snap-2","verifiedTables":8,"excludedTablesEmpty":false,"detail":"restored 8 tables into rt_2; non-empty excluded tables: public.ephemeral (3 rows)","error":""}`,
	}, "\n")
	mu.Unlock()
	dbOutcomes, err := runner.RestoreDatabasesTestOnNode(context.Background(), "qits-laptop", []RestoreDBRequest{
		{
			SnapshotID:     "snap-1",
			ProjectSlug:    "qits",
			Component:      "qits-release",
			Database:       "qits_release",
			ExcludedTables: []ExcludedTablePlan{{Schema: "public", Table: "release_step_log"}},
		},
		{
			SnapshotID:     "snap-2",
			ProjectSlug:    "qits",
			Component:      "qits-projects",
			Database:       "qits_projects",
			ExcludedTables: []ExcludedTablePlan{{Schema: "public", Table: "ephemeral"}},
		},
		{
			SnapshotID:  "snap-3",
			ProjectSlug: "qits",
			Component:   "qits-missing",
			Database:    "qits_missing",
		},
	})
	if err != nil {
		t.Fatalf("RestoreDatabasesTestOnNode: %v", err)
	}
	if len(dbOutcomes) != 3 {
		t.Fatalf("dbOutcomes len = %d, want 3", len(dbOutcomes))
	}
	if dbOutcomes[0].VerifiedTables != 14 || !dbOutcomes[0].ExcludedTablesEmpty || dbOutcomes[0].Error != "" {
		t.Fatalf("unexpected dbOutcomes[0]: %+v", dbOutcomes[0])
	}
	if dbOutcomes[1].ExcludedTablesEmpty {
		t.Fatalf("expected dbOutcomes[1].ExcludedTablesEmpty=false, got %+v", dbOutcomes[1])
	}
	if dbOutcomes[2].Error == "" {
		t.Fatalf("expected missing outcome error for dbOutcomes[2], got %+v", dbOutcomes[2])
	}

	// 4. RestoreFilesTestOnNode
	mu.Lock()
	nextLogs = `QITS_RESTORE_RESULT:{"projectSlug":"qits","component":"qits-githost","dirName":"repos","snapshotId":"snap-git-1","restoredFiles":42,"verifiedRepos":5,"detail":"restored 42 file(s) and verified 5 bare git repo(s) with git fsck --connectivity-only","error":""}`
	mu.Unlock()
	fileOutcomes, err := runner.RestoreFilesTestOnNode(context.Background(), "qits-laptop", []RestoreFilesRequest{
		{
			SnapshotID:  "snap-git-1",
			ProjectSlug: "qits",
			Component:   "qits-githost",
			DirName:     "repos",
			VerifyGit:   true,
		},
	})
	if err != nil {
		t.Fatalf("RestoreFilesTestOnNode: %v", err)
	}
	if len(fileOutcomes) != 1 || fileOutcomes[0].RestoredFiles != 42 || fileOutcomes[0].VerifiedRepos != 5 || fileOutcomes[0].Error != "" {
		t.Fatalf("unexpected fileOutcomes: %+v", fileOutcomes)
	}

	// Inspect all 4 container requests submitted to nodes-control.
	mu.Lock()
	defer mu.Unlock()
	if len(putReqs) != 4 {
		t.Fatalf("putReqs = %d, want 4", len(putReqs))
	}
	// Req 0: directory backup with mTLS secrets & shell wrapper.
	dirReq := putReqs[0]
	if dirReq.Secrets["RESTIC_REPOSITORY"] != "rest:https://ws-proof.nodes.wohlben.eu/" {
		t.Errorf("dirReq repo = %q", dirReq.Secrets["RESTIC_REPOSITORY"])
	}
	if !strings.Contains(dirReq.Secrets[envResticTLSClientCertPEM], "BEGIN CERTIFICATE") || !strings.Contains(dirReq.Secrets[envResticTLSClientCertPEM], "BEGIN PRIVATE KEY") {
		t.Errorf("dirReq missing combined client cert+key PEM secret")
	}
	if dirReq.Secrets[envResticCACertPEM] == "" {
		t.Errorf("dirReq missing CA cert PEM secret")
	}
	if len(dirReq.Command) < 4 || dirReq.Command[0] != "/bin/sh" || !strings.Contains(dirReq.Command[3], "chmod 0600 /tmp/restic-client.pem") {
		t.Errorf("dirReq command not wrapped for mTLS: %v", dirReq.Command)
	}

	// Reqs 1..3: restore-test hardened containers on qits-laptop.
	for i, rtReq := range putReqs[1:] {
		if rtReq.Node != "qits-laptop" || rtReq.User != "70:70" || !rtReq.DropCapabilities || !rtReq.NoNewPrivileges || !rtReq.Job || rtReq.MemoryMb != 1024 {
			t.Errorf("rtReq[%d] container spec wrong: %+v", i, rtReq)
		}
		if len(rtReq.Directories) != 0 {
			t.Errorf("rtReq[%d] should have no host directory mounts: %+v", i, rtReq.Directories)
		}
		if rtReq.Secrets["RESTIC_REPOSITORY"] != "rest:https://ws-proof.nodes.wohlben.eu/" || rtReq.Secrets[envResticTLSClientCertPEM] == "" {
			t.Errorf("rtReq[%d] missing mTLS secrets", i)
		}
	}
	checkScript := putReqs[1].Command[3]
	unlockIdx := strings.Index(checkScript, "\nrestic unlock\n")
	checkIdx := strings.Index(checkScript, "\nexec restic check --no-cache\n")
	if unlockIdx < 0 {
		t.Errorf("restic.check script missing plain restic unlock: %q", checkScript)
	}
	if checkIdx < 0 {
		t.Errorf("restic.check script missing restic check --no-cache: %q", checkScript)
	}
	if unlockIdx >= 0 && checkIdx >= 0 && unlockIdx >= checkIdx {
		t.Errorf("restic.check script must run restic unlock before restic check --no-cache: %q", checkScript)
	}
	if strings.Contains(checkScript, "--remove-all") {
		t.Errorf("restic.check script must never pass --remove-all: %q", checkScript)
	}
	dbScript := putReqs[2].Command[3]
	for _, needle := range []string{"initdb", "pg_ctl", "/tmp/pgsock", "fsync=off", "synchronous_commit=off", "full_page_writes=off", "shared_buffers=128MB", "ON_ERROR_STOP=1", "DROP DATABASE IF EXISTS"} {
		if !strings.Contains(dbScript, needle) {
			t.Errorf("restore.db script missing %q", needle)
		}
	}
	filesScript := putReqs[3].Command[3]
	for _, needle := range []string{"/tmp/restore-dir", "git -c safe.directory='*' --git-dir", "fsck --connectivity-only", "rm -rf /tmp/restore-dir"} {
		if !strings.Contains(filesScript, needle) {
			t.Errorf("restore.files script missing %q", needle)
		}
	}
}

func TestExecRunnerUnlocksStaleLocksBeforeExclusiveOps(t *testing.T) {
	binDir := t.TempDir()
	logPath := binDir + "/restic.log"
	fakeRestic := "#!/bin/sh\nprintf '%s\\n' \"$*\" >> " + logPath + "\n"
	if err := os.WriteFile(binDir+"/restic", []byte(fakeRestic), 0o755); err != nil {
		t.Fatalf("write fake restic: %v", err)
	}
	t.Setenv("PATH", binDir+":"+os.Getenv("PATH"))

	runner := NewExecRunner(config.BackupConfig{
		Repository:     "/tmp/fake-repo",
		Password:       "pw",
		CommandTimeout: 10 * time.Second,
	}, config.RestoreTestConfig{
		CommandTimeout: 10 * time.Second,
	})

	if err := runner.ForgetAndPrune(context.Background(), []string{"snap-a", "snap-b"}); err != nil {
		t.Fatalf("ForgetAndPrune: %v", err)
	}
	if _, err := runner.CheckRepository(context.Background()); err != nil {
		t.Fatalf("CheckRepository: %v", err)
	}

	raw, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatalf("read fake restic log: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	want := []string{
		"unlock",
		"forget --prune snap-a snap-b",
		"unlock",
		"check --no-cache",
	}
	if strings.Join(lines, "\n") != strings.Join(want, "\n") {
		t.Fatalf("restic invocations =\n%s\nwant:\n%s", strings.Join(lines, "\n"), strings.Join(want, "\n"))
	}
}
