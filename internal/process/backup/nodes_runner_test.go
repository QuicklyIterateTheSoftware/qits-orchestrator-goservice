package backup

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/peer"
)

func TestExecRunnerBackupDirectoryOnNode(t *testing.T) {
	var (
		mu         sync.Mutex
		putReq     NodesContainerRequest
		putID      string
		getCalls   int
		logsCalls  int
		deleteID   string
		authHeader string
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		authHeader = r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "application/json")

		rest := strings.TrimPrefix(r.URL.Path, "/nodes/api/containers/")
		switch {
		case r.Method == http.MethodPut && !strings.Contains(rest, "/"):
			putID = rest
			if err := json.NewDecoder(r.Body).Decode(&putReq); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(NodesContainerState{ID: putID, State: "waiting"})

		case r.Method == http.MethodGet && !strings.Contains(rest, "/"):
			getCalls++
			if getCalls == 1 {
				_ = json.NewEncoder(w).Encode(NodesContainerState{ID: rest, State: "running"})
				return
			}
			zero := int32(0)
			_ = json.NewEncoder(w).Encode(NodesContainerState{ID: rest, State: "exited", ExitCode: &zero})

		case r.Method == http.MethodGet && strings.HasSuffix(rest, "/logs"):
			logsCalls++
			_ = json.NewEncoder(w).Encode(NodesContainerLogs{
				Lines: []NodesContainerLogLine{
					{At: time.Now().UTC(), Stream: "stdout", Text: `{"message_type":"status","percent_done":0.5}`},
					{At: time.Now().UTC(), Stream: "stdout", Text: `{"message_type":"summary","snapshot_id":"abc12345","total_bytes_processed":4096,"data_added":1024}`},
				},
			})

		case r.Method == http.MethodDelete && !strings.Contains(rest, "/"):
			deleteID = rest
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(NodesContainerState{ID: rest, State: "ending"})

		default:
			http.Error(w, "unexpected "+r.Method+" "+r.URL.Path, http.StatusNotFound)
		}
	}))
	defer srv.Close()

	targets := config.TestTargets()
	targets.Nodes = srv.URL
	tok := peer.TokenFunc(func(context.Context) (string, error) { return "test-bearer-token", nil })
	peers := peer.NewHTTPClient(targets, 10*time.Second, tok, nil)
	peers.HTTP = srv.Client()

	runner := NewExecRunner(config.BackupConfig{
		Repository:     "rest:http://100.97.0.2:8000/",
		Password:       "super-secret",
		RunnerImage:    "registry.qits.example.test/build-images/backup-runner:2026.1230.212006",
		CommandTimeout: 30 * time.Second,
	}, config.RestoreTestConfig{})
	runner.Peers = peers
	runner.RegistryLogin = &NodesRegistryLogin{Username: "dev-qits-orchestrator", Password: "client-secret"}
	runner.PollInterval = 5 * time.Millisecond

	res, err := runner.BackupDirectory(context.Background(), BackupDirectoryRequest{
		RunID:       "run-1",
		ProjectSlug: "qits",
		Component:   "qits-githost",
		DirName:     "data",
		HostPath:    "/srv/qits/qits-githost/data",
		Node:        "ubuntu-16gb-fsn1-1",
		Policy:      DefaultCopies(),
		RetainUntil: time.Date(2027, 1, 7, 0, 0, 0, 0, time.UTC),
	})
	if err != nil {
		t.Fatalf("BackupDirectory failed: %v", err)
	}
	if res.SnapshotID != "abc12345" || res.SizeBytes != 4096 || res.DataAdded != 1024 {
		t.Fatalf("unexpected result: %+v", res)
	}

	mu.Lock()
	defer mu.Unlock()
	if authHeader != "Bearer test-bearer-token" {
		t.Errorf("Authorization = %q", authHeader)
	}
	if putID == "" || deleteID != putID {
		t.Errorf("expected container %q to be given up, got deleteID=%q", putID, deleteID)
	}
	if putReq.Consumer != "qits-orchestrator" || putReq.Node != "ubuntu-16gb-fsn1-1" || !putReq.Job {
		t.Errorf("unexpected putReq: %+v", putReq)
	}
	if putReq.RegistryLogin == nil || putReq.RegistryLogin.Username != "dev-qits-orchestrator" || putReq.RegistryLogin.Password != "client-secret" {
		t.Errorf("unexpected registryLogin: %+v", putReq.RegistryLogin)
	}
	if len(putReq.Directories) != 1 || putReq.Directories[0].Source != "/srv/qits/qits-githost/data" || putReq.Directories[0].Path != "/srv/qits/qits-githost/data" || !putReq.Directories[0].ReadOnly {
		t.Errorf("unexpected directories: %+v", putReq.Directories)
	}
	if putReq.Secrets["RESTIC_REPOSITORY"] != "rest:http://100.97.0.2:8000/" || putReq.Secrets["RESTIC_PASSWORD"] != "super-secret" {
		t.Errorf("unexpected secrets: %+v", putReq.Secrets)
	}
	if getCalls != 2 || logsCalls != 1 {
		t.Errorf("getCalls=%d logsCalls=%d", getCalls, logsCalls)
	}
}

func TestExecRunnerRestoreDirectoryOnNodeFailureGivesUpContainer(t *testing.T) {
	var (
		mu       sync.Mutex
		putReq   NodesContainerRequest
		deleteID string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		rest := strings.TrimPrefix(r.URL.Path, "/nodes/api/containers/")
		switch {
		case r.Method == http.MethodPut:
			_ = json.NewDecoder(r.Body).Decode(&putReq)
			w.WriteHeader(http.StatusCreated)
			exitOne := int32(1)
			_ = json.NewEncoder(w).Encode(NodesContainerState{ID: rest, State: "exited", ExitCode: &exitOne})
		case r.Method == http.MethodGet && strings.HasSuffix(rest, "/logs"):
			_ = json.NewEncoder(w).Encode(NodesContainerLogs{
				Lines: []NodesContainerLogLine{
					{At: time.Now().UTC(), Stream: "stderr", Text: "Fatal: wrong password"},
				},
			})
		case r.Method == http.MethodDelete:
			deleteID = rest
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

	runner := NewExecRunner(config.BackupConfig{
		Repository:     "rest:http://100.97.0.2:8000/",
		Password:       "bad",
		RunnerImage:    "registry.qits.example.test/build-images/backup-runner:2026.1230.212006",
		CommandTimeout: 30 * time.Second,
	}, config.RestoreTestConfig{})
	runner.Peers = peers
	runner.RegistryLogin = &NodesRegistryLogin{Username: "dev-qits-orchestrator", Password: "client-secret"}
	runner.PollInterval = 5 * time.Millisecond

	_, err := runner.RestoreDirectory(context.Background(), RestoreLiveDirRequest{
		SnapshotID:  "snap123",
		ProjectSlug: "qits",
		Component:   "qits-githost",
		DirName:     "data",
		HostPath:    "/srv/qits/qits-githost/data",
		Node:        "ubuntu-16gb-fsn1-1",
	})
	if err == nil || !strings.Contains(err.Error(), "Fatal: wrong password") {
		t.Fatalf("expected stderr error, got: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if deleteID == "" {
		t.Fatalf("expected container to be given up on failure")
	}
	if len(putReq.Directories) != 1 || putReq.Directories[0].ReadOnly {
		t.Fatalf("expected read-write directory mount on restore, got: %+v", putReq.Directories)
	}
}
