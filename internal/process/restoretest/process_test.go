package restoretest_test

import (
	"context"
	"testing"
	"time"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/nodescontrol"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/backup"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/restoretest"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/store"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/testkit"
)

func TestMain(m *testing.M) { testkit.Main(m) }

func scriptHealthyRestoreNode(peers *testkit.FakePeers) {
	peers.Answer(nodescontrol.BackupPath, testkit.OkAnswer(`{
		"backupHost":{"nodeId":"id-ws","target":"ws-proof","url":"https://ws-proof.nodes.wohlben.eu/","path":"/srv/backup","state":"serving"},
		"restoreTestNodes":[{"nodeId":"id-lap","target":"qits-laptop","online":true,"dockerReady":true}]
	}`))
	peers.Answer(nodescontrol.NodesPath, testkit.OkAnswer(`[
		{"id":"id-lap","target":"qits-laptop","maintenance":null,"health":null,"capabilities":{"docker":true}}
	]`))
	peers.Answer(nodescontrol.ResourcesPath, testkit.OkAnswer(`[
		{"nodeId":"id-lap","target":"qits-laptop","state":"current","fileSystems":[{"mountPoint":"/","sizeBytes":107374182400,"availableBytes":53687091200}]}
	]`))
}

func TestRestoreTestProcess_RecordsVerifiedOutcome(t *testing.T) {
	pool := testkit.OpenDB(t)
	bs := store.NewBackupStore(pool)
	ctx := context.Background()
	now := time.Date(2026, 12, 30, 4, 0, 0, 0, time.UTC)

	if err := bs.RecordSnapshot(ctx, store.InsertBackupSnapshotParams{
		SnapshotID:     "snap-db-1",
		RunID:          "00000000-0000-4000-8000-000000000001",
		ProjectSlug:    "qits",
		Component:      "qits-release",
		Kind:           backup.ItemKindDatabase,
		ItemName:       "qits_release",
		CreatedAt:      now.Add(-2 * time.Hour),
		RetainUntil:    now.Add(7 * 24 * time.Hour),
		SizeBytes:      4096,
		ExclusiveBytes: 4096,
	}); err != nil {
		t.Fatalf("seed snapshot: %v", err)
	}

	peers := testkit.NewFakePeers()
	scriptHealthyRestoreNode(peers)
	proc := restoretest.New(config.ShippedDefaults("").RestoreTest, bs, &testkit.FakeBackupRunner{})
	proc.Now = func() time.Time { return now }
	rc := process.NewRunContext("00000000-0000-4000-8000-000000000002", false, peers)

	for _, s := range proc.Steps() {
		res := s.Body(ctx, rc)
		if res.Answer != nil {
			rc.Record(s.ID, res.Answer.RawJSON, res.Answer.Body)
		}
		if res.Status != process.StatusSucceeded && res.Status != process.StatusSkipped {
			t.Fatalf("step %s = %s (err=%v)", s.ID, res.Status, res.Error)
		}
	}

	got, err := bs.LatestRestoreTestByComponent(ctx, "qits", "qits-release")
	if err != nil {
		t.Fatalf("read restore test: %v", err)
	}
	if got == nil || got.Status != string(process.StatusSucceeded) || got.SnapshotID != "snap-db-1" || got.VerifiedTables != 3 || !got.ExcludedTablesEmpty {
		t.Fatalf("unexpected restore test row: %+v", got)
	}
}

func TestRestoreTestProcess_RestoresDirectorySnapshotsAndRunsGitFsckForGithost(t *testing.T) {
	pool := testkit.OpenDB(t)
	bs := store.NewBackupStore(pool)
	ctx := context.Background()
	now := time.Date(2026, 12, 30, 4, 0, 0, 0, time.UTC)

	if err := bs.RecordSnapshot(ctx, store.InsertBackupSnapshotParams{
		SnapshotID:     "snap-githost-repos-1",
		RunID:          "00000000-0000-4000-8000-000000000001",
		ProjectSlug:    "qits",
		Component:      "qits-githost",
		Kind:           backup.ItemKindDirectory,
		ItemName:       "repos",
		CreatedAt:      now.Add(-2 * time.Hour),
		RetainUntil:    now.Add(7 * 24 * time.Hour),
		SizeBytes:      8192,
		ExclusiveBytes: 2048,
	}); err != nil {
		t.Fatalf("seed githost snapshot: %v", err)
	}
	if err := bs.RecordSnapshot(ctx, store.InsertBackupSnapshotParams{
		SnapshotID:     "snap-workspaces-transcripts-1",
		RunID:          "00000000-0000-4000-8000-000000000001",
		ProjectSlug:    "qits",
		Component:      "qits-workspaces",
		Kind:           backup.ItemKindDirectory,
		ItemName:       "transcripts",
		CreatedAt:      now.Add(-2 * time.Hour),
		RetainUntil:    now.Add(7 * 24 * time.Hour),
		SizeBytes:      4096,
		ExclusiveBytes: 1024,
	}); err != nil {
		t.Fatalf("seed workspaces snapshot: %v", err)
	}

	peers := testkit.NewFakePeers()
	scriptHealthyRestoreNode(peers)
	runner := &testkit.FakeBackupRunner{}
	proc := restoretest.New(config.ShippedDefaults("").RestoreTest, bs, runner)
	proc.Now = func() time.Time { return now }
	rc := process.NewRunContext("00000000-0000-4000-8000-000000000003", false, peers)

	for _, s := range proc.Steps() {
		res := s.Body(ctx, rc)
		if res.Answer != nil {
			rc.Record(s.ID, res.Answer.RawJSON, res.Answer.Body)
		}
		if res.Status != process.StatusSucceeded && res.Status != process.StatusSkipped {
			t.Fatalf("step %s = %s (err=%v)", s.ID, res.Status, res.Error)
		}
	}

	if len(runner.RestoredFilesTest) != 2 {
		t.Fatalf("RestoredFilesTest calls = %d, want 2", len(runner.RestoredFilesTest))
	}
	sawGithostVerify := false
	sawWorkspacesNoGit := false
	for _, req := range runner.RestoredFilesTest {
		if req.Component == "qits-githost" && req.VerifyGit {
			sawGithostVerify = true
		}
		if req.Component == "qits-workspaces" && !req.VerifyGit {
			sawWorkspacesNoGit = true
		}
	}
	if !sawGithostVerify || !sawWorkspacesNoGit {
		t.Fatalf("unexpected RestoreFilesTest requests: %+v", runner.RestoredFilesTest)
	}

	got, err := bs.LatestRestoreTestByComponent(ctx, "qits", "qits-githost")
	if err != nil {
		t.Fatalf("read githost restore test: %v", err)
	}
	if got == nil || got.Status != string(process.StatusSucceeded) || got.ItemKind != backup.ItemKindDirectory || got.VerifiedTables != 2 {
		t.Fatalf("unexpected githost restore test row: %+v", got)
	}
}
