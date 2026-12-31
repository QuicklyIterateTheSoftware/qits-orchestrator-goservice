package restoretest_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/backupmetrics"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/nodescontrol"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/backup"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/restoretest"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/store"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/testkit"
)

const giB int64 = 1 << 30

func TestComputeRequiredScratchFrom(t *testing.T) {
	// 1. Unmeasured (empty) -> 2 GiB floor.
	est := restoretest.ComputeRequiredScratchFrom(nil, nil)
	if est.RequiredScratchBytes != 2*giB {
		t.Fatalf("unmeasured scratch = %d, want %d", est.RequiredScratchBytes, 2*giB)
	}

	// 2. DB dominates: max(data_bytes=3 GiB, latest_snap=4 GiB) = 4 GiB -> ceil(4*2.0) + 1 GiB = 9 GiB.
	items := []store.BackupItem{
		{ProjectSlug: "qits", Component: "qits-a", Kind: backup.ItemKindDatabase, Name: "db_a", BackedUp: true, DataBytes: 3 * giB},
		{ProjectSlug: "qits", Component: "qits-b", Kind: backup.ItemKindDirectory, Name: "dir_b", BackedUp: true, DataBytes: 4 * giB},
	}
	snaps := []store.BackupSnapshot{
		// Newest first: 4 GiB wins over older 10 GiB snapshot.
		{ProjectSlug: "qits", Component: "qits-a", Kind: backup.ItemKindDatabase, ItemName: "db_a", SizeBytes: 4 * giB},
		{ProjectSlug: "qits", Component: "qits-a", Kind: backup.ItemKindDatabase, ItemName: "db_a", SizeBytes: 10 * giB},
	}
	est = restoretest.ComputeRequiredScratchFrom(items, snaps)
	if est.MaxDBBytes != 4*giB || est.MaxDirBytes != 4*giB || est.RequiredScratchBytes != 9*giB {
		t.Fatalf("db-dominant estimate = %+v, want maxDB=4GiB maxDir=4GiB req=9GiB", est)
	}

	// 3. Dir dominates: dir=10 GiB -> ceil(10*1.25)=12.5 GiB + 1 GiB = 13.5 GiB.
	items[1].DataBytes = 10 * giB
	est = restoretest.ComputeRequiredScratchFrom(items, snaps)
	wantDirReq := int64(13.5*float64(giB)) + 0
	if est.RequiredScratchBytes != wantDirReq {
		t.Fatalf("dir-dominant scratch = %d, want %d", est.RequiredScratchBytes, wantDirReq)
	}
}

func TestComputeReserve(t *testing.T) {
	// 50 GiB disk * 0.20 = 10 GiB < 15 GiB floor -> 15 GiB.
	if got := restoretest.ComputeReserve(50*giB, 15*giB, 0.20); got != 15*giB {
		t.Fatalf("small disk reserve = %d, want 15 GiB", got)
	}
	// 200 GiB disk * 0.20 = 40 GiB > 15 GiB floor -> 40 GiB.
	if got := restoretest.ComputeReserve(200*giB, 15*giB, 0.20); got != 40*giB {
		t.Fatalf("large disk reserve = %d, want 40 GiB", got)
	}
}

func TestEvaluatePreflight_SelectionOrderFiltersAndShortfall(t *testing.T) {
	cfg := config.ShippedDefaults("").RestoreTest
	peers := testkit.NewFakePeers()

	// Nodes:
	// - ws-proof: backup host, 100 GiB free on / (qualifies, lower priority than non-backup-host)
	// - qits-laptop: non-backup-host, 40 GiB free on /var/lib/docker (100 GiB size -> reserve 20 GiB, needed 22 GiB -> qualifies!)
	// - workstation: in maintenance -> filtered out
	// - offline-node: online=false -> filtered out
	// - sick-node: health != nil -> filtered out
	peers.Answer(nodescontrol.BackupPath, testkit.OkAnswer(`{
		"backupHost": {"nodeId":"id-ws","target":"ws-proof","url":"https://ws-proof.nodes.wohlben.eu/","path":"/srv/backup","state":"serving"},
		"restoreTestNodes": [
			{"nodeId":"id-ws","target":"ws-proof","online":true,"dockerReady":true},
			{"nodeId":"id-lap","target":"qits-laptop","online":true,"dockerReady":true},
			{"nodeId":"id-work","target":"workstation","online":true,"dockerReady":true},
			{"nodeId":"id-off","target":"offline-node","online":false,"dockerReady":true},
			{"nodeId":"id-sick","target":"sick-node","online":true,"dockerReady":true}
		]
	}`))
	peers.Answer(nodescontrol.NodesPath, testkit.OkAnswer(`[
		{"id":"id-ws","target":"ws-proof","maintenance":null,"health":null,"capabilities":{"docker":true}},
		{"id":"id-lap","target":"qits-laptop","maintenance":null,"health":null,"capabilities":{"docker":true}},
		{"id":"id-work","target":"workstation","maintenance":{"reason":"kernel upgrade"},"health":null,"capabilities":{"docker":true}},
		{"id":"id-off","target":"offline-node","maintenance":null,"health":null,"capabilities":{"docker":true}},
		{"id":"id-sick","target":"sick-node","maintenance":null,"health":{"reason":"disk full"},"capabilities":{"docker":true}}
	]`))
	peers.Answer(nodescontrol.ResourcesPath, testkit.OkAnswer(`[
		{"nodeId":"id-ws","target":"ws-proof","state":"current","fileSystems":[{"mountPoint":"/","sizeBytes":200000000000,"availableBytes":100000000000}]},
		{"nodeId":"id-lap","target":"qits-laptop","state":"current","fileSystems":[
			{"mountPoint":"/","sizeBytes":50000000000,"availableBytes":1000000000},
			{"mountPoint":"/var/lib/docker","sizeBytes":107374182400,"availableBytes":42949672960}
		]}
	]`))

	pf, err := restoretest.EvaluatePreflight(context.Background(), cfg, peers, nil, "")
	if err != nil {
		t.Fatalf("EvaluatePreflight: %v", err)
	}
	if pf.DiskShortfall || pf.OnlineEligibleCount != 2 || len(pf.Qualifying) != 2 {
		t.Fatalf("unexpected preflight: %+v", pf)
	}
	// Non-backup-host qits-laptop wins over backup host ws-proof even though ws-proof has more free bytes.
	if pf.SelectedNode != "qits-laptop" {
		t.Fatalf("SelectedNode = %q, want qits-laptop", pf.SelectedNode)
	}
	if pf.Qualifying[0].MountPoint != "/var/lib/docker" {
		t.Fatalf("expected longest-prefix mount /var/lib/docker, got %q", pf.Qualifying[0].MountPoint)
	}

	// Now make both nodes fall below reserve + scratch -> DiskShortfall = true!
	peers.Answer(nodescontrol.ResourcesPath, testkit.OkAnswer(`[
		{"nodeId":"id-ws","target":"ws-proof","state":"current","fileSystems":[{"mountPoint":"/","sizeBytes":107374182400,"availableBytes":10737418240}]},
		{"nodeId":"id-lap","target":"qits-laptop","state":"current","fileSystems":[{"mountPoint":"/","sizeBytes":107374182400,"availableBytes":5368709120}]}
	]`))
	pfShort, err := restoretest.EvaluatePreflight(context.Background(), cfg, peers, nil, "")
	if err != nil {
		t.Fatalf("EvaluatePreflight shortfall: %v", err)
	}
	if !pfShort.DiskShortfall || len(pfShort.Qualifying) != 0 || pfShort.SelectedNode != "" {
		t.Fatalf("expected disk shortfall, got %+v", pfShort)
	}
	msg := pfShort.ShortfallMessage()
	for _, needle := range []string{"required scratch", "ws-proof", "qits-laptop", "reserve", "shortfall"} {
		if !strings.Contains(msg, needle) {
			t.Errorf("ShortfallMessage missing %q: %s", needle, msg)
		}
	}
}

func TestRestoreTestProcess_PreflightShortfallFailsCleanlySetsGaugeAndStartsNoContainer(t *testing.T) {
	pool := testkit.OpenDB(t)
	bs := store.NewBackupStore(pool)
	ctx := context.Background()
	now := time.Date(2026, 12, 31, 10, 0, 0, 0, time.UTC)

	if err := bs.RecordSnapshot(ctx, store.InsertBackupSnapshotParams{
		SnapshotID:     "snap-db-1",
		RunID:          "00000000-0000-4000-8000-000000000001",
		ProjectSlug:    "qits",
		Component:      "qits-release",
		Kind:           backup.ItemKindDatabase,
		ItemName:       "qits_release",
		CreatedAt:      now.Add(-time.Hour),
		RetainUntil:    now.Add(7 * 24 * time.Hour),
		SizeBytes:      2 * giB,
		ExclusiveBytes: 2 * giB,
	}); err != nil {
		t.Fatalf("seed snapshot: %v", err)
	}

	peers := testkit.NewFakePeers()
	peers.Answer(nodescontrol.BackupPath, testkit.OkAnswer(`{
		"backupHost":{"nodeId":"id-ws","target":"ws-proof","url":"https://ws-proof.nodes.wohlben.eu/","path":"/srv/backup","state":"serving"},
		"restoreTestNodes":[{"nodeId":"id-lap","target":"qits-laptop","online":true,"dockerReady":true}]
	}`))
	peers.Answer(nodescontrol.NodesPath, testkit.OkAnswer(`[
		{"id":"id-lap","target":"qits-laptop","maintenance":null,"health":null,"capabilities":{"docker":true}}
	]`))
	// Only 5 GiB free on a 100 GiB disk -> well below reserve (20 GiB) + scratch (5 GiB).
	peers.Answer(nodescontrol.ResourcesPath, testkit.OkAnswer(`[
		{"nodeId":"id-lap","target":"qits-laptop","state":"current","fileSystems":[{"mountPoint":"/","sizeBytes":107374182400,"availableBytes":5368709120}]}
	]`))

	shortfall := &backupmetrics.ShortfallState{}
	runner := &countingNodeRunner{}
	proc := restoretest.New(config.ShippedDefaults("").RestoreTest, bs, runner)
	proc.Shortfall = shortfall
	proc.Now = func() time.Time { return now }

	rc := process.NewRunContext("00000000-0000-4000-8000-000000000010", false, peers)
	steps := proc.Steps()
	if steps[0].ID != restoretest.StepPreflightNode {
		t.Fatalf("first step = %q, want %q", steps[0].ID, restoretest.StepPreflightNode)
	}
	res := steps[0].Body(ctx, rc)
	if res.Status != process.StatusFailed || res.Error == nil || !strings.Contains(*res.Error, "shortfall") {
		t.Fatalf("expected preflight.node to fail with shortfall, got %+v", res)
	}
	if shortfall.Value() != 1 {
		t.Fatalf("shortfall gauge = %d, want 1", shortfall.Value())
	}
	// Verify downstream steps depend on preflight.node so executor skips them without starting containers.
	for _, s := range steps[1:] {
		hasDep := false
		for _, dep := range s.DependsOn {
			if dep == restoretest.StepPreflightNode {
				hasDep = true
			}
		}
		if !hasDep {
			t.Errorf("step %s does not depend on %s", s.ID, restoretest.StepPreflightNode)
		}
	}
	if runner.checkCalls != 0 || runner.dbCalls != 0 || runner.filesCalls != 0 {
		t.Fatalf("no container should start on shortfall, got calls: %+v", runner)
	}

	// Now free up disk -> preflight succeeds, gauge clears back to 0, and node-based runner executes!
	peers.Answer(nodescontrol.ResourcesPath, testkit.OkAnswer(`[
		{"nodeId":"id-lap","target":"qits-laptop","state":"current","fileSystems":[{"mountPoint":"/","sizeBytes":107374182400,"availableBytes":53687091200}]}
	]`))
	rc2 := process.NewRunContext("00000000-0000-4000-8000-000000000011", false, peers)
	for _, s := range steps {
		r := s.Body(ctx, rc2)
		if r.Answer != nil {
			rc2.Record(s.ID, r.Answer.RawJSON, r.Answer.Body)
		}
		if r.Status != process.StatusSucceeded && r.Status != process.StatusSkipped {
			t.Fatalf("step %s = %s (err=%v)", s.ID, r.Status, r.Error)
		}
	}
	if shortfall.Value() != 0 {
		t.Fatalf("shortfall gauge = %d, want 0 after recovery", shortfall.Value())
	}
	if runner.checkCalls != 1 || runner.dbCalls != 1 || runner.lastNode != "qits-laptop" {
		t.Fatalf("expected on-node execution on qits-laptop, got %+v", runner)
	}
}

type countingNodeRunner struct {
	testkit.FakeBackupRunner
	checkCalls int
	dbCalls    int
	filesCalls int
	lastNode   string
}

func (c *countingNodeRunner) CheckRepositoryOnNode(_ context.Context, node string) (string, error) {
	c.checkCalls++
	c.lastNode = node
	return "no errors were found", nil
}

func (c *countingNodeRunner) RestoreDatabasesTestOnNode(_ context.Context, node string, reqs []backup.RestoreDBRequest) ([]backup.RestoreDBTestOutcome, error) {
	c.dbCalls++
	c.lastNode = node
	out := make([]backup.RestoreDBTestOutcome, 0, len(reqs))
	for _, r := range reqs {
		out = append(out, backup.RestoreDBTestOutcome{
			ProjectSlug:         r.ProjectSlug,
			Component:           r.Component,
			Database:            r.Database,
			SnapshotID:          r.SnapshotID,
			VerifiedTables:      5,
			ExcludedTablesEmpty: true,
			Detail:              "restored 5 tables into rt_1",
		})
	}
	return out, nil
}

func (c *countingNodeRunner) RestoreFilesTestOnNode(_ context.Context, node string, reqs []backup.RestoreFilesRequest) ([]backup.RestoreFilesTestOutcome, error) {
	c.filesCalls++
	c.lastNode = node
	out := make([]backup.RestoreFilesTestOutcome, 0, len(reqs))
	for _, r := range reqs {
		out = append(out, backup.RestoreFilesTestOutcome{
			ProjectSlug:   r.ProjectSlug,
			Component:     r.Component,
			DirName:       r.DirName,
			SnapshotID:    r.SnapshotID,
			RestoredFiles: 10,
			VerifiedRepos: 2,
			Detail:        "ok",
		})
	}
	return out, nil
}
