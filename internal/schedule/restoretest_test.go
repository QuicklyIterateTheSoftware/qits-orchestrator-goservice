package schedule_test

import (
	"context"
	"testing"
	"time"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/backupmetrics"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/nodescontrol"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/backup"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/restoretest"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/schedule"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/store"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/testkit"
)

type fakeRunState struct {
	active    map[string]*store.OpRun
	finished  map[string]*store.OpRun
	succeeded map[string]*store.OpRun
}

func (f *fakeRunState) ActiveRun(_ context.Context, kind string) (*store.OpRun, error) {
	return f.active[kind], nil
}

func (f *fakeRunState) LatestFinishedNonDryRun(_ context.Context, kind string) (*store.OpRun, error) {
	return f.finished[kind], nil
}

func (f *fakeRunState) LatestSucceededNonDryRun(_ context.Context, kind string) (*store.OpRun, error) {
	return f.succeeded[kind], nil
}

type fakeSizeReader struct {
	items     []store.BackupItem
	snapshots []store.BackupSnapshot
}

func (f *fakeSizeReader) ListAllItems(context.Context) ([]store.BackupItem, error) {
	return f.items, nil
}

func (f *fakeSizeReader) ListActiveSnapshots(context.Context) ([]store.BackupSnapshot, error) {
	return f.snapshots, nil
}

func newTestRestoreScheduler(t *testing.T, now time.Time) (*schedule.RestoreTestScheduler, *fakeRunState, *fakeSizeReader, *testkit.FakePeers, *fakeStarter, *backupmetrics.ShortfallState, *string) {
	t.Helper()
	runs := &fakeRunState{
		active:    map[string]*store.OpRun{},
		finished:  map[string]*store.OpRun{},
		succeeded: map[string]*store.OpRun{},
	}
	sizes := &fakeSizeReader{
		snapshots: []store.BackupSnapshot{
			{ProjectSlug: "qits", Component: "qits-release", Kind: backup.ItemKindDatabase, ItemName: "qits_release", SizeBytes: 1 << 30},
		},
	}
	peers := testkit.NewFakePeers()
	peers.Answer(nodescontrol.BackupPath, testkit.OkAnswer(`{
		"backupHost":{"nodeId":"id-ws","target":"ws-proof","url":"https://ws-proof.nodes.wohlben.eu/","path":"/srv/backup","state":"serving"},
		"restoreTestNodes":[
			{"nodeId":"id-ws","target":"ws-proof","online":true,"dockerReady":true},
			{"nodeId":"id-lap","target":"qits-laptop","online":true,"dockerReady":true}
		]
	}`))
	peers.Answer(nodescontrol.NodesPath, testkit.OkAnswer(`[
		{"id":"id-ws","target":"ws-proof","maintenance":null,"health":null,"capabilities":{"docker":true}},
		{"id":"id-lap","target":"qits-laptop","maintenance":null,"health":null,"capabilities":{"docker":true}}
	]`))
	peers.Answer(nodescontrol.ResourcesPath, testkit.OkAnswer(`[
		{"nodeId":"id-ws","target":"ws-proof","state":"current","fileSystems":[{"mountPoint":"/","sizeBytes":200000000000,"availableBytes":120000000000}]},
		{"nodeId":"id-lap","target":"qits-laptop","state":"current","fileSystems":[{"mountPoint":"/","sizeBytes":200000000000,"availableBytes":80000000000}]}
	]`))
	peers.Answer(schedule.ReleaseLiveStepsPath, testkit.OkAnswer(`{"steps":[]}`))
	peers.Answer(schedule.ReleasePlacementNodesPath, testkit.OkAnswer(`{"nodes":[{"name":"ws-proof"}]}`))

	starter := &fakeStarter{}
	shortfall := &backupmetrics.ShortfallState{}
	var nominated string
	sched := &schedule.RestoreTestScheduler{
		Config:       config.ShippedDefaults("").RestoreTest,
		Runs:         runs,
		Backups:      sizes,
		Peers:        peers,
		Starter:      starter,
		NominateNode: func(n string) { nominated = n },
		Shortfall:    shortfall,
		Now:          func() time.Time { return now },
	}
	return sched, runs, sizes, peers, starter, shortfall, &nominated
}

func TestRestoreTestScheduler_WindowEarlyIdleAndFirstRun(t *testing.T) {
	now := time.Date(2026, 12, 31, 10, 0, 0, 0, time.UTC)

	// 1. Never run before with 0 snapshots -> idle, no peer calls.
	sched, runs, sizes, peers, starter, _, nominated := newTestRestoreScheduler(t, now)
	sizes.snapshots = nil
	out := sched.Tick(context.Background())
	if out.Started || out.Reason != "no-snapshots" || peers.CallsTo(nodescontrol.BackupPath) != 0 {
		t.Fatalf("expected no-snapshots idle, got %+v (calls=%d)", out, peers.CallsTo(nodescontrol.BackupPath))
	}

	// 2. Never run before once a snapshot exists -> starts immediately on non-backup-host qits-laptop.
	sizes.snapshots = []store.BackupSnapshot{{ProjectSlug: "qits", Component: "qits-release", Kind: backup.ItemKindDatabase, ItemName: "qits_release", SizeBytes: 1 << 30}}
	out = sched.Tick(context.Background())
	if !out.Started || out.SelectedNode != "qits-laptop" || *nominated != "qits-laptop" || starter.starts != 1 {
		t.Fatalf("expected initial start on qits-laptop, got %+v nominated=%q starts=%d", out, *nominated, starter.starts)
	}

	// 3. Before interval - grace (day 26 of 30±3 -> window opens at day 27) -> idle, no peer calls.
	day26 := now.Add(-26 * 24 * time.Hour)
	runs.succeeded[restoretest.Kind] = &store.OpRun{Status: string(process.StatusSucceeded), StartedAt: day26, FinishedAt: &day26}
	peersBefore := peers.CallsTo(nodescontrol.BackupPath)
	out = sched.Tick(context.Background())
	if out.Started || out.Reason != "before-window" || peers.CallsTo(nodescontrol.BackupPath) != peersBefore {
		t.Fatalf("expected before-window idle at day 26, got %+v", out)
	}

	// 4. Inside early grace window (day 27.5 >= 27d) with idle node -> runs opportunistically!
	day27Half := now.Add(-(27*24 + 12) * time.Hour)
	runs.succeeded[restoretest.Kind] = &store.OpRun{Status: string(process.StatusSucceeded), StartedAt: day27Half, FinishedAt: &day27Half}
	out = sched.Tick(context.Background())
	if !out.Started || out.SelectedNode != "qits-laptop" || starter.starts != 2 {
		t.Fatalf("expected early-window start at day 27.5, got %+v starts=%d", out, starter.starts)
	}
}

func TestRestoreTestScheduler_ActiveRunsAndFailureBackoff(t *testing.T) {
	now := time.Date(2026, 12, 31, 10, 0, 0, 0, time.UTC)
	sched, runs, _, _, starter, _, _ := newTestRestoreScheduler(t, now)

	// Active backup run -> postpone.
	runs.active[backup.Kind] = &store.OpRun{ID: "backup-1", Status: string(process.StatusRunning)}
	if out := sched.Tick(context.Background()); out.Started || out.Reason != "backup-running" {
		t.Fatalf("expected backup-running skip, got %+v", out)
	}
	delete(runs.active, backup.Kind)

	// Active restore-test run -> postpone.
	runs.active[restoretest.Kind] = &store.OpRun{ID: "rt-1", Status: string(process.StatusRunning)}
	if out := sched.Tick(context.Background()); out.Started || out.Reason != "restore-test-running" {
		t.Fatalf("expected restore-test-running skip, got %+v", out)
	}
	delete(runs.active, restoretest.Kind)

	// Failed 5h ago -> inside 6h backoff -> postpone.
	failed5h := now.Add(-5 * time.Hour)
	runs.finished[restoretest.Kind] = &store.OpRun{ID: "rt-fail", Status: string(process.StatusFailed), StartedAt: failed5h, FinishedAt: &failed5h}
	if out := sched.Tick(context.Background()); out.Started || out.Reason != "failure-backoff" {
		t.Fatalf("expected failure-backoff at 5h, got %+v", out)
	}

	// Failed 7h ago -> past 6h backoff -> allowed to retry!
	failed7h := now.Add(-7 * time.Hour)
	runs.finished[restoretest.Kind] = &store.OpRun{ID: "rt-fail", Status: string(process.StatusFailed), StartedAt: failed7h, FinishedAt: &failed7h}
	if out := sched.Tick(context.Background()); !out.Started || starter.starts != 1 {
		t.Fatalf("expected retry after 6h backoff, got %+v starts=%d", out, starter.starts)
	}
}

func TestRestoreTestScheduler_DiskShortfallAndOfflinePostponeWithoutFailing(t *testing.T) {
	now := time.Date(2026, 12, 31, 10, 0, 0, 0, time.UTC)
	sched, _, _, peers, starter, shortfall, _ := newTestRestoreScheduler(t, now)

	// 1. All nodes offline -> postpone cleanly, shortfall gauge stays 0.
	peers.Answer(nodescontrol.BackupPath, testkit.OkAnswer(`{
		"backupHost":{"nodeId":"id-ws","target":"ws-proof","url":"https://ws-proof.nodes.wohlben.eu/","path":"/srv/backup","state":"serving"},
		"restoreTestNodes":[{"nodeId":"id-lap","target":"qits-laptop","online":false,"dockerReady":true}]
	}`))
	out := sched.Tick(context.Background())
	if out.Started || out.Reason != "no-eligible-nodes" || shortfall.Value() != 0 || starter.starts != 0 {
		t.Fatalf("offline nodes = %+v shortfall=%d starts=%d", out, shortfall.Value(), starter.starts)
	}

	// 2. Node online but insufficient disk -> shortfall gauge = 1, postpones WITHOUT starting any run.
	peers.Answer(nodescontrol.BackupPath, testkit.OkAnswer(`{
		"backupHost":{"nodeId":"id-ws","target":"ws-proof","url":"https://ws-proof.nodes.wohlben.eu/","path":"/srv/backup","state":"serving"},
		"restoreTestNodes":[{"nodeId":"id-lap","target":"qits-laptop","online":true,"dockerReady":true}]
	}`))
	peers.Answer(nodescontrol.ResourcesPath, testkit.OkAnswer(`[
		{"nodeId":"id-lap","target":"qits-laptop","state":"current","fileSystems":[{"mountPoint":"/","sizeBytes":107374182400,"availableBytes":5368709120}]}
	]`))
	out = sched.Tick(context.Background())
	if out.Started || out.Reason != "disk-shortfall" || shortfall.Value() != 1 || starter.starts != 0 {
		t.Fatalf("disk shortfall = %+v shortfall=%d starts=%d", out, shortfall.Value(), starter.starts)
	}

	// 3. Disk frees up -> shortfall gauge clears to 0 and run starts!
	peers.Answer(nodescontrol.ResourcesPath, testkit.OkAnswer(`[
		{"nodeId":"id-lap","target":"qits-laptop","state":"current","fileSystems":[{"mountPoint":"/","sizeBytes":107374182400,"availableBytes":60000000000}]}
	]`))
	out = sched.Tick(context.Background())
	if !out.Started || shortfall.Value() != 0 || starter.starts != 1 {
		t.Fatalf("disk recovery = %+v shortfall=%d starts=%d", out, shortfall.Value(), starter.starts)
	}
}

func TestRestoreTestScheduler_ReleaseStepBusyDetectionAndFailClosed(t *testing.T) {
	now := time.Date(2026, 12, 31, 10, 0, 0, 0, time.UTC)
	sched, _, _, peers, starter, _, nominated := newTestRestoreScheduler(t, now)

	// 1. Live step on qits-laptop makes qits-laptop busy -> falls back to idle ws-proof.
	peers.Answer(schedule.ReleaseLiveStepsPath, testkit.OkAnswer(`{"steps":[
		{"id":1,"state":"RUNNING","targetName":"qits-laptop","queue":{"group":"RUNNING"}}
	]}`))
	out := sched.Tick(context.Background())
	if !out.Started || out.SelectedNode != "ws-proof" || *nominated != "ws-proof" {
		t.Fatalf("expected fallback to idle ws-proof, got %+v", out)
	}

	// 2. Live step on qits-laptop AND unassigned NEXT step while ws-proof is a placement node -> both busy -> postpone!
	peers.Answer(schedule.ReleaseLiveStepsPath, testkit.OkAnswer(`{"steps":[
		{"id":1,"state":"RUNNING","targetName":"qits-laptop","queue":{"group":"RUNNING"}},
		{"id":2,"state":"QUEUED","targetName":null,"queue":{"group":"NEXT"}}
	]}`))
	peers.Answer(schedule.ReleasePlacementNodesPath, testkit.OkAnswer(`{"nodes":[{"name":"ws-proof"}]}`))
	out = sched.Tick(context.Background())
	if out.Started || out.Reason != "all-nodes-busy" {
		t.Fatalf("expected all-nodes-busy with unassigned NEXT step on placement node, got %+v", out)
	}

	// 3. Unassigned WAITING step (not NEXT) does NOT mark placement node ws-proof busy!
	peers.Answer(schedule.ReleaseLiveStepsPath, testkit.OkAnswer(`{"steps":[
		{"id":1,"state":"RUNNING","targetName":"qits-laptop","queue":{"group":"RUNNING"}},
		{"id":2,"state":"QUEUED","targetName":null,"queue":{"group":"WAITING"}}
	]}`))
	out = sched.Tick(context.Background())
	if !out.Started || out.SelectedNode != "ws-proof" {
		t.Fatalf("expected WAITING unassigned step not to block ws-proof, got %+v", out)
	}

	// 4. qits-release unreachable -> fail-closed and postpone!
	peers.Answer(schedule.ReleaseLiveStepsPath, testkit.ScriptedAnswer{Error: "connection refused"})
	startsBefore := starter.starts
	out = sched.Tick(context.Background())
	if out.Started || out.Reason != "release-unavailable" || starter.starts != startsBefore {
		t.Fatalf("expected fail-closed on release-unavailable, got %+v", out)
	}
}
