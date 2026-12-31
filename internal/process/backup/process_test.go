package backup_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/backup"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/testkit"
)

func TestMain(m *testing.M) { testkit.Main(m) }

const samplePlanJSON = `{
  "generatedAt": "2026-12-30T02:00:00Z",
  "components": [
    {
      "projectSlug": "qits",
      "component": "qits-release",
      "repositoryName": "qits-release-service",
      "applicationName": "qits-release",
      "environmentName": "platform",
      "version": "2026.1230.10000",
      "commitSha": "abc123",
      "backedUp": true,
      "source": "declared",
      "nothingToBackUp": false,
      "latestReleaseDiffers": false,
      "databases": [
        {
          "resourceName": "db",
          "database": "qits_release",
          "backedUp": true,
          "copies": {"daily": 7, "weekly": 4},
          "source": "declared",
          "excludedTables": [
            {"schema": "public", "table": "release_step_log", "reason": "ephemeral step logs"}
          ]
        }
      ],
      "directories": []
    }
  ]
}`

const sampleGrantJSON = `{
  "grantId": "grant-123",
  "environmentName": "platform",
  "host": "platform-qits-oci-postgresql-private",
  "port": 5432,
  "roleName": "qits_backup_grant123",
  "password": "super-secret-ephemeral-password",
  "expiresAt": "2026-12-30T03:00:00Z",
  "databases": [
    {
      "database": "qits_release",
      "sizeBytes": 1048576,
      "excludedTables": [
        {"schema": "public", "table": "release_step_log", "sizeBytes": 65536}
      ]
    }
  ]
}`

func TestBackupProcess_FullRunRedactsPasswordAndRevokesGrant(t *testing.T) {
	peers := testkit.NewFakePeers()
	peers.Answer(backup.PlanPath, testkit.OkAnswer(samplePlanJSON))
	peers.Answer(backup.DatabaseAccessPath, testkit.StatusAnswer(201, sampleGrantJSON))
	peers.Answer(backup.DeleteDatabaseAccessPath("grant-123", "platform"), testkit.StatusAnswer(204, ""))

	runner := &testkit.FakeBackupRunner{}
	proc := backup.New(config.ShippedDefaults("").Backup, nil, runner)
	rc := process.NewRunContext("00000000-0000-4000-8000-000000000001", false, peers)

	ctx := context.Background()
	for _, step := range proc.Steps() {
		res := step.Body(ctx, rc)
		if res.Status != process.StatusSucceeded && res.Status != process.StatusSkipped {
			t.Fatalf("step %s = %s (err=%v)", step.ID, res.Status, res.Error)
		}
		if res.Answer != nil {
			rc.Record(step.ID, res.Answer.RawJSON, res.Answer.Body)
		}
		if step.ID == backup.StepDBAccess && res.Answer != nil && res.Answer.Body != nil {
			if strings.Contains(*res.Answer.Body, "super-secret-ephemeral-password") {
				t.Fatalf("db.access leaked raw password into step response body")
			}
		}
	}

	if len(runner.Snapshots) != 1 {
		t.Fatalf("snapshots = %d, want 1", len(runner.Snapshots))
	}
	if peers.CallsTo(backup.DeleteDatabaseAccessPath("grant-123", "platform")) != 1 {
		t.Fatalf("expected grant revocation DELETE call")
	}
}

type failingDumpRunner struct {
	testkit.FakeBackupRunner
}

func (f *failingDumpRunner) DumpDatabase(context.Context, backup.DumpRequest) (backup.DumpResult, error) {
	return backup.DumpResult{}, errors.New("pg_dump failed")
}

func TestBackupProcess_RevokesGrantEvenWhenDumpFails(t *testing.T) {
	peers := testkit.NewFakePeers()
	peers.Answer(backup.PlanPath, testkit.OkAnswer(samplePlanJSON))
	peers.Answer(backup.DatabaseAccessPath, testkit.StatusAnswer(201, sampleGrantJSON))
	peers.Answer(backup.DeleteDatabaseAccessPath("grant-123", "platform"), testkit.StatusAnswer(204, ""))

	proc := backup.New(config.ShippedDefaults("").Backup, nil, &failingDumpRunner{})
	rc := process.NewRunContext("00000000-0000-4000-8000-000000000002", false, peers)

	ctx := context.Background()
	steps := make(map[string]process.StepDefinition)
	for _, s := range proc.Steps() {
		steps[s.ID] = s
	}

	// Verify db.revoke only depends on plan (not db.dump), so executor always runs it.
	for _, dep := range steps[backup.StepDBRevoke].DependsOn {
		if dep == backup.StepDBDump {
			t.Fatalf("db.revoke must not depend on db.dump")
		}
	}

	resPlan := steps[backup.StepPlan].Body(ctx, rc)
	rc.Record(backup.StepPlan, resPlan.Answer.RawJSON, resPlan.Answer.Body)
	resAcc := steps[backup.StepDBAccess].Body(ctx, rc)
	rc.Record(backup.StepDBAccess, resAcc.Answer.RawJSON, resAcc.Answer.Body)
	resDump := steps[backup.StepDBDump].Body(ctx, rc)
	if resDump.Status != process.StatusFailed {
		t.Fatalf("db.dump status = %s, want FAILED", resDump.Status)
	}
	resRevoke := steps[backup.StepDBRevoke].Body(ctx, rc)
	if resRevoke.Status != process.StatusSucceeded {
		t.Fatalf("db.revoke status = %s, want SUCCEEDED", resRevoke.Status)
	}
	if peers.CallsTo(backup.DeleteDatabaseAccessPath("grant-123", "platform")) != 1 {
		t.Fatalf("expected grant revocation DELETE call after dump failure")
	}
}

func TestBackupProcess_DryRunDoesNotWriteSnapshots(t *testing.T) {
	peers := testkit.NewFakePeers()
	peers.Answer(backup.PlanPath, testkit.OkAnswer(samplePlanJSON))
	peers.Answer(backup.DatabaseAccessPath, testkit.StatusAnswer(201, sampleGrantJSON))
	peers.Answer(backup.DeleteDatabaseAccessPath("grant-123", "platform"), testkit.StatusAnswer(204, ""))

	runner := &testkit.FakeBackupRunner{}
	proc := backup.New(config.ShippedDefaults("").Backup, nil, runner)
	rc := process.NewRunContext("00000000-0000-4000-8000-000000000003", true, peers)

	ctx := context.Background()
	for _, step := range proc.Steps() {
		res := step.Body(ctx, rc)
		if res.Status != process.StatusSucceeded && res.Status != process.StatusSkipped {
			t.Fatalf("dry-run step %s = %s (err=%v)", step.ID, res.Status, res.Error)
		}
		if res.Answer != nil {
			rc.Record(step.ID, res.Answer.RawJSON, res.Answer.Body)
		}
	}
	if len(runner.Snapshots) != 0 {
		t.Fatalf("dry-run wrote %d snapshots, want 0", len(runner.Snapshots))
	}
}

const sampleFilesAndGithostPlanJSON = `{
  "generatedAt": "2026-12-30T02:00:00Z",
  "components": [
    {
      "projectSlug": "qits",
      "component": "qits-photos",
      "repositoryName": "qits-photos-service",
      "applicationName": "qits-photos",
      "environmentName": "platform",
      "version": "2026.1230.10000",
      "commitSha": "abc123",
      "backedUp": true,
      "source": "declared",
      "nothingToBackUp": false,
      "latestReleaseDiffers": false,
      "databases": [],
      "directories": [
        {
          "name": "originals",
          "containerPath": "/data/originals",
          "hostPath": "/srv/qits/qits-photos/originals",
          "node": "node-1",
          "backedUp": true,
          "copies": {"daily": 7, "monthly": 12},
          "source": "declared"
        },
        {
          "name": "exports",
          "containerPath": "/data/exports",
          "hostPath": "/srv/qits/qits-photos/exports",
          "node": "node-1",
          "backedUp": true,
          "copies": {"daily": 2},
          "source": "declared"
        },
        {
          "name": "thumbnails",
          "containerPath": "/data/thumbnails",
          "hostPath": "/srv/qits/qits-photos/thumbnails",
          "node": "node-1",
          "backedUp": false,
          "source": "declared",
          "reason": "rebuilt from originals"
        }
      ]
    },
    {
      "projectSlug": "qits",
      "component": "qits-githost",
      "repositoryName": "qits-githost-goservice",
      "applicationName": "qits-githost",
      "environmentName": "platform",
      "version": "2026.1230.19000",
      "commitSha": "def456",
      "backedUp": true,
      "source": "default",
      "nothingToBackUp": false,
      "latestReleaseDiffers": false,
      "databases": [],
      "directories": [
        {
          "name": "repos",
          "containerPath": "/repos",
          "hostPath": "/srv/qits/qits-githost/repos",
          "node": "node-1",
          "backedUp": true,
          "copies": {"daily": 7, "weekly": 4},
          "source": "default"
        }
      ]
    }
  ]
}`

const sampleRepackPauseLeaseJSON = `{
  "leaseId": "00000000-0000-4000-8000-000000000099",
  "acquiredAt": "2026-12-30T02:00:00Z",
  "expiresAt": "2026-12-30T02:10:00Z",
  "ttlSeconds": 600,
  "reason": "backup"
}`

func TestBackupProcess_PerDirectorySnapshotsAndGithostRepackPause(t *testing.T) {
	peers := testkit.NewFakePeers()
	peers.Answer(backup.PlanPath, testkit.OkAnswer(sampleFilesAndGithostPlanJSON))
	peers.Answer(backup.RepackPausePath, testkit.StatusAnswer(201, sampleRepackPauseLeaseJSON))
	peers.Answer(backup.ReleaseRepackPausePath("00000000-0000-4000-8000-000000000099"), testkit.StatusAnswer(204, ""))

	runner := &testkit.FakeBackupRunner{}
	proc := backup.New(config.ShippedDefaults("").Backup, nil, runner)
	runID := "00000000-0000-4000-8000-000000000042"
	rc := process.NewRunContext(runID, false, peers)

	ctx := context.Background()
	for _, step := range proc.Steps() {
		res := step.Body(ctx, rc)
		if res.Status != process.StatusSucceeded && res.Status != process.StatusSkipped {
			t.Fatalf("step %s = %s (err=%v)", step.ID, res.Status, res.Error)
		}
		if res.Answer != nil {
			rc.Record(step.ID, res.Answer.RawJSON, res.Answer.Body)
		}
	}

	// 3 backed-up directories: originals, exports (both on qits-photos with distinct policies), and repos (qits-githost).
	// thumbnails (backedUp: false) must be skipped.
	if len(runner.Snapshots) != 3 {
		t.Fatalf("snapshots = %d, want 3 (%+v)", len(runner.Snapshots), runner.Snapshots)
	}
	byItem := make(map[string]backup.SnapshotRecord)
	for _, s := range runner.Snapshots {
		if s.RunID != runID {
			t.Fatalf("snapshot %s runID = %q, want %q", s.ID, s.RunID, runID)
		}
		if s.Kind != backup.ItemKindDirectory {
			t.Fatalf("snapshot %s kind = %q, want directory", s.ID, s.Kind)
		}
		byItem[s.Component+"/"+s.ItemName] = s
	}
	if byItem["qits-photos/originals"].Policy.Tag() != "d7-w0-m12-y0" {
		t.Fatalf("originals policy = %s, want d7-w0-m12-y0", byItem["qits-photos/originals"].Policy.Tag())
	}
	if byItem["qits-photos/exports"].Policy.Tag() != "d2-w0-m0-y0" {
		t.Fatalf("exports policy = %s, want d2-w0-m0-y0", byItem["qits-photos/exports"].Policy.Tag())
	}
	if _, ok := byItem["qits-githost/repos"]; !ok {
		t.Fatalf("missing qits-githost/repos snapshot")
	}

	// Verify repack-pause lease was acquired and released.
	if peers.CallsTo(backup.RepackPausePath) != 1 {
		t.Fatalf("acquire repack-pause calls = %d, want 1", peers.CallsTo(backup.RepackPausePath))
	}
	if peers.CallsTo(backup.ReleaseRepackPausePath("00000000-0000-4000-8000-000000000099")) != 1 {
		t.Fatalf("release repack-pause calls = %d, want 1", peers.CallsTo(backup.ReleaseRepackPausePath("00000000-0000-4000-8000-000000000099")))
	}
}

type failingDirRunner struct {
	testkit.FakeBackupRunner
}

func (f *failingDirRunner) BackupDirectory(context.Context, backup.BackupDirectoryRequest) (backup.BackupDirectoryResult, error) {
	return backup.BackupDirectoryResult{}, errors.New("restic backup failed")
}

func TestBackupProcess_ReleasesGithostRepackPauseEvenWhenSnapshotFails(t *testing.T) {
	peers := testkit.NewFakePeers()
	peers.Answer(backup.PlanPath, testkit.OkAnswer(sampleFilesAndGithostPlanJSON))
	peers.Answer(backup.RepackPausePath, testkit.StatusAnswer(201, sampleRepackPauseLeaseJSON))
	peers.Answer(backup.ReleaseRepackPausePath("00000000-0000-4000-8000-000000000099"), testkit.StatusAnswer(204, ""))

	proc := backup.New(config.ShippedDefaults("").Backup, nil, &failingDirRunner{})
	rc := process.NewRunContext("00000000-0000-4000-8000-000000000043", false, peers)

	steps := make(map[string]process.StepDefinition)
	for _, s := range proc.Steps() {
		steps[s.ID] = s
	}
	ctx := context.Background()
	resPlan := steps[backup.StepPlan].Body(ctx, rc)
	rc.Record(backup.StepPlan, resPlan.Answer.RawJSON, resPlan.Answer.Body)

	resFiles := steps[backup.StepFilesBackup].Body(ctx, rc)
	if resFiles.Status != process.StatusFailed {
		t.Fatalf("files.backup status = %s, want FAILED", resFiles.Status)
	}
	if peers.CallsTo(backup.ReleaseRepackPausePath("00000000-0000-4000-8000-000000000099")) != 1 {
		t.Fatalf("expected repack-pause release even when directory backup fails")
	}
}

func TestBackupProcess_DumpDatabaseRecordsDeduplicatedDataAdded(t *testing.T) {
	env := testkit.Start(t)
	peers := testkit.NewFakePeers()
	peers.Answer(backup.PlanPath, testkit.OkAnswer(samplePlanJSON))
	peers.Answer(backup.DatabaseAccessPath, testkit.StatusAnswer(201, sampleGrantJSON))
	peers.Answer(backup.DeleteDatabaseAccessPath("grant-123", "platform"), testkit.StatusAnswer(204, ""))

	runner := &testkit.FakeBackupRunner{DumpDataAdded: 512}
	proc := backup.New(config.ShippedDefaults("").Backup, env.BackupStore, runner)
	rc := process.NewRunContext("00000000-0000-4000-8000-000000000055", false, peers)

	ctx := context.Background()
	for _, step := range proc.Steps() {
		res := step.Body(ctx, rc)
		if res.Status != process.StatusSucceeded && res.Status != process.StatusSkipped {
			t.Fatalf("step %s = %s (err=%v)", step.ID, res.Status, res.Error)
		}
		if res.Answer != nil {
			rc.Record(step.ID, res.Answer.RawJSON, res.Answer.Body)
		}
	}
	snaps, err := env.BackupStore.ListActiveSnapshotsByComponent(ctx, "qits", "qits-release", 10)
	if err != nil || len(snaps) != 1 {
		t.Fatalf("snapshots = %+v err=%v", snaps, err)
	}
	if snaps[0].SizeBytes != 4096 || snaps[0].ExclusiveBytes != 512 {
		t.Fatalf("snapshot sizes = (size=%d exclusive=%d), want (4096, 512)", snaps[0].SizeBytes, snaps[0].ExclusiveBytes)
	}
}
