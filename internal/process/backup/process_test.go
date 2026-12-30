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
		if res.Status != process.StatusSucceeded {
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
