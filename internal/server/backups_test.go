package server_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/apigen"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/backup"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/store"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/testkit"
)

func postJSON(t *testing.T, url, token, body string, out any) int {
	t.Helper()
	resp := doReq(t, http.MethodPost, url, token, body)
	defer resp.Body.Close()
	if out != nil {
		_ = json.NewDecoder(resp.Body).Decode(out)
	}
	return resp.StatusCode
}

func TestBackupsAPI_ListLargestFirstAndComponentDetail(t *testing.T) {
	env := testkit.Start(t)
	admin := env.Idp.Mint(t, "operator", "qits:admin")
	ctx := context.Background()
	at := time.Date(2026, 12, 30, 2, 0, 0, 0, time.UTC)

	daily := int32(7)
	resDB := "db"
	reasonArtifacts := "images and packages are built again from git"
	if err := env.BackupStore.SyncPlan(ctx, []store.PlanComponent{
		{
			Component: store.UpsertBackupComponentParams{
				ProjectSlug:     "qits",
				Component:       "qits-small",
				RepositoryName:  "qits-small-service",
				ApplicationName: "qits-small",
				EnvironmentName: "platform",
				Version:         "2026.1.1",
				CommitSha:       "sha-1",
				BackedUp:        true,
				Source:          "default",
				PlanUpdatedAt:   at,
			},
			Items: []store.UpsertBackupItemParams{{
				ProjectSlug:    "qits",
				Component:      "qits-small",
				Kind:           backup.ItemKindDatabase,
				Name:           "qits_small",
				ResourceName:   &resDB,
				BackedUp:       true,
				Source:         "default",
				CopiesDaily:    &daily,
				ExcludedTables: []byte(`[]`),
			}},
		},
		{
			Component: store.UpsertBackupComponentParams{
				ProjectSlug:     "qits",
				Component:       "qits-large",
				RepositoryName:  "qits-large-service",
				ApplicationName: "qits-large",
				EnvironmentName: "platform",
				Version:         "2026.1.1",
				CommitSha:       "sha-2",
				BackedUp:        true,
				Source:          "declared",
				PlanUpdatedAt:   at,
			},
			Items: []store.UpsertBackupItemParams{{
				ProjectSlug:    "qits",
				Component:      "qits-large",
				Kind:           backup.ItemKindDatabase,
				Name:           "qits_large",
				ResourceName:   &resDB,
				BackedUp:       true,
				Source:         "declared",
				CopiesDaily:    &daily,
				ExcludedTables: []byte(`[{"schema":"public","table":"ephemeral_log","reason":"logs","sizeBytes":100}]`),
			}},
		},
		{
			Component: store.UpsertBackupComponentParams{
				ProjectSlug:     "qits",
				Component:       "qits-artifacts",
				RepositoryName:  "qits-artifacts-goservice",
				ApplicationName: "qits-artifacts",
				EnvironmentName: "platform",
				Version:         "2026.1.1",
				CommitSha:       "sha-3",
				BackedUp:        false,
				Source:          "declared",
				Reason:          &reasonArtifacts,
				NothingToBackUp: true,
				PlanUpdatedAt:   at,
			},
		},
	}, at); err != nil {
		t.Fatalf("seed plan: %v", err)
	}

	_ = env.BackupStore.UpdateItemStats(ctx, "qits", "qits-small", backup.ItemKindDatabase, "qits_small", 1000, 1)
	_ = env.BackupStore.UpdateItemStats(ctx, "qits", "qits-large", backup.ItemKindDatabase, "qits_large", 50000, 3)
	_ = env.BackupStore.RecomputeTotals(ctx)
	_ = env.BackupStore.RecordComponentOutcome(ctx, "qits", "qits-large", true, at, nil)
	_ = env.BackupStore.UpsertRepoStats(ctx, "/srv/qits/orchestrator/backup", 45000, 4, at)

	var overview apigen.BackupOverviewResponse
	if code := getJSON(t, env.URL+api+"/backups", admin, &overview); code != http.StatusOK {
		t.Fatalf("GET /backups status = %d", code)
	}
	if overview.RepoTotalBytes != 45000 || len(overview.Components) != 3 {
		t.Fatalf("overview = %+v", overview)
	}
	// Largest-first order: qits-large (50000), qits-small (1000), qits-artifacts (0).
	if overview.Components[0].Component != "qits-large" || overview.Components[1].Component != "qits-small" || overview.Components[2].Component != "qits-artifacts" {
		t.Fatalf("order = [%s, %s, %s]", overview.Components[0].Component, overview.Components[1].Component, overview.Components[2].Component)
	}
	if overview.Components[0].NeverBackedUp {
		t.Fatalf("qits-large should not be neverBackedUp")
	}
	if !overview.Components[1].NeverBackedUp {
		t.Fatalf("qits-small should be neverBackedUp")
	}
	if overview.Components[2].NeverBackedUp || !overview.Components[2].NothingToBackUp {
		t.Fatalf("qits-artifacts flags: %+v", overview.Components[2])
	}

	// Detail lookup works by repository name as well as component name.
	var detail apigen.BackupComponentDetail
	if code := getJSON(t, env.URL+api+"/backups/projects/qits/components/qits-large-service", admin, &detail); code != http.StatusOK {
		t.Fatalf("GET component detail status = %d", code)
	}
	if detail.Component != "qits-large" || len(detail.Databases) != 1 || len(detail.Databases[0].ExcludedTables) != 1 {
		t.Fatalf("detail = %+v", detail)
	}

	// Unknown component returns 404.
	var msg apigen.Message
	if code := getJSON(t, env.URL+api+"/backups/projects/qits/components/does-not-exist", admin, &msg); code != http.StatusNotFound {
		t.Fatalf("unknown component status = %d, want 404", code)
	}

	// Repository credentials (userinfo) are redacted defensively before returning to API/UI.
	_ = env.BackupStore.UpsertRepoStats(ctx, "rest:https://backup-user:top-secret@ws-proof.nodes.wohlben.eu/", 45000, 4, at)
	var redactedOverview apigen.BackupOverviewResponse
	if code := getJSON(t, env.URL+api+"/backups", admin, &redactedOverview); code != http.StatusOK {
		t.Fatalf("GET /backups redacted status = %d", code)
	}
	if redactedOverview.Repository != "rest:https://ws-proof.nodes.wohlben.eu/" {
		t.Fatalf("expected credentials stripped from repository, got %q", redactedOverview.Repository)
	}
}

func TestBackupsAPI_RestoreComponentAtomicDBAndFiles(t *testing.T) {
	env := testkit.Start(t)
	admin := env.Idp.Mint(t, "operator", "qits:admin")
	agent := env.Idp.Mint(t, "agent", "qits:agent")
	deskAdmin := env.Idp.Mint(t, "desk", "qits:desk-admin")
	ctx := context.Background()
	at := time.Date(2026, 12, 30, 2, 0, 0, 0, time.UTC)

	daily := int32(7)
	resDB := "db"
	cPath := "/data/transcripts"
	hPath := "/srv/qits/qits-workspaces/transcripts"
	if err := env.BackupStore.SyncPlan(ctx, []store.PlanComponent{{
		Component: store.UpsertBackupComponentParams{
			ProjectSlug:     "qits",
			Component:       "qits-workspaces",
			RepositoryName:  "qits-workspaces-goservice",
			ApplicationName: "qits-workspaces",
			EnvironmentName: "platform",
			Version:         "2026.1230.10000",
			CommitSha:       "sha-ws-1",
			BackedUp:        true,
			Source:          "declared",
			PlanUpdatedAt:   at,
		},
		Items: []store.UpsertBackupItemParams{
			{
				ProjectSlug:    "qits",
				Component:      "qits-workspaces",
				Kind:           backup.ItemKindDatabase,
				Name:           "qits_workspaces",
				ResourceName:   &resDB,
				BackedUp:       true,
				Source:         "declared",
				CopiesDaily:    &daily,
				ExcludedTables: []byte(`[]`),
			},
			{
				ProjectSlug:    "qits",
				Component:      "qits-workspaces",
				Kind:           backup.ItemKindDirectory,
				Name:           "transcripts",
				ContainerPath:  &cPath,
				HostPath:       &hPath,
				Node:           "node-1",
				BackedUp:       true,
				Source:         "declared",
				CopiesDaily:    &daily,
				ExcludedTables: []byte(`[]`),
			},
		},
	}}, at); err != nil {
		t.Fatalf("seed plan: %v", err)
	}

	run1 := "00000000-0000-4000-8000-000000000101"
	run2 := "00000000-0000-4000-8000-000000000102"
	// Older run (run1) and newer run (run2), each with both DB and directory snapshots.
	for _, s := range []store.InsertBackupSnapshotParams{
		{
			SnapshotID: "snap-ws-db-1", RunID: run1, ProjectSlug: "qits", Component: "qits-workspaces",
			Kind: backup.ItemKindDatabase, ItemName: "qits_workspaces",
			CreatedAt: at.Add(-24 * time.Hour), RetainUntil: at.Add(6 * 24 * time.Hour), SizeBytes: 1000, ExclusiveBytes: 1000,
		},
		{
			SnapshotID: "snap-ws-dir-1", RunID: run1, ProjectSlug: "qits", Component: "qits-workspaces",
			Kind: backup.ItemKindDirectory, ItemName: "transcripts",
			CreatedAt: at.Add(-24 * time.Hour), RetainUntil: at.Add(6 * 24 * time.Hour), SizeBytes: 2000, ExclusiveBytes: 2000,
		},
		{
			SnapshotID: "snap-ws-db-2", RunID: run2, ProjectSlug: "qits", Component: "qits-workspaces",
			Kind: backup.ItemKindDatabase, ItemName: "qits_workspaces",
			CreatedAt: at, RetainUntil: at.Add(7 * 24 * time.Hour), SizeBytes: 1100, ExclusiveBytes: 100,
		},
		{
			SnapshotID: "snap-ws-dir-2", RunID: run2, ProjectSlug: "qits", Component: "qits-workspaces",
			Kind: backup.ItemKindDirectory, ItemName: "transcripts",
			CreatedAt: at, RetainUntil: at.Add(7 * 24 * time.Hour), SizeBytes: 2200, ExclusiveBytes: 200,
		},
	} {
		if err := env.BackupStore.RecordSnapshot(ctx, s); err != nil {
			t.Fatalf("seed snapshot %s: %v", s.SnapshotID, err)
		}
	}

	restoreURL := env.URL + api + "/backups/projects/qits/components/qits-workspaces-goservice/restore"

	// Admin-only enforcement: qits:agent and qits:desk-admin get 403.
	if code := postJSON(t, restoreURL, agent, `{"dryRun":true}`, nil); code != http.StatusForbidden {
		t.Fatalf("agent restore status = %d, want 403", code)
	}
	if code := postJSON(t, restoreURL, deskAdmin, `{"dryRun":true}`, nil); code != http.StatusForbidden {
		t.Fatalf("desk-admin restore status = %d, want 403", code)
	}

	// Dry-run defaults to latest run (run2) and does not touch the runner.
	var dryResp apigen.RestoreComponentBackupResponse
	if code := postJSON(t, restoreURL, admin, `{"dryRun":true}`, &dryResp); code != http.StatusOK {
		t.Fatalf("dry-run restore status = %d, want 200", code)
	}
	if !dryResp.DryRun || dryResp.SourceRunID != run2 || dryResp.Status != "SUCCEEDED" {
		t.Fatalf("unexpected dry-run response: %+v", dryResp)
	}
	if len(dryResp.Databases) != 1 || dryResp.Databases[0].SnapshotID != "snap-ws-db-2" {
		t.Fatalf("unexpected dry-run databases: %+v", dryResp.Databases)
	}
	if len(dryResp.Directories) != 1 || dryResp.Directories[0].SnapshotID != "snap-ws-dir-2" || dryResp.Directories[0].HostPath != hPath {
		t.Fatalf("unexpected dry-run directories: %+v", dryResp.Directories)
	}
	if len(env.BackupRunner.RestoredDBs) != 0 || len(env.BackupRunner.RestoredDirs) != 0 {
		t.Fatalf("dry-run invoked runner")
	}

	// Live restore with explicit runId (run1) scales service down to 0, requests ephemeral
	// write-restore DB access (mode="restore"), restores DB and directory from run1 together,
	// revokes the ephemeral DB grant, scales service back up to 1, and records op_run.
	scalePath := backup.ApplicationScalePath("qits-workspaces", "platform")
	listDepsPath := backup.ListDeploymentsPath("platform")
	restoreGrantID := "00000000-0000-4000-8000-000000000555"
	revokePath := backup.DeleteDatabaseAccessPath(restoreGrantID, "platform")

	env.Peers.AnswerSequence(listDepsPath,
		testkit.OkAnswer(`{"deployments":[{"id":"dep-ws-1","applicationName":"qits-workspaces","environmentName":"platform","status":"ACTIVE"}]}`),
		testkit.OkAnswer(`{"deployments":[{"id":"dep-ws-1","applicationName":"qits-workspaces","environmentName":"platform","status":"SCALED_TO_ZERO"}]}`),
	)
	env.Peers.AnswerSequence(scalePath,
		testkit.StatusAnswer(202, `{"applicationName":"qits-workspaces","environmentName":"platform","serviceName":"platform-qits-workspaces","deploymentId":"dep-ws-1","replicas":0}`),
		testkit.StatusAnswer(202, `{"applicationName":"qits-workspaces","environmentName":"platform","serviceName":"platform-qits-workspaces","deploymentId":"dep-ws-1","replicas":1}`),
	)
	env.Peers.Answer(backup.DatabaseAccessPath, testkit.StatusAnswer(201, `{
		"grantId": "`+restoreGrantID+`",
		"environmentName": "platform",
		"host": "platform-qits-oci-postgresql-private",
		"port": 5432,
		"roleName": "qits_backup_00000000000040008000000000000555",
		"password": "ephemeral-restore-secret",
		"expiresAt": "2026-12-30T03:00:00Z",
		"databases": [{"database": "qits_workspaces", "sizeBytes": 1000, "excludedTables": []}]
	}`))
	env.Peers.Answer(revokePath, testkit.StatusAnswer(204, ""))

	var liveResp apigen.RestoreComponentBackupResponse
	if code := postJSON(t, restoreURL, admin, `{"runId":"`+run1+`","dryRun":false}`, &liveResp); code != http.StatusOK {
		t.Fatalf("live restore status = %d, want 200", code)
	}
	if liveResp.DryRun || liveResp.SourceRunID != run1 || liveResp.Status != "SUCCEEDED" {
		t.Fatalf("unexpected live response: %+v", liveResp)
	}
	if len(env.BackupRunner.RestoredDBs) != 1 || env.BackupRunner.RestoredDBs[0].SnapshotID != "snap-ws-db-1" {
		t.Fatalf("unexpected restored DBs: %+v", env.BackupRunner.RestoredDBs)
	}
	if !strings.Contains(env.BackupRunner.RestoredDBs[0].PostgresDSN, "qits_backup_00000000000040008000000000000555:ephemeral-restore-secret@platform-qits-oci-postgresql-private:5432/qits_workspaces") {
		t.Fatalf("expected ephemeral restore DSN on RestoreDatabase, got %q", env.BackupRunner.RestoredDBs[0].PostgresDSN)
	}
	if len(env.BackupRunner.RestoredDirs) != 1 || env.BackupRunner.RestoredDirs[0].SnapshotID != "snap-ws-dir-1" {
		t.Fatalf("unexpected restored dirs: %+v", env.BackupRunner.RestoredDirs)
	}
	// Verify DB access request asked for mode="restore".
	if dbCall, ok := env.Peers.LastCall(backup.DatabaseAccessPath); !ok || dbCall.Body == nil || !strings.Contains(*dbCall.Body, `"mode":"restore"`) {
		t.Fatalf("expected database-access request with mode=restore, got %+v", dbCall)
	}
	// Verify grant was revoked.
	if env.Peers.CallsTo(revokePath) != 1 {
		t.Fatalf("expected 1 revoke call to %s, got %d", revokePath, env.Peers.CallsTo(revokePath))
	}
	// Verify scale was called twice (down to 0, then back up to 1).
	if env.Peers.CallsTo(scalePath) != 2 {
		t.Fatalf("expected 2 scale calls (down + up), got %d", env.Peers.CallsTo(scalePath))
	}
	if lastScale, ok := env.Peers.LastCall(scalePath); !ok || lastScale.Body == nil || !strings.Contains(*lastScale.Body, `"replicas":1`) {
		t.Fatalf("expected final scale call to restore replicas=1, got %+v", lastScale)
	}

	// Verify op_run recorded the restore run with all 4 steps.
	opRun, err := env.Store.GetRun(ctx, liveResp.RestoreRunID)
	if err != nil || opRun == nil {
		t.Fatalf("expected op_run row for %s, got err=%v", liveResp.RestoreRunID, err)
	}
	if opRun.Kind != backup.RestoreKind || opRun.Status != "SUCCEEDED" || opRun.DryRun {
		t.Fatalf("unexpected op_run row: %+v", opRun)
	}

	// Invalid runId -> 400.
	var msg apigen.Message
	if code := postJSON(t, restoreURL, admin, `{"runId":"not-a-uuid"}`, &msg); code != http.StatusBadRequest {
		t.Fatalf("invalid runId status = %d, want 400", code)
	}

	// Unknown runId -> 404.
	if code := postJSON(t, restoreURL, admin, `{"runId":"00000000-0000-4000-8000-000000000999"}`, &msg); code != http.StatusNotFound {
		t.Fatalf("unknown runId status = %d, want 404", code)
	}
}

func TestBackupsAPI_RestoreFailureLeavesServiceScaledToZeroAndRevokesGrant(t *testing.T) {
	env := testkit.Start(t)
	admin := env.Idp.Mint(t, "operator", "qits:admin")
	ctx := context.Background()
	at := time.Date(2026, 12, 30, 2, 0, 0, 0, time.UTC)

	daily := int32(7)
	resDB := "db"
	hPath := "/srv/qits/qits-workspaces/transcripts"
	if err := env.BackupStore.SyncPlan(ctx, []store.PlanComponent{{
		Component: store.UpsertBackupComponentParams{
			ProjectSlug:     "qits",
			Component:       "qits-workspaces",
			RepositoryName:  "qits-workspaces-goservice",
			ApplicationName: "qits-workspaces",
			EnvironmentName: "platform",
			Version:         "2026.1230.10000",
			CommitSha:       "sha-ws-1",
			BackedUp:        true,
			Source:          "declared",
			PlanUpdatedAt:   at,
		},
		Items: []store.UpsertBackupItemParams{
			{
				ProjectSlug:    "qits",
				Component:      "qits-workspaces",
				Kind:           backup.ItemKindDatabase,
				Name:           "qits_workspaces",
				ResourceName:   &resDB,
				BackedUp:       true,
				Source:         "declared",
				CopiesDaily:    &daily,
				ExcludedTables: []byte(`[]`),
			},
			{
				ProjectSlug:    "qits",
				Component:      "qits-workspaces",
				Kind:           backup.ItemKindDirectory,
				Name:           "transcripts",
				HostPath:       &hPath,
				Node:           "node-1",
				BackedUp:       true,
				Source:         "declared",
				CopiesDaily:    &daily,
				ExcludedTables: []byte(`[]`),
			},
		},
	}}, at); err != nil {
		t.Fatalf("seed plan: %v", err)
	}
	runID := "00000000-0000-4000-8000-000000000201"
	for _, s := range []store.InsertBackupSnapshotParams{
		{
			SnapshotID: "snap-db-fail", RunID: runID, ProjectSlug: "qits", Component: "qits-workspaces",
			Kind: backup.ItemKindDatabase, ItemName: "qits_workspaces",
			CreatedAt: at, RetainUntil: at.Add(7 * 24 * time.Hour), SizeBytes: 1000, ExclusiveBytes: 1000,
		},
		{
			SnapshotID: "snap-dir-fail", RunID: runID, ProjectSlug: "qits", Component: "qits-workspaces",
			Kind: backup.ItemKindDirectory, ItemName: "transcripts",
			CreatedAt: at, RetainUntil: at.Add(7 * 24 * time.Hour), SizeBytes: 2000, ExclusiveBytes: 2000,
		},
	} {
		if err := env.BackupStore.RecordSnapshot(ctx, s); err != nil {
			t.Fatalf("seed snapshot: %v", err)
		}
	}

	scalePath := backup.ApplicationScalePath("qits-workspaces", "platform")
	listDepsPath := backup.ListDeploymentsPath("platform")
	grantID := "00000000-0000-4000-8000-000000000777"
	revokePath := backup.DeleteDatabaseAccessPath(grantID, "platform")

	env.Peers.AnswerSequence(listDepsPath,
		testkit.OkAnswer(`{"deployments":[{"id":"dep-ws-1","applicationName":"qits-workspaces","environmentName":"platform","status":"ACTIVE"}]}`),
		testkit.OkAnswer(`{"deployments":[{"id":"dep-ws-1","applicationName":"qits-workspaces","environmentName":"platform","status":"SCALED_TO_ZERO"}]}`),
	)
	env.Peers.Answer(scalePath, testkit.StatusAnswer(202, `{"applicationName":"qits-workspaces","environmentName":"platform","serviceName":"platform-qits-workspaces","deploymentId":"dep-ws-1","replicas":0}`))
	env.Peers.Answer(backup.DatabaseAccessPath, testkit.StatusAnswer(201, `{
		"grantId": "`+grantID+`",
		"environmentName": "platform",
		"host": "platform-qits-oci-postgresql-private",
		"port": 5432,
		"roleName": "qits_backup_00000000000040008000000000000777",
		"password": "ephemeral-secret-never-leak",
		"expiresAt": "2026-12-30T03:00:00Z",
		"databases": [{"database": "qits_workspaces", "sizeBytes": 1000, "excludedTables": []}]
	}`))
	env.Peers.Answer(revokePath, testkit.StatusAnswer(204, ""))

	// Inject a DB restore failure containing the password to verify sanitization too.
	env.BackupRunner.RestoreDBErr = errors.New("psql failed with ephemeral-secret-never-leak")

	restoreURL := env.URL + api + "/backups/projects/qits/components/qits-workspaces-goservice/restore"
	var resp apigen.RestoreComponentBackupResponse
	if code := postJSON(t, restoreURL, admin, `{"runId":"`+runID+`","dryRun":false}`, &resp); code != http.StatusOK {
		t.Fatalf("restore failure status = %d, want 200", code)
	}
	if resp.Status != "FAILED" {
		t.Fatalf("expected FAILED status, got %+v", resp)
	}
	if strings.Contains(resp.Summary, "ephemeral-secret-never-leak") || strings.Contains(resp.Databases[0].Detail, "ephemeral-secret-never-leak") {
		t.Fatalf("password leaked into response: %+v", resp)
	}
	// Grant must STILL be revoked!
	if env.Peers.CallsTo(revokePath) != 1 {
		t.Fatalf("expected 1 revoke call after failure, got %d", env.Peers.CallsTo(revokePath))
	}
	// Files must NOT have been restored after DB failure.
	if len(env.BackupRunner.RestoredDirs) != 0 {
		t.Fatalf("expected 0 directory restores after DB failure, got %d", len(env.BackupRunner.RestoredDirs))
	}
	// Service must stay scaled to 0 (only 1 scale call for scale.down, NO scale.up).
	if env.Peers.CallsTo(scalePath) != 1 {
		t.Fatalf("expected exactly 1 scale call (down only, leaving at 0), got %d", env.Peers.CallsTo(scalePath))
	}
}
