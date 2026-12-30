package server_test

import (
	"context"
	"net/http"
	"testing"
	"time"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/apigen"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/backup"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/store"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/testkit"
)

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
}
