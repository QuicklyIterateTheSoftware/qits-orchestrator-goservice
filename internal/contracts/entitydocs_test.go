package contracts_test

import (
	"testing"

	"qits.wohlben.eu/qits-integrations-golib/entitydocs"
	"qits.wohlben.eu/qits-integrations-golib/pgtest"
)

var entityDocs = entitydocs.Options{
	Units: []entitydocs.Unit{{Name: "orchestrator", Schema: "migrations"}},
	Tables: map[string]entitydocs.Marking{
		"op_run": entitydocs.Domain(
			"getProcessRun", "getProcessRunStep", "listProcessRuns",
		),
		"op_step": entitydocs.Domain(
			"getProcessRun", "getProcessRunStep",
		),
		"backup_component": entitydocs.Domain(
			"listBackups", "getComponentBackup",
		),
		"backup_item": entitydocs.Domain(
			"listBackups", "getComponentBackup",
		),
		"backup_snapshot": entitydocs.Domain(
			"getComponentBackup",
		),
		"backup_repo_stats": entitydocs.Domain(
			"listBackups", "getComponentBackup",
		),
		"backup_restore_test": entitydocs.Domain(
			"getComponentBackup",
		),
	},
}

// TestEntityDiagram keeps docs/database/orchestrator.md current.
func TestEntityDiagram(t *testing.T) {
	o := entityDocs
	o.DSN = pgtest.DSN(t)
	entitydocs.CheckDiagrams(t, o)
}

// TestEntityExposure keeps docs/entities.json current and every table marked.
func TestEntityExposure(t *testing.T) {
	o := entityDocs
	o.DSN = pgtest.DSN(t)
	entitydocs.CheckExposure(t, o)
}
