// Package backup implements the daily backup technical process, safe retention
// clean-up (qits-6000 criterion 9), and the restic/pg_dump/psql runner seam.
package backup

import (
	"fmt"
	"net/url"
	"time"
)

const (
	// Kind is the registered TechnicalProcess kind for backups.
	Kind = "backup"

	// Peer paths on qits-deployments-goservice.
	PlanPath           = "/deployments/api/backups/plan"
	DatabaseAccessPath = "/deployments/api/backups/database-access"

	// Step IDs of the backup process.
	StepPlan     = "plan"
	StepDBAccess = "db.access"
	StepDBDump   = "db.dump"
	StepCleanup  = "cleanup"
	StepStats    = "stats"
	StepDBRevoke = "db.revoke"

	// Item kinds stored in backup_item and restic tags.
	ItemKindDatabase  = "database"
	ItemKindDirectory = "directory"
)

// DeleteDatabaseAccessPath returns the DELETE path for revoking a DB grant.
// Omits the environment query parameter for the default platform environment.
func DeleteDatabaseAccessPath(grantID, environment string) string {
	path := fmt.Sprintf("%s/%s", DatabaseAccessPath, url.PathEscape(grantID))
	if environment != "" && environment != "platform" {
		path += "?environment=" + url.QueryEscape(environment)
	}
	return path
}

// CopiesPolicy mirrors BackupCopies from qits-deployments-goservice.
type CopiesPolicy struct {
	Daily   *int32 `json:"daily"`
	Weekly  *int32 `json:"weekly"`
	Monthly *int32 `json:"monthly"`
	Yearly  *int32 `json:"yearly"`
}

// DefaultCopies returns the platform default retention policy (7 daily copies).
func DefaultCopies() CopiesPolicy {
	d := int32(7)
	return CopiesPolicy{Daily: &d}
}

// Empty reports whether no retention unit is positive.
func (p CopiesPolicy) Empty() bool {
	return (p.Daily == nil || *p.Daily <= 0) &&
		(p.Weekly == nil || *p.Weekly <= 0) &&
		(p.Monthly == nil || *p.Monthly <= 0) &&
		(p.Yearly == nil || *p.Yearly <= 0)
}

// Tag encodes the policy into a stable restic tag value (e.g. "d7-w4-m0-y0").
func (p CopiesPolicy) Tag() string {
	return fmt.Sprintf("d%d-w%d-m%d-y%d", intVal(p.Daily), intVal(p.Weekly), intVal(p.Monthly), intVal(p.Yearly))
}

func intVal(v *int32) int32 {
	if v == nil || *v < 0 {
		return 0
	}
	return *v
}

// Plan mirrors BackupPlan returned by GET /deployments/api/backups/plan.
type Plan struct {
	GeneratedAt time.Time       `json:"generatedAt"`
	Components  []ComponentPlan `json:"components"`
}

// ComponentPlan mirrors BackupComponentPlan from qits-deployments-goservice.
type ComponentPlan struct {
	ProjectSlug          string          `json:"projectSlug"`
	Component            string          `json:"component"`
	RepositoryName       string          `json:"repositoryName"`
	ApplicationName      string          `json:"applicationName"`
	EnvironmentName      string          `json:"environmentName"`
	Version              string          `json:"version"`
	CommitSHA            string          `json:"commitSha"`
	Variant              *string         `json:"variant"`
	Node                 string          `json:"node"`
	BackedUp             bool            `json:"backedUp"`
	Source               string          `json:"source"`
	Reason               *string         `json:"reason"`
	NothingToBackUp      bool            `json:"nothingToBackUp"`
	LatestReleaseDiffers bool            `json:"latestReleaseDiffers"`
	LatestVersion        *string         `json:"latestVersion"`
	DeclarationError     *string         `json:"declarationError"`
	Databases            []DatabasePlan  `json:"databases"`
	Directories          []DirectoryPlan `json:"directories"`
}

// DatabasePlan mirrors BackupDatabasePlan from qits-deployments-goservice.
type DatabasePlan struct {
	ResourceName   string              `json:"resourceName"`
	Database       string              `json:"database"`
	BackedUp       bool                `json:"backedUp"`
	Copies         *CopiesPolicy       `json:"copies"`
	Source         string              `json:"source"`
	Reason         *string             `json:"reason"`
	ExcludedTables []ExcludedTablePlan `json:"excludedTables"`
}

// ExcludedTablePlan mirrors BackupExcludedTable from qits-deployments-goservice.
type ExcludedTablePlan struct {
	Schema string `json:"schema"`
	Table  string `json:"table"`
	Reason string `json:"reason"`
}

// DirectoryPlan mirrors BackupDirectoryPlan from qits-deployments-goservice.
type DirectoryPlan struct {
	Name          string        `json:"name"`
	ContainerPath string        `json:"containerPath"`
	HostPath      string        `json:"hostPath"`
	Node          string        `json:"node"`
	BackedUp      bool          `json:"backedUp"`
	Copies        *CopiesPolicy `json:"copies"`
	Source        string        `json:"source"`
	Reason        *string       `json:"reason"`
}

// DatabaseAccessRequest mirrors BackupDatabaseAccessRequest for POST /deployments/api/backups/database-access.
type DatabaseAccessRequest struct {
	EnvironmentName *string              `json:"environmentName,omitempty"`
	Databases       []DatabaseAccessItem `json:"databases"`
	TTLSeconds      *int32               `json:"ttlSeconds,omitempty"`
}

// DatabaseAccessItem mirrors BackupDatabaseAccessItem.
type DatabaseAccessItem struct {
	Database       string     `json:"database"`
	ExcludedTables []TableRef `json:"excludedTables,omitempty"`
}

// TableRef mirrors BackupTableRef.
type TableRef struct {
	Schema *string `json:"schema,omitempty"`
	Table  string  `json:"table"`
}

// DatabaseAccessGrant mirrors BackupDatabaseAccessGrant returned by POST /deployments/api/backups/database-access.
type DatabaseAccessGrant struct {
	GrantID         string         `json:"grantId"`
	EnvironmentName string         `json:"environmentName"`
	Host            string         `json:"host"`
	Port            int32          `json:"port"`
	RoleName        string         `json:"roleName"`
	Password        string         `json:"password"`
	ExpiresAt       time.Time      `json:"expiresAt"`
	Databases       []DatabaseSize `json:"databases"`
}

// DatabaseSize mirrors BackupDatabaseSize.
type DatabaseSize struct {
	Database       string      `json:"database"`
	SizeBytes      int64       `json:"sizeBytes"`
	ExcludedTables []TableSize `json:"excludedTables"`
}

// TableSize mirrors BackupTableSize.
type TableSize struct {
	Schema    string `json:"schema"`
	Table     string `json:"table"`
	SizeBytes int64  `json:"sizeBytes"`
}
