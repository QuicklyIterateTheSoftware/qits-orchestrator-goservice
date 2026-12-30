// Package backup implements the daily backup technical process, safe retention
// clean-up (qits-6000 criterion 9), and the restic/pg_dump/psql runner seam.
package backup

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"time"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/peer"
)

const (
	// Kind is the registered TechnicalProcess kind for backups.
	Kind = "backup"

	// RestoreKind is the op_run kind recorded for single-component restore runs.
	RestoreKind = "backup-restore"

	// Peer paths on qits-deployments-goservice.
	PlanPath           = "/deployments/api/backups/plan"
	DatabaseAccessPath = "/deployments/api/backups/database-access"

	// Peer paths on qits-githost-goservice.
	RepackPausePath = "/githost/api/maintenance/repack-pause"

	// Step IDs of the backup process.
	StepPlan        = "plan"
	StepDBAccess    = "db.access"
	StepDBDump      = "db.dump"
	StepFilesBackup = "files.backup"
	StepCleanup     = "cleanup"
	StepStats       = "stats"
	StepDBRevoke    = "db.revoke"

	// Item kinds stored in backup_item and restic tags.
	ItemKindDatabase  = "database"
	ItemKindDirectory = "directory"
)

// ReleaseRepackPausePath returns the DELETE path for releasing a githost repack-pause lease.
func ReleaseRepackPausePath(leaseID string) string {
	return fmt.Sprintf("%s/%s", RepackPausePath, url.PathEscape(leaseID))
}

// RepackPauseRequest is the body of POST /githost/api/maintenance/repack-pause.
type RepackPauseRequest struct {
	TTLSeconds int32  `json:"ttlSeconds"`
	Reason     string `json:"reason"`
}

// RepackPauseLease is the response of POST /githost/api/maintenance/repack-pause.
type RepackPauseLease struct {
	LeaseID    string    `json:"leaseId"`
	AcquiredAt time.Time `json:"acquiredAt"`
	ExpiresAt  time.Time `json:"expiresAt"`
	TTLSeconds int32     `json:"ttlSeconds"`
	Reason     string    `json:"reason"`
}

// AcquireRepackPause acquires an advisory repack-pause lease on qits-githost so
// bare git repositories can be snapshotted without concurrent git-repack mutations.
func AcquireRepackPause(ctx context.Context, peers peer.Client, ttlSeconds int32, reason string) (RepackPauseLease, peer.Exchange, error) {
	if ttlSeconds <= 0 {
		ttlSeconds = 600
	}
	if reason == "" {
		reason = "backup"
	}
	rawReq, err := json.Marshal(RepackPauseRequest{
		TTLSeconds: ttlSeconds,
		Reason:     reason,
	})
	if err != nil {
		return RepackPauseLease{}, peer.Exchange{}, fmt.Errorf("marshal repack-pause request: %w", err)
	}
	bodyStr := string(rawReq)
	ex := peers.Post(ctx, peer.TargetGithost, RepackPausePath, &bodyStr)
	if ex.Answer.Error != nil {
		return RepackPauseLease{}, ex, fmt.Errorf("acquire repack-pause: %s", *ex.Answer.Error)
	}
	if !ex.Answer.OK() {
		status := 0
		if ex.Answer.HTTPStatus != nil {
			status = *ex.Answer.HTTPStatus
		}
		return RepackPauseLease{}, ex, fmt.Errorf("acquire repack-pause: %s answered HTTP %d", ex.Call.URL, status)
	}
	var lease RepackPauseLease
	if err := json.Unmarshal(ex.Answer.RawJSON, &lease); err != nil {
		return RepackPauseLease{}, ex, fmt.Errorf("decode repack-pause lease: %w", err)
	}
	if lease.LeaseID == "" {
		return RepackPauseLease{}, ex, fmt.Errorf("acquire repack-pause: empty leaseId in response")
	}
	return lease, ex, nil
}

// ReleaseRepackPause releases a previously acquired repack-pause lease on qits-githost.
func ReleaseRepackPause(ctx context.Context, peers peer.Client, leaseID string) (peer.Exchange, error) {
	ex := peers.Delete(ctx, peer.TargetGithost, ReleaseRepackPausePath(leaseID))
	if ex.Answer.Error != nil {
		return ex, fmt.Errorf("release repack-pause %s: %s", leaseID, *ex.Answer.Error)
	}
	if !ex.Answer.OK() {
		status := 0
		if ex.Answer.HTTPStatus != nil {
			status = *ex.Answer.HTTPStatus
		}
		return ex, fmt.Errorf("release repack-pause %s: %s answered HTTP %d", leaseID, ex.Call.URL, status)
	}
	return ex, nil
}

// IsGithostComponent reports whether c is the qits-githost bare-repository service.
func IsGithostComponent(c ComponentPlan) bool {
	return c.Component == "qits-githost" ||
		c.RepositoryName == "qits-githost-goservice" ||
		c.ApplicationName == "qits-githost"
}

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
