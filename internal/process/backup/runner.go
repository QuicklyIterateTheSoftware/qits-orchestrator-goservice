package backup

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/google/uuid"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/nodescontrol"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/peer"
)

// DumpRequest describes one PostgreSQL database to stream uncompressed into restic.
type DumpRequest struct {
	RunID          string
	ProjectSlug    string
	Component      string
	Database       string
	Host           string
	Port           int32
	RoleName       string
	Password       string
	ExcludedTables []ExcludedTablePlan
	Policy         CopiesPolicy
	RetainUntil    time.Time
}

// DumpResult describes the restic snapshot produced by DumpDatabase.
type DumpResult struct {
	SnapshotID string
	CreatedAt  time.Time
	SizeBytes  int64
	DataAdded  int64
	Filename   string
}

// RepoStatsResult holds shared-once repository stats from restic stats --mode raw-data.
type RepoStatsResult struct {
	TotalBytes    int64
	SnapshotCount int32
}

// RestoreDBRequest describes a database snapshot to verify by restoring into an isolated scratch DB.
type RestoreDBRequest struct {
	SnapshotID     string
	ProjectSlug    string
	Component      string
	Database       string
	Filename       string
	ExcludedTables []ExcludedTablePlan
}

// RestoreDBResult is the verification outcome of RestoreDatabaseTest.
type RestoreDBResult struct {
	VerifiedTables      int32
	ExcludedTablesEmpty bool
	Detail              string
}

// BackupDirectoryRequest describes one component directory to snapshot into restic.
type BackupDirectoryRequest struct {
	RunID       string
	ProjectSlug string
	Component   string
	DirName     string
	HostPath    string
	Node        string
	Policy      CopiesPolicy
	RetainUntil time.Time
}

// BackupDirectoryResult describes the restic snapshot produced by BackupDirectory.
type BackupDirectoryResult struct {
	SnapshotID string
	CreatedAt  time.Time
	SizeBytes  int64
	DataAdded  int64
}

// RestoreFilesRequest describes a directory snapshot to verify by restoring into a scratch dir.
type RestoreFilesRequest struct {
	SnapshotID  string
	ProjectSlug string
	Component   string
	DirName     string
	VerifyGit   bool // when true (qits-githost), run git fsck --connectivity-only on every restored bare repo
}

// RestoreFilesResult is the verification outcome of RestoreFilesTest.
type RestoreFilesResult struct {
	RestoredFiles int32
	VerifiedRepos int32
	Detail        string
}

// RestoreLiveDBRequest describes a database snapshot to restore for a single component.
type RestoreLiveDBRequest struct {
	SnapshotID  string
	ProjectSlug string
	Component   string
	Database    string
	Filename    string
	PostgresDSN string
}

// RestoreLiveDBResult is the outcome of RestoreDatabase.
type RestoreLiveDBResult struct {
	Detail string
}

// RestoreLiveDirRequest describes a directory snapshot to restore for a single component.
type RestoreLiveDirRequest struct {
	SnapshotID  string
	ProjectSlug string
	Component   string
	DirName     string
	HostPath    string
	Node        string
}

// RestoreLiveDirResult is the outcome of RestoreDirectory.
type RestoreLiveDirResult struct {
	Detail string
}

// Runner is the seam between backup/restore-test/restore processes and restic/pg_dump/psql/git.
type Runner interface {
	EnsureRepository(ctx context.Context) error
	DumpDatabase(ctx context.Context, req DumpRequest) (DumpResult, error)
	BackupDirectory(ctx context.Context, req BackupDirectoryRequest) (BackupDirectoryResult, error)
	ListSnapshots(ctx context.Context) ([]SnapshotRecord, error)
	ForgetAndPrune(ctx context.Context, snapshotIDs []string) error
	RepoStats(ctx context.Context) (RepoStatsResult, error)
	CheckRepository(ctx context.Context) (string, error)
	RestoreDatabaseTest(ctx context.Context, req RestoreDBRequest) (RestoreDBResult, error)
	RestoreFilesTest(ctx context.Context, req RestoreFilesRequest) (RestoreFilesResult, error)
	RestoreDatabase(ctx context.Context, req RestoreLiveDBRequest) (RestoreLiveDBResult, error)
	RestoreDirectory(ctx context.Context, req RestoreLiveDirRequest) (RestoreLiveDirResult, error)
}

// StdinFilename returns the virtual path inside restic for a component's database dump,
// following the owner-approved /srv/qits/orchestrator/backup/<component>/<sensible-dirs> layout.
func StdinFilename(component, database string) string {
	return filepath.ToSlash(filepath.Join(component, "databases", database+".sql"))
}

// RepositoryResolver resolves the active restic repository URL (e.g. from GET /nodes/api/backup).
type RepositoryResolver interface {
	ResolveRepository(ctx context.Context) (string, error)
}

// ExecRunner invokes restic, pg_dump, and psql using the configured repository and credentials.
// When Peers is set and a directory request names a Node, BackupDirectory and RestoreDirectory
// execute inside an ephemeral backup-runner job container on that node via nodes-control.
type ExecRunner struct {
	BackupCfg       config.BackupConfig
	RestoreTestCfg  config.RestoreTestConfig
	Peers           peer.Client
	RegistryLogin   *NodesRegistryLogin
	WorkloadCert    *WorkloadCertCache
	TrustAnchorsPEM func() string
	PollInterval    time.Duration
}

// NewExecRunner constructs a production ExecRunner.
func NewExecRunner(backupCfg config.BackupConfig, restoreCfg config.RestoreTestConfig) *ExecRunner {
	return &ExecRunner{
		BackupCfg:      backupCfg,
		RestoreTestCfg: restoreCfg,
	}
}

func (r *ExecRunner) trustAnchorsPEM() string {
	if r.TrustAnchorsPEM != nil {
		return strings.TrimSpace(r.TrustAnchorsPEM())
	}
	return strings.TrimSpace(os.Getenv(envTrustAnchors))
}

// ResolveRepository returns the active restic repository coordinate:
// `rest:` + backupHost.url from GET /nodes/api/backup when configured, falling back to
// QITS_BACKUP_REPOSITORY only when nodes-control reports no configured backupHost (or 404 / no peer client).
func (r *ExecRunner) ResolveRepository(ctx context.Context) (string, error) {
	if r.Peers != nil {
		resp, err := nodescontrol.GetBackup(ctx, r.Peers)
		switch {
		case err == nil:
			if resp.BackupHost != nil && strings.TrimSpace(resp.BackupHost.URL) != "" {
				return FormatResticRestURL(resp.BackupHost.URL), nil
			}
			// No configured backupHost reported by nodes-control -> fall back to QITS_BACKUP_REPOSITORY.
		case errors.Is(err, nodescontrol.ErrNotFound):
			// Older nodes-control without /nodes/api/backup -> fall back to QITS_BACKUP_REPOSITORY.
		default:
			return "", err
		}
	}
	return strings.TrimSpace(r.BackupCfg.Repository), nil
}

func (r *ExecRunner) resticEnvFor(ctx context.Context) (env []string, cleanup func(), err error) {
	repo, err := r.ResolveRepository(ctx)
	if err != nil {
		return nil, func() {}, err
	}
	env = os.Environ()
	if repo != "" {
		env = append(env, "RESTIC_REPOSITORY="+repo)
	}
	if r.BackupCfg.Password != "" {
		env = append(env, "RESTIC_PASSWORD="+r.BackupCfg.Password)
	}
	if r.BackupCfg.PasswordFile != "" {
		env = append(env, "RESTIC_PASSWORD_FILE="+r.BackupCfg.PasswordFile)
	}
	cleanup = func() {}
	if IsHTTPSRepository(repo) {
		var certPEM []byte
		if r.WorkloadCert != nil {
			certPEM, err = r.WorkloadCert.CombinedPEM(ctx)
			if err != nil {
				return nil, cleanup, err
			}
		}
		var caPEM []byte
		if ca := r.trustAnchorsPEM(); ca != "" {
			caPEM = []byte(ca)
		}
		if len(certPEM) > 0 || len(caPEM) > 0 {
			dir, certPath, caPath, err := WriteTempTLSFiles(certPEM, caPEM)
			if err != nil {
				return nil, cleanup, err
			}
			cleanup = func() { _ = os.RemoveAll(dir) }
			if certPath != "" {
				env = append(env, "RESTIC_TLS_CLIENT_CERT="+certPath)
			}
			if caPath != "" {
				env = append(env, "RESTIC_CACERT="+caPath)
			}
		}
	}
	return env, cleanup, nil
}

func (r *ExecRunner) withTimeout(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	if d <= 0 {
		d = 30 * time.Minute
	}
	return context.WithTimeout(ctx, d)
}

// EnsureRepository checks whether the restic repository exists and initializes it if needed.
func (r *ExecRunner) EnsureRepository(ctx context.Context) error {
	ctx, cancel := r.withTimeout(ctx, r.BackupCfg.CommandTimeout)
	defer cancel()

	env, cleanup, err := r.resticEnvFor(ctx)
	if err != nil {
		return err
	}
	defer cleanup()

	catCmd := exec.CommandContext(ctx, "restic", "cat", "config")
	catCmd.Env = env
	if err := catCmd.Run(); err == nil {
		return nil
	}

	initCmd := exec.CommandContext(ctx, "restic", "init")
	initCmd.Env = env
	var stderr bytes.Buffer
	initCmd.Stderr = &stderr
	if err := initCmd.Run(); err != nil {
		return fmt.Errorf("restic init: %w (%s)", err, strings.TrimSpace(stderr.String()))
	}
	return nil
}

// DumpDatabase streams an uncompressed plain-SQL pg_dump (with --exclude-table-data for NotBackedUp
// tables) directly into restic backup --stdin so restic CDC deduplicates unchanged blocks.
func (r *ExecRunner) DumpDatabase(ctx context.Context, req DumpRequest) (DumpResult, error) {
	ctx, cancel := r.withTimeout(ctx, r.BackupCfg.CommandTimeout)
	defer cancel()

	filename := StdinFilename(req.Component, req.Database)
	pgArgs := []string{
		"--format=plain",
		"--no-owner",
		"--no-acl",
	}
	for _, ex := range req.ExcludedTables {
		schema := ex.Schema
		if schema == "" {
			schema = "public"
		}
		pgArgs = append(pgArgs, fmt.Sprintf("--exclude-table-data=%s.%s", schema, ex.Table))
	}
	pgArgs = append(pgArgs, req.Database)

	resticArgs := []string{
		"backup",
		"--stdin",
		"--stdin-filename", filename,
		"--host", req.ProjectSlug + "/" + req.Component,
		"--tag", "run:" + req.RunID,
		"--tag", "project:" + req.ProjectSlug,
		"--tag", "component:" + req.ProjectSlug + "/" + req.Component,
		"--tag", "kind:" + ItemKindDatabase,
		"--tag", "item:" + req.Database,
		"--tag", "policy:" + req.Policy.Tag(),
		"--tag", "retain-until:" + req.RetainUntil.UTC().Format(time.RFC3339),
		"--json",
	}

	pgCmd := exec.CommandContext(ctx, "pg_dump", pgArgs...)
	pgCmd.Env = append(os.Environ(),
		fmt.Sprintf("PGHOST=%s", req.Host),
		fmt.Sprintf("PGPORT=%d", req.Port),
		fmt.Sprintf("PGUSER=%s", req.RoleName),
		fmt.Sprintf("PGPASSWORD=%s", req.Password),
	)
	var pgStderr bytes.Buffer
	pgCmd.Stderr = &pgStderr

	env, cleanup, err := r.resticEnvFor(ctx)
	if err != nil {
		return DumpResult{}, err
	}
	defer cleanup()

	resticCmd := exec.CommandContext(ctx, "restic", resticArgs...)
	resticCmd.Env = env
	var resticStdout, resticStderr bytes.Buffer
	resticCmd.Stdout = &resticStdout
	resticCmd.Stderr = &resticStderr

	pipeReader, pipeWriter := io.Pipe()
	pgCmd.Stdout = pipeWriter
	resticCmd.Stdin = pipeReader

	if err := resticCmd.Start(); err != nil {
		_ = pipeReader.Close()
		_ = pipeWriter.Close()
		return DumpResult{}, fmt.Errorf("start restic backup: %w", err)
	}
	if err := pgCmd.Start(); err != nil {
		_ = pipeWriter.Close()
		_ = pipeReader.Close()
		_ = resticCmd.Wait()
		return DumpResult{}, fmt.Errorf("start pg_dump: %w", err)
	}

	pgErr := pgCmd.Wait()
	_ = pipeWriter.Close()
	resticErr := resticCmd.Wait()
	_ = pipeReader.Close()

	if pgErr != nil {
		return DumpResult{}, fmt.Errorf("pg_dump %s: %w (%s)", req.Database, pgErr, strings.TrimSpace(pgStderr.String()))
	}
	if resticErr != nil {
		return DumpResult{}, fmt.Errorf("restic backup %s: %w (%s)", req.Database, resticErr, strings.TrimSpace(resticStderr.String()))
	}

	snapID, sizeBytes, dataAdded, err := parseResticBackupSummary(resticStdout.Bytes())
	if err != nil {
		return DumpResult{}, fmt.Errorf("parse restic backup output for %s: %w", req.Database, err)
	}
	return DumpResult{
		SnapshotID: snapID,
		CreatedAt:  time.Now().UTC(),
		SizeBytes:  sizeBytes,
		DataAdded:  dataAdded,
		Filename:   filename,
	}, nil
}

// BackupDirectory creates a separate restic snapshot for one directory of a component,
// tagged with run:<runId>, component:<project>/<component>, dir:<name>, and immutable
// creation-time retention tags. Uses --exclude-caches so CACHEDIR.TAG directories are skipped.
func (r *ExecRunner) BackupDirectory(ctx context.Context, req BackupDirectoryRequest) (BackupDirectoryResult, error) {
	if strings.TrimSpace(req.HostPath) == "" {
		return BackupDirectoryResult{}, fmt.Errorf("empty hostPath for directory %s/%s:%s", req.ProjectSlug, req.Component, req.DirName)
	}
	ctx, cancel := r.withTimeout(ctx, r.BackupCfg.CommandTimeout)
	defer cancel()

	resticArgs := []string{
		"backup",
		"--exclude-caches",
		"--host", req.ProjectSlug + "/" + req.Component,
		"--tag", "run:" + req.RunID,
		"--tag", "project:" + req.ProjectSlug,
		"--tag", "component:" + req.ProjectSlug + "/" + req.Component,
		"--tag", "kind:" + ItemKindDirectory,
		"--tag", "dir:" + req.DirName,
		"--tag", "item:" + req.DirName,
		"--tag", "policy:" + req.Policy.Tag(),
		"--tag", "retain-until:" + req.RetainUntil.UTC().Format(time.RFC3339),
		"--json",
		req.HostPath,
	}

	if r.Peers != nil && strings.TrimSpace(req.Node) != "" {
		return r.backupDirectoryOnNode(ctx, req, resticArgs)
	}

	env, cleanup, err := r.resticEnvFor(ctx)
	if err != nil {
		return BackupDirectoryResult{}, err
	}
	defer cleanup()

	cmd := exec.CommandContext(ctx, "restic", resticArgs...)
	cmd.Env = env
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return BackupDirectoryResult{}, fmt.Errorf("restic backup %s: %w (%s)", req.HostPath, err, strings.TrimSpace(stderr.String()))
	}

	snapID, sizeBytes, dataAdded, err := parseResticBackupSummary(stdout.Bytes())
	if err != nil {
		return BackupDirectoryResult{}, fmt.Errorf("parse restic backup output for %s: %w", req.DirName, err)
	}
	return BackupDirectoryResult{
		SnapshotID: snapID,
		CreatedAt:  time.Now().UTC(),
		SizeBytes:  sizeBytes,
		DataAdded:  dataAdded,
	}, nil
}

type resticBackupMessage struct {
	MessageType         string `json:"message_type"`
	SnapshotID          string `json:"snapshot_id"`
	TotalBytesProcessed int64  `json:"total_bytes_processed"`
	DataAdded           int64  `json:"data_added"`
}

func parseResticBackupSummary(raw []byte) (snapshotID string, sizeBytes, dataAdded int64, err error) {
	for _, line := range bytes.Split(raw, []byte("\n")) {
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) == 0 {
			continue
		}
		var msg resticBackupMessage
		if err := json.Unmarshal(trimmed, &msg); err != nil {
			continue
		}
		if msg.MessageType == "summary" && msg.SnapshotID != "" {
			return msg.SnapshotID, msg.TotalBytesProcessed, msg.DataAdded, nil
		}
	}
	return "", 0, 0, errors.New("no summary message with snapshot_id in restic output")
}

type resticSnapshotJSON struct {
	ID   string    `json:"id"`
	Time time.Time `json:"time"`
	Tags []string  `json:"tags"`
}

// ListSnapshots reads all snapshots from the restic repository and parses their qits tags.
func (r *ExecRunner) ListSnapshots(ctx context.Context) ([]SnapshotRecord, error) {
	ctx, cancel := r.withTimeout(ctx, r.BackupCfg.CommandTimeout)
	defer cancel()

	env, cleanup, err := r.resticEnvFor(ctx)
	if err != nil {
		return nil, err
	}
	defer cleanup()

	cmd := exec.CommandContext(ctx, "restic", "snapshots", "--json")
	cmd.Env = env
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("restic snapshots: %w (%s)", err, strings.TrimSpace(stderr.String()))
	}
	var raw []resticSnapshotJSON
	if err := json.Unmarshal(stdout.Bytes(), &raw); err != nil {
		return nil, fmt.Errorf("decode restic snapshots: %w", err)
	}
	out := make([]SnapshotRecord, 0, len(raw))
	for _, s := range raw {
		rec := SnapshotRecord{
			ID:        s.ID,
			CreatedAt: s.Time.UTC(),
		}
		for _, tag := range s.Tags {
			switch {
			case strings.HasPrefix(tag, "run:"):
				rec.RunID = strings.TrimPrefix(tag, "run:")
			case strings.HasPrefix(tag, "project:"):
				rec.ProjectSlug = strings.TrimPrefix(tag, "project:")
			case strings.HasPrefix(tag, "component:"):
				val := strings.TrimPrefix(tag, "component:")
				if slash := strings.IndexByte(val, '/'); slash > 0 {
					if rec.ProjectSlug == "" {
						rec.ProjectSlug = val[:slash]
					}
					rec.Component = val[slash+1:]
				} else {
					rec.Component = val
				}
			case strings.HasPrefix(tag, "kind:"):
				rec.Kind = strings.TrimPrefix(tag, "kind:")
			case strings.HasPrefix(tag, "dir:"):
				if rec.ItemName == "" {
					rec.ItemName = strings.TrimPrefix(tag, "dir:")
				}
				if rec.Kind == "" {
					rec.Kind = ItemKindDirectory
				}
			case strings.HasPrefix(tag, "item:"):
				rec.ItemName = strings.TrimPrefix(tag, "item:")
			case strings.HasPrefix(tag, "policy:"):
				if p, ok := ParsePolicyTag(tag); ok {
					rec.Policy = p
				}
			case strings.HasPrefix(tag, "retain-until:"):
				if t, err := time.Parse(time.RFC3339, strings.TrimPrefix(tag, "retain-until:")); err == nil {
					rec.RetainUntil = t.UTC()
				}
			}
		}
		if rec.RetainUntil.IsZero() && !rec.Policy.Empty() {
			rec.RetainUntil = RetainUntil(rec.CreatedAt, rec.Policy)
		}
		out = append(out, rec)
	}
	return out, nil
}

// unlockStaleLocks runs plain `restic unlock` (without --remove-all) to remove stale locks
// (>30 min old) left behind by crashed processes without disturbing any active lock.
func (r *ExecRunner) unlockStaleLocks(ctx context.Context, env []string) error {
	cmd := exec.CommandContext(ctx, "restic", "unlock")
	cmd.Env = env
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("restic unlock: %w (%s)", err, strings.TrimSpace(stderr.String()))
	}
	return nil
}

// ForgetAndPrune clears stale locks, forgets the given snapshot IDs, and prunes unreferenced packs.
func (r *ExecRunner) ForgetAndPrune(ctx context.Context, snapshotIDs []string) error {
	if len(snapshotIDs) == 0 {
		return nil
	}
	ctx, cancel := r.withTimeout(ctx, r.BackupCfg.CommandTimeout)
	defer cancel()

	env, cleanup, err := r.resticEnvFor(ctx)
	if err != nil {
		return err
	}
	defer cleanup()

	if err := r.unlockStaleLocks(ctx, env); err != nil {
		return err
	}

	args := append([]string{"forget", "--prune"}, snapshotIDs...)
	cmd := exec.CommandContext(ctx, "restic", args...)
	cmd.Env = env
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("restic forget --prune: %w (%s)", err, strings.TrimSpace(stderr.String()))
	}
	return nil
}

// RepoStats runs restic stats --mode raw-data --json for the shared-once repository total.
func (r *ExecRunner) RepoStats(ctx context.Context) (RepoStatsResult, error) {
	ctx, cancel := r.withTimeout(ctx, r.BackupCfg.CommandTimeout)
	defer cancel()

	env, cleanup, err := r.resticEnvFor(ctx)
	if err != nil {
		return RepoStatsResult{}, err
	}
	defer cleanup()

	cmd := exec.CommandContext(ctx, "restic", "stats", "--mode", "raw-data", "--json")
	cmd.Env = env
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return RepoStatsResult{}, fmt.Errorf("restic stats: %w (%s)", err, strings.TrimSpace(stderr.String()))
	}
	var parsed struct {
		TotalSize      int64 `json:"total_size"`
		SnapshotsCount int32 `json:"snapshots_count"`
	}
	if err := json.Unmarshal(stdout.Bytes(), &parsed); err != nil {
		return RepoStatsResult{}, fmt.Errorf("decode restic stats: %w", err)
	}
	return RepoStatsResult{
		TotalBytes:    parsed.TotalSize,
		SnapshotCount: parsed.SnapshotsCount,
	}, nil
}

// CheckRepository clears stale locks and runs restic check --no-cache to verify structural integrity.
func (r *ExecRunner) CheckRepository(ctx context.Context) (string, error) {
	ctx, cancel := r.withTimeout(ctx, r.RestoreTestCfg.CommandTimeout)
	defer cancel()

	env, cleanup, err := r.resticEnvFor(ctx)
	if err != nil {
		return "", err
	}
	defer cleanup()

	if err := r.unlockStaleLocks(ctx, env); err != nil {
		return "", err
	}

	cmd := exec.CommandContext(ctx, "restic", "check", "--no-cache")
	cmd.Env = env
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("restic check: %w (%s)", err, strings.TrimSpace(stderr.String()))
	}
	out := strings.TrimSpace(stdout.String())
	if out == "" {
		out = "no errors were found"
	}
	return out, nil
}

var pgIdentRe = regexp.MustCompile(`^[a-zA-Z0-9_]+$`)

// RestoreDatabaseTest restores a restic DB snapshot into an isolated scratch PostgreSQL database,
// verifies tables exist and excluded tables are empty, and drops the scratch database.
func (r *ExecRunner) RestoreDatabaseTest(ctx context.Context, req RestoreDBRequest) (RestoreDBResult, error) {
	if strings.TrimSpace(r.RestoreTestCfg.PostgresDSN) == "" {
		return RestoreDBResult{}, errors.New("QITS_ORCHESTRATOR_RESTORE_TEST_POSTGRES_DSN is not configured")
	}
	ctx, cancel := r.withTimeout(ctx, r.RestoreTestCfg.CommandTimeout)
	defer cancel()

	scratchDB := "qits_restore_test_" + strings.ReplaceAll(uuid.NewString()[:8], "-", "")
	filename := req.Filename
	if filename == "" {
		filename = StdinFilename(req.Component, req.Database)
	}

	if err := runPSQL(ctx, r.RestoreTestCfg.PostgresDSN, fmt.Sprintf("CREATE DATABASE %s", scratchDB)); err != nil {
		return RestoreDBResult{}, fmt.Errorf("create scratch db %s: %w", scratchDB, err)
	}
	defer func() {
		dropCtx, dropCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer dropCancel()
		_ = runPSQL(dropCtx, r.RestoreTestCfg.PostgresDSN, fmt.Sprintf("DROP DATABASE IF EXISTS %s WITH (FORCE)", scratchDB))
	}()

	scratchDSN, err := replaceDSNDatabase(r.RestoreTestCfg.PostgresDSN, scratchDB)
	if err != nil {
		return RestoreDBResult{}, fmt.Errorf("build scratch dsn: %w", err)
	}

	env, cleanup, err := r.resticEnvFor(ctx)
	if err != nil {
		return RestoreDBResult{}, err
	}
	defer cleanup()

	dumpCmd := exec.CommandContext(ctx, "restic", "dump", req.SnapshotID, filename)
	dumpCmd.Env = env
	var dumpStderr bytes.Buffer
	dumpCmd.Stderr = &dumpStderr

	psqlCmd := exec.CommandContext(ctx, "psql", "-v", "ON_ERROR_STOP=1", scratchDSN)
	var psqlStderr bytes.Buffer
	psqlCmd.Stderr = &psqlStderr

	pr, pw := io.Pipe()
	dumpCmd.Stdout = pw
	psqlCmd.Stdin = pr

	if err := psqlCmd.Start(); err != nil {
		_ = pr.Close()
		_ = pw.Close()
		return RestoreDBResult{}, fmt.Errorf("start psql restore: %w", err)
	}
	if err := dumpCmd.Start(); err != nil {
		_ = pw.Close()
		_ = pr.Close()
		_ = psqlCmd.Wait()
		return RestoreDBResult{}, fmt.Errorf("start restic dump: %w", err)
	}

	dumpErr := dumpCmd.Wait()
	_ = pw.Close()
	psqlErr := psqlCmd.Wait()
	_ = pr.Close()

	if dumpErr != nil {
		return RestoreDBResult{}, fmt.Errorf("restic dump %s: %w (%s)", req.SnapshotID, dumpErr, strings.TrimSpace(dumpStderr.String()))
	}
	if psqlErr != nil {
		return RestoreDBResult{}, fmt.Errorf("psql restore %s: %w (%s)", req.Database, psqlErr, strings.TrimSpace(psqlStderr.String()))
	}

	// Count restored user tables.
	tableCountStr, err := queryPSQLScalar(ctx, scratchDSN,
		"SELECT count(*) FROM information_schema.tables WHERE table_schema NOT IN ('pg_catalog', 'information_schema')")
	if err != nil {
		return RestoreDBResult{}, fmt.Errorf("count restored tables: %w", err)
	}
	var tableCount int32
	_, _ = fmt.Sscanf(strings.TrimSpace(tableCountStr), "%d", &tableCount)

	excludedEmpty := true
	var nonEmpty []string
	for _, ex := range req.ExcludedTables {
		schema := ex.Schema
		if schema == "" {
			schema = "public"
		}
		if !pgIdentRe.MatchString(schema) || !pgIdentRe.MatchString(ex.Table) {
			continue
		}
		cntStr, err := queryPSQLScalar(ctx, scratchDSN, fmt.Sprintf("SELECT count(*) FROM %s.%s", schema, ex.Table))
		if err != nil {
			excludedEmpty = false
			nonEmpty = append(nonEmpty, fmt.Sprintf("%s.%s (check error: %v)", schema, ex.Table, err))
			continue
		}
		if strings.TrimSpace(cntStr) != "0" {
			excludedEmpty = false
			nonEmpty = append(nonEmpty, fmt.Sprintf("%s.%s (%s rows)", schema, ex.Table, strings.TrimSpace(cntStr)))
		}
	}

	detail := fmt.Sprintf("restored %d tables into %s", tableCount, scratchDB)
	if len(nonEmpty) > 0 {
		detail += "; non-empty excluded tables: " + strings.Join(nonEmpty, ", ")
	}
	return RestoreDBResult{
		VerifiedTables:      tableCount,
		ExcludedTablesEmpty: excludedEmpty,
		Detail:              detail,
	}, nil
}

// RestoreFilesTest restores a directory snapshot into an isolated scratch directory,
// counts restored files, and when VerifyGit is true (qits-githost), runs
// `git fsck --connectivity-only` on every restored bare repository.
func (r *ExecRunner) RestoreFilesTest(ctx context.Context, req RestoreFilesRequest) (RestoreFilesResult, error) {
	ctx, cancel := r.withTimeout(ctx, r.RestoreTestCfg.CommandTimeout)
	defer cancel()

	scratchDir, err := os.MkdirTemp("", "qits-restore-files-*")
	if err != nil {
		return RestoreFilesResult{}, fmt.Errorf("create scratch restore dir: %w", err)
	}
	defer func() { _ = os.RemoveAll(scratchDir) }()

	env, cleanup, err := r.resticEnvFor(ctx)
	if err != nil {
		return RestoreFilesResult{}, err
	}
	defer cleanup()

	cmd := exec.CommandContext(ctx, "restic", "restore", req.SnapshotID, "--target", scratchDir)
	cmd.Env = env
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return RestoreFilesResult{}, fmt.Errorf("restic restore %s: %w (%s)", req.SnapshotID, err, strings.TrimSpace(stderr.String()))
	}

	var restoredFiles int32
	var bareRepos []string
	walkErr := filepath.WalkDir(scratchDir, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if req.VerifyGit && isBareGitRepo(path) {
				bareRepos = append(bareRepos, path)
				return filepath.SkipDir
			}
			return nil
		}
		if d.Type().IsRegular() {
			restoredFiles++
		}
		return nil
	})
	if walkErr != nil {
		return RestoreFilesResult{}, fmt.Errorf("walk restored files for %s: %w", req.SnapshotID, walkErr)
	}

	var verifiedRepos int32
	if req.VerifyGit {
		for _, repoPath := range bareRepos {
			fsck := exec.CommandContext(ctx, "git", "--git-dir", repoPath, "fsck", "--connectivity-only")
			var fsckStderr bytes.Buffer
			fsck.Stderr = &fsckStderr
			if err := fsck.Run(); err != nil {
				rel, _ := filepath.Rel(scratchDir, repoPath)
				if rel == "" {
					rel = repoPath
				}
				return RestoreFilesResult{}, fmt.Errorf("git fsck --connectivity-only failed for %s: %w (%s)", rel, err, strings.TrimSpace(fsckStderr.String()))
			}
			verifiedRepos++
		}
	}

	detail := fmt.Sprintf("restored %d file(s) from %s", restoredFiles, req.SnapshotID)
	if req.VerifyGit {
		detail = fmt.Sprintf("restored %d file(s) and verified %d bare git repo(s) with git fsck --connectivity-only", restoredFiles, verifiedRepos)
	}
	return RestoreFilesResult{
		RestoredFiles: restoredFiles,
		VerifiedRepos: verifiedRepos,
		Detail:        detail,
	}, nil
}

func isBareGitRepo(dir string) bool {
	headInfo, err := os.Stat(filepath.Join(dir, "HEAD"))
	if err != nil || headInfo.IsDir() {
		return false
	}
	objInfo, err := os.Stat(filepath.Join(dir, "objects"))
	return err == nil && objInfo.IsDir()
}

// RestoreDatabase streams a database snapshot from restic into PostgreSQL via psql.
// Live component restores require an explicit ephemeral restore DSN from qits-deployments
// and never fall back to the scratch restore-test role.
func (r *ExecRunner) RestoreDatabase(ctx context.Context, req RestoreLiveDBRequest) (RestoreLiveDBResult, error) {
	dsn := strings.TrimSpace(req.PostgresDSN)
	if dsn == "" {
		return RestoreLiveDBResult{}, errors.New("ephemeral restore postgres DSN is required for live database restore")
	}
	ctx, cancel := r.withTimeout(ctx, r.BackupCfg.CommandTimeout)
	defer cancel()

	filename := req.Filename
	if filename == "" {
		filename = StdinFilename(req.Component, req.Database)
	}
	targetDSN, err := replaceDSNDatabase(dsn, req.Database)
	if err != nil {
		return RestoreLiveDBResult{}, fmt.Errorf("build target dsn for %s: %w", req.Database, err)
	}

	env, cleanup, err := r.resticEnvFor(ctx)
	if err != nil {
		return RestoreLiveDBResult{}, err
	}
	defer cleanup()

	dumpCmd := exec.CommandContext(ctx, "restic", "dump", req.SnapshotID, filename)
	dumpCmd.Env = env
	var dumpStderr bytes.Buffer
	dumpCmd.Stderr = &dumpStderr

	psqlCmd := exec.CommandContext(ctx, "psql", "-v", "ON_ERROR_STOP=1", targetDSN)
	var psqlStderr bytes.Buffer
	psqlCmd.Stderr = &psqlStderr

	pr, pw := io.Pipe()
	dumpCmd.Stdout = pw
	psqlCmd.Stdin = pr

	if err := psqlCmd.Start(); err != nil {
		_ = pr.Close()
		_ = pw.Close()
		return RestoreLiveDBResult{}, fmt.Errorf("start psql restore: %w", err)
	}
	if err := dumpCmd.Start(); err != nil {
		_ = pw.Close()
		_ = pr.Close()
		_ = psqlCmd.Wait()
		return RestoreLiveDBResult{}, fmt.Errorf("start restic dump: %w", err)
	}

	dumpErr := dumpCmd.Wait()
	_ = pw.Close()
	psqlErr := psqlCmd.Wait()
	_ = pr.Close()

	if dumpErr != nil {
		return RestoreLiveDBResult{}, fmt.Errorf("restic dump %s: %w (%s)", req.SnapshotID, dumpErr, strings.TrimSpace(dumpStderr.String()))
	}
	if psqlErr != nil {
		return RestoreLiveDBResult{}, fmt.Errorf("psql restore %s: %w (%s)", req.Database, psqlErr, strings.TrimSpace(psqlStderr.String()))
	}
	return RestoreLiveDBResult{
		Detail: fmt.Sprintf("restored database %s from snapshot %s", req.Database, req.SnapshotID),
	}, nil
}

// RestoreDirectory restores a directory snapshot from restic to its host path,
// pruning files inside the target directory that did not exist in the snapshot.
func (r *ExecRunner) RestoreDirectory(ctx context.Context, req RestoreLiveDirRequest) (RestoreLiveDirResult, error) {
	ctx, cancel := r.withTimeout(ctx, r.BackupCfg.CommandTimeout)
	defer cancel()

	if r.Peers != nil && strings.TrimSpace(req.Node) != "" {
		return r.restoreDirectoryOnNode(ctx, req)
	}

	rawPath := strings.TrimSpace(req.HostPath)
	if rawPath == "" {
		return RestoreLiveDirResult{}, fmt.Errorf("empty hostPath for directory %s/%s:%s", req.ProjectSlug, req.Component, req.DirName)
	}
	dirPath := filepath.Clean(rawPath)
	if !filepath.IsAbs(dirPath) || dirPath == "/" || strings.Contains(rawPath, "..") {
		return RestoreLiveDirResult{}, fmt.Errorf("unsafe restore hostPath %q for directory %s/%s:%s", req.HostPath, req.ProjectSlug, req.Component, req.DirName)
	}
	env, cleanup, err := r.resticEnvFor(ctx)
	if err != nil {
		return RestoreLiveDirResult{}, err
	}
	defer cleanup()

	cmd := exec.CommandContext(ctx, "restic", "restore", req.SnapshotID+":"+dirPath, "--target", dirPath, "--delete")
	cmd.Env = env
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return RestoreLiveDirResult{}, fmt.Errorf("restic restore %s: %w (%s)", req.SnapshotID, err, strings.TrimSpace(stderr.String()))
	}
	return RestoreLiveDirResult{
		Detail: fmt.Sprintf("restored directory %s (%s) from snapshot %s", req.DirName, dirPath, req.SnapshotID),
	}, nil
}

func runPSQL(ctx context.Context, dsn, sql string) error {
	cmd := exec.CommandContext(ctx, "psql", "-v", "ON_ERROR_STOP=1", dsn, "-c", sql)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("%w (%s)", err, strings.TrimSpace(stderr.String()))
	}
	return nil
}

func queryPSQLScalar(ctx context.Context, dsn, sql string) (string, error) {
	cmd := exec.CommandContext(ctx, "psql", "-t", "-A", "-v", "ON_ERROR_STOP=1", dsn, "-c", sql)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("%w (%s)", err, strings.TrimSpace(stderr.String()))
	}
	return stdout.String(), nil
}

func replaceDSNDatabase(dsn, dbName string) (string, error) {
	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		idx := strings.Index(dsn, "?")
		base, query := dsn, ""
		if idx >= 0 {
			base, query = dsn[:idx], dsn[idx:]
		}
		slash := strings.LastIndex(base, "/")
		if slash < len("postgres://") {
			return "", fmt.Errorf("malformed postgres URI")
		}
		return base[:slash+1] + dbName + query, nil
	}
	// Key-value DSN fallback
	parts := strings.Fields(dsn)
	replaced := false
	for i, p := range parts {
		if strings.HasPrefix(p, "dbname=") {
			parts[i] = "dbname=" + dbName
			replaced = true
		}
	}
	if !replaced {
		parts = append(parts, "dbname="+dbName)
	}
	return strings.Join(parts, " "), nil
}
