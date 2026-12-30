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

// Runner is the seam between backup/restore-test processes and restic/pg_dump/psql.
type Runner interface {
	EnsureRepository(ctx context.Context) error
	DumpDatabase(ctx context.Context, req DumpRequest) (DumpResult, error)
	ListSnapshots(ctx context.Context) ([]SnapshotRecord, error)
	ForgetAndPrune(ctx context.Context, snapshotIDs []string) error
	RepoStats(ctx context.Context) (RepoStatsResult, error)
	CheckRepository(ctx context.Context) (string, error)
	RestoreDatabaseTest(ctx context.Context, req RestoreDBRequest) (RestoreDBResult, error)
}

// StdinFilename returns the virtual path inside restic for a component's database dump,
// following the owner-approved /srv/qits/orchestrator/backup/<component>/<sensible-dirs> layout.
func StdinFilename(component, database string) string {
	return filepath.ToSlash(filepath.Join(component, "databases", database+".sql"))
}

// ExecRunner invokes restic, pg_dump, and psql using the configured repository and credentials.
type ExecRunner struct {
	BackupCfg      config.BackupConfig
	RestoreTestCfg config.RestoreTestConfig
}

// NewExecRunner constructs a production ExecRunner.
func NewExecRunner(backupCfg config.BackupConfig, restoreCfg config.RestoreTestConfig) *ExecRunner {
	return &ExecRunner{
		BackupCfg:      backupCfg,
		RestoreTestCfg: restoreCfg,
	}
}

func (r *ExecRunner) resticEnv() []string {
	env := os.Environ()
	if r.BackupCfg.Repository != "" {
		env = append(env, "RESTIC_REPOSITORY="+r.BackupCfg.Repository)
	}
	if r.BackupCfg.Password != "" {
		env = append(env, "RESTIC_PASSWORD="+r.BackupCfg.Password)
	}
	if r.BackupCfg.PasswordFile != "" {
		env = append(env, "RESTIC_PASSWORD_FILE="+r.BackupCfg.PasswordFile)
	}
	return env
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

	catCmd := exec.CommandContext(ctx, "restic", "cat", "config")
	catCmd.Env = r.resticEnv()
	if err := catCmd.Run(); err == nil {
		return nil
	}

	initCmd := exec.CommandContext(ctx, "restic", "init")
	initCmd.Env = r.resticEnv()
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
		"--tag", "component:" + req.Component,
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

	resticCmd := exec.CommandContext(ctx, "restic", resticArgs...)
	resticCmd.Env = r.resticEnv()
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

	snapID, sizeBytes, err := parseResticBackupSummary(resticStdout.Bytes())
	if err != nil {
		return DumpResult{}, fmt.Errorf("parse restic backup output for %s: %w", req.Database, err)
	}
	return DumpResult{
		SnapshotID: snapID,
		CreatedAt:  time.Now().UTC(),
		SizeBytes:  sizeBytes,
		Filename:   filename,
	}, nil
}

type resticBackupMessage struct {
	MessageType         string `json:"message_type"`
	SnapshotID          string `json:"snapshot_id"`
	TotalBytesProcessed int64  `json:"total_bytes_processed"`
	DataAdded           int64  `json:"data_added"`
}

func parseResticBackupSummary(raw []byte) (snapshotID string, sizeBytes int64, err error) {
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
			return msg.SnapshotID, msg.TotalBytesProcessed, nil
		}
	}
	return "", 0, errors.New("no summary message with snapshot_id in restic output")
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

	cmd := exec.CommandContext(ctx, "restic", "snapshots", "--json")
	cmd.Env = r.resticEnv()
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
			case strings.HasPrefix(tag, "project:"):
				rec.ProjectSlug = strings.TrimPrefix(tag, "project:")
			case strings.HasPrefix(tag, "component:"):
				rec.Component = strings.TrimPrefix(tag, "component:")
			case strings.HasPrefix(tag, "kind:"):
				rec.Kind = strings.TrimPrefix(tag, "kind:")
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

// ForgetAndPrune forgets the given snapshot IDs and prunes unreferenced packs.
func (r *ExecRunner) ForgetAndPrune(ctx context.Context, snapshotIDs []string) error {
	if len(snapshotIDs) == 0 {
		return nil
	}
	ctx, cancel := r.withTimeout(ctx, r.BackupCfg.CommandTimeout)
	defer cancel()

	args := append([]string{"forget", "--prune"}, snapshotIDs...)
	cmd := exec.CommandContext(ctx, "restic", args...)
	cmd.Env = r.resticEnv()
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

	cmd := exec.CommandContext(ctx, "restic", "stats", "--mode", "raw-data", "--json")
	cmd.Env = r.resticEnv()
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

// CheckRepository runs restic check to verify structural integrity.
func (r *ExecRunner) CheckRepository(ctx context.Context) (string, error) {
	ctx, cancel := r.withTimeout(ctx, r.RestoreTestCfg.CommandTimeout)
	defer cancel()

	cmd := exec.CommandContext(ctx, "restic", "check")
	cmd.Env = r.resticEnv()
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

	dumpCmd := exec.CommandContext(ctx, "restic", "dump", req.SnapshotID, filename)
	dumpCmd.Env = r.resticEnv()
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
