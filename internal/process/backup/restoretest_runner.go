package backup

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
)

const (
	restoreTestUser             = "70:70"
	defaultRestoreTestMemoryMb  = int32(1024)
	restoreResultPrefix         = "QITS_RESTORE_RESULT:"
	envRestoreItems             = "QITS_RESTORE_ITEMS"
	defaultRestoreTestReference = "restore-test"
)

// RestoreDBTestOutcome is one database's verification result from an off-host restore.db container.
type RestoreDBTestOutcome struct {
	ProjectSlug         string `json:"projectSlug"`
	Component           string `json:"component"`
	Database            string `json:"database"`
	SnapshotID          string `json:"snapshotId"`
	VerifiedTables      int32  `json:"verifiedTables"`
	ExcludedTablesEmpty bool   `json:"excludedTablesEmpty"`
	Detail              string `json:"detail"`
	Error               string `json:"error,omitempty"`
}

// RestoreFilesTestOutcome is one directory's verification result from an off-host restore.files container.
type RestoreFilesTestOutcome struct {
	ProjectSlug   string `json:"projectSlug"`
	Component     string `json:"component"`
	DirName       string `json:"dirName"`
	SnapshotID    string `json:"snapshotId"`
	RestoredFiles int32  `json:"restoredFiles"`
	VerifiedRepos int32  `json:"verifiedRepos"`
	Detail        string `json:"detail"`
	Error         string `json:"error,omitempty"`
}

// NodeRestoreTestRunner runs restore-test steps inside ephemeral job containers on a chosen node.
type NodeRestoreTestRunner interface {
	CheckRepositoryOnNode(ctx context.Context, node string) (string, error)
	RestoreDatabasesTestOnNode(ctx context.Context, node string, reqs []RestoreDBRequest) ([]RestoreDBTestOutcome, error)
	RestoreFilesTestOnNode(ctx context.Context, node string, reqs []RestoreFilesRequest) ([]RestoreFilesTestOutcome, error)
}

func (r *ExecRunner) restoreTestMemoryMb() int32 {
	if r.RestoreTestCfg.MemoryMb >= 16 {
		return r.RestoreTestCfg.MemoryMb
	}
	return defaultRestoreTestMemoryMb
}

// CheckRepositoryOnNode runs `restic check --no-lock --no-cache` inside an ephemeral hardened
// job container on node without acquiring a repository lock (strictly read-only; orchestrator
// serializes backup and restore-test runs).
func (r *ExecRunner) CheckRepositoryOnNode(ctx context.Context, node string) (string, error) {
	ctx, cancel := r.withTimeout(ctx, r.RestoreTestCfg.CommandTimeout)
	defer cancel()

	script := MTLSShellPreamble + "\nexec restic check --no-lock --no-cache\n"
	stdout, _, err := r.runNodesContainerJob(ctx, nodesJobSpec{
		Node:             node,
		Reference:        defaultRestoreTestReference + " restic.check",
		MemoryMb:         r.restoreTestMemoryMb(),
		User:             restoreTestUser,
		DropCapabilities: true,
		NoNewPrivileges:  true,
		Command:          []string{"/bin/sh", "-eu", "-c", script},
		Environment: map[string]string{
			"HOME":             "/tmp",
			"RESTIC_CACHE_DIR": "/tmp/restic-cache",
		},
	})
	if err != nil {
		return "", fmt.Errorf("restic check on %s: %w", node, err)
	}
	out := strings.TrimSpace(stdout)
	if out == "" {
		out = "no errors were found"
	}
	return out, nil
}

// RestoreDatabasesTestOnNode starts an ephemeral PostgreSQL 18 instance inside a hardened
// job container on node, restores each database snapshot sequentially, verifies table counts
// and empty excluded tables, drops each scratch DB immediately, and returns per-DB outcomes.
func (r *ExecRunner) RestoreDatabasesTestOnNode(ctx context.Context, node string, reqs []RestoreDBRequest) ([]RestoreDBTestOutcome, error) {
	if len(reqs) == 0 {
		return nil, nil
	}
	ctx, cancel := r.withTimeout(ctx, r.RestoreTestCfg.CommandTimeout)
	defer cancel()

	encodedItems, err := EncodeRestoreDBItems(reqs)
	if err != nil {
		return nil, err
	}

	stdout, _, err := r.runNodesContainerJob(ctx, nodesJobSpec{
		Node:             node,
		Reference:        defaultRestoreTestReference + " restore.db",
		MemoryMb:         r.restoreTestMemoryMb(),
		User:             restoreTestUser,
		DropCapabilities: true,
		NoNewPrivileges:  true,
		Command:          []string{"/bin/sh", "-eu", "-c", BuildRestoreDBScript()},
		Environment: map[string]string{
			"HOME":             "/tmp",
			"RESTIC_CACHE_DIR": "/tmp/restic-cache",
			envRestoreItems:    encodedItems,
		},
	})
	if err != nil {
		return nil, fmt.Errorf("restore.db on %s: %w", node, err)
	}
	return ParseRestoreDBOutcomes(stdout, reqs), nil
}

// RestoreFilesTestOnNode restores each directory snapshot sequentially into /tmp/restore-dir
// inside a hardened job container on node, counts restored files, runs git fsck --connectivity-only
// on bare repos when VerifyGit is set, removes /tmp/restore-dir between items, and returns outcomes.
func (r *ExecRunner) RestoreFilesTestOnNode(ctx context.Context, node string, reqs []RestoreFilesRequest) ([]RestoreFilesTestOutcome, error) {
	if len(reqs) == 0 {
		return nil, nil
	}
	ctx, cancel := r.withTimeout(ctx, r.RestoreTestCfg.CommandTimeout)
	defer cancel()

	encodedItems, err := EncodeRestoreFilesItems(reqs)
	if err != nil {
		return nil, err
	}

	stdout, _, err := r.runNodesContainerJob(ctx, nodesJobSpec{
		Node:             node,
		Reference:        defaultRestoreTestReference + " restore.files",
		MemoryMb:         r.restoreTestMemoryMb(),
		User:             restoreTestUser,
		DropCapabilities: true,
		NoNewPrivileges:  true,
		Command:          []string{"/bin/sh", "-eu", "-c", BuildRestoreFilesScript()},
		Environment: map[string]string{
			"HOME":             "/tmp",
			"RESTIC_CACHE_DIR": "/tmp/restic-cache",
			envRestoreItems:    encodedItems,
		},
	})
	if err != nil {
		return nil, fmt.Errorf("restore.files on %s: %w", node, err)
	}
	return ParseRestoreFilesOutcomes(stdout, reqs), nil
}

// EncodeRestoreDBItems encodes database restore-test specs as tab-separated lines for QITS_RESTORE_ITEMS.
func EncodeRestoreDBItems(reqs []RestoreDBRequest) (string, error) {
	lines := make([]string, 0, len(reqs))
	for _, req := range reqs {
		filename := req.Filename
		if filename == "" {
			filename = StdinFilename(req.Component, req.Database)
		}
		for _, field := range []string{req.ProjectSlug, req.Component, req.Database, req.SnapshotID, filename} {
			if strings.ContainsAny(field, "\t\r\n") {
				return "", fmt.Errorf("invalid control character in restore.db spec for %s/%s:%s", req.ProjectSlug, req.Component, req.Database)
			}
		}
		var exList []string
		for _, ex := range req.ExcludedTables {
			sch := ex.Schema
			if sch == "" {
				sch = "public"
			}
			if !pgIdentRe.MatchString(sch) || !pgIdentRe.MatchString(ex.Table) {
				continue
			}
			exList = append(exList, sch+"."+ex.Table)
		}
		lines = append(lines, strings.Join([]string{
			req.ProjectSlug,
			req.Component,
			req.Database,
			req.SnapshotID,
			filename,
			strings.Join(exList, ","),
		}, "\t"))
	}
	return strings.Join(lines, "\n"), nil
}

// EncodeRestoreFilesItems encodes directory restore-test specs as tab-separated lines for QITS_RESTORE_ITEMS.
func EncodeRestoreFilesItems(reqs []RestoreFilesRequest) (string, error) {
	lines := make([]string, 0, len(reqs))
	for _, req := range reqs {
		for _, field := range []string{req.ProjectSlug, req.Component, req.DirName, req.SnapshotID} {
			if strings.ContainsAny(field, "\t\r\n") {
				return "", fmt.Errorf("invalid control character in restore.files spec for %s/%s:%s", req.ProjectSlug, req.Component, req.DirName)
			}
		}
		verify := "0"
		if req.VerifyGit {
			verify = "1"
		}
		lines = append(lines, strings.Join([]string{
			req.ProjectSlug,
			req.Component,
			req.DirName,
			req.SnapshotID,
			verify,
		}, "\t"))
	}
	return strings.Join(lines, "\n"), nil
}

// BuildRestoreDBScript returns the POSIX sh script that runs ephemeral PostgreSQL 18 inside
// the backup-runner container and verifies every database snapshot sequentially.
func BuildRestoreDBScript() string {
	return MTLSShellPreamble + `
export PATH="/usr/libexec/postgresql18:/usr/lib/postgresql18/bin:$PATH"
PGDATA=/tmp/pgdata
PGSOCK=/tmp/pgsock

cleanup() {
  pg_ctl -D "$PGDATA" -m fast stop >/dev/null 2>&1 || true
  rm -rf "$PGDATA" "$PGSOCK" /tmp/restic-client.pem /tmp/restic-ca.pem /tmp/dump.err /tmp/dump.rc /tmp/psql.err /tmp/ex.err
}
trap cleanup EXIT

json_esc() {
  printf '%s' "$1" | sed -e 's/\\/\\\\/g' -e 's/"/\\"/g' -e 's/	/ /g' | tr '\n\r' '  '
}

rm -rf "$PGDATA" "$PGSOCK"
mkdir -p "$PGDATA" "$PGSOCK"
chmod 0700 "$PGDATA" "$PGSOCK"

if ! initdb -D "$PGDATA" --auth=trust --no-sync --username=postgres >/tmp/initdb.log 2>&1; then
  cat /tmp/initdb.log >&2
  exit 1
fi

if ! pg_ctl -D "$PGDATA" -l /tmp/postgres.log \
  -o "-k $PGSOCK -c listen_addresses='' -c fsync=off -c synchronous_commit=off -c full_page_writes=off -c shared_buffers=128MB" \
  start >/tmp/pg_ctl.log 2>&1; then
  cat /tmp/pg_ctl.log /tmp/postgres.log >&2
  exit 1
fi

idx=0
printf '%s\n' "$QITS_RESTORE_ITEMS" | while IFS='	' read -r proj comp dbname snap filename excluded; do
  [ -n "$dbname" ] || continue
  idx=$((idx + 1))
  scratch="rt_${idx}"
  err_msg=""
  detail=""
  tbl_count=0
  excl_empty="true"

  if ! psql -h "$PGSOCK" -U postgres -d postgres -v ON_ERROR_STOP=1 -c "CREATE DATABASE $scratch" >/dev/null 2>/tmp/psql.err; then
    err_msg="create scratch db $scratch: $(cat /tmp/psql.err)"
  else
    rm -f /tmp/dump.err /tmp/dump.rc /tmp/psql.err
    psql_rc=0
    (restic dump --no-lock --no-cache "$snap" "$filename" 2>/tmp/dump.err; echo $? > /tmp/dump.rc) | \
      psql -h "$PGSOCK" -U postgres -d "$scratch" -v ON_ERROR_STOP=1 >/dev/null 2>/tmp/psql.err || psql_rc=$?
    dump_rc=$(cat /tmp/dump.rc 2>/dev/null || echo 1)
    if [ "$dump_rc" -ne 0 ]; then
      err_msg="restic dump $snap: $(cat /tmp/dump.err)"
    elif [ "$psql_rc" -ne 0 ]; then
      err_msg="psql restore $dbname: $(cat /tmp/psql.err)"
    else
      if tbl_raw=$(psql -h "$PGSOCK" -U postgres -d "$scratch" -t -A -v ON_ERROR_STOP=1 \
        -c "SELECT count(*) FROM information_schema.tables WHERE table_schema NOT IN ('pg_catalog', 'information_schema')" 2>/tmp/psql.err); then
        tbl_count=$(printf '%s' "$tbl_raw" | tr -d '[:space:]')
        [ -n "$tbl_count" ] || tbl_count=0
        non_empty=""
        if [ -n "$excluded" ]; then
          old_ifs=$IFS
          IFS=','
          for ex in $excluded; do
            [ -n "$ex" ] || continue
            if cnt_raw=$(psql -h "$PGSOCK" -U postgres -d "$scratch" -t -A -v ON_ERROR_STOP=1 -c "SELECT count(*) FROM $ex" 2>/tmp/ex.err); then
              cnt=$(printf '%s' "$cnt_raw" | tr -d '[:space:]')
              if [ "$cnt" != "0" ]; then
                excl_empty="false"
                non_empty="${non_empty:+$non_empty, }$ex ($cnt rows)"
              fi
            else
              excl_empty="false"
              non_empty="${non_empty:+$non_empty, }$ex (check error: $(cat /tmp/ex.err))"
            fi
          done
          IFS=$old_ifs
        fi
        detail="restored $tbl_count tables into $scratch"
        if [ -n "$non_empty" ]; then
          detail="$detail; non-empty excluded tables: $non_empty"
        fi
      else
        err_msg="count restored tables: $(cat /tmp/psql.err)"
      fi
    fi
    psql -h "$PGSOCK" -U postgres -d postgres -v ON_ERROR_STOP=1 -c "DROP DATABASE IF EXISTS $scratch WITH (FORCE)" >/dev/null 2>&1 || true
  fi

  printf '%s{"projectSlug":"%s","component":"%s","database":"%s","snapshotId":"%s","verifiedTables":%s,"excludedTablesEmpty":%s,"detail":"%s","error":"%s"}\n' \
    "` + restoreResultPrefix + `" \
    "$(json_esc "$proj")" \
    "$(json_esc "$comp")" \
    "$(json_esc "$dbname")" \
    "$(json_esc "$snap")" \
    "$tbl_count" \
    "$excl_empty" \
    "$(json_esc "$detail")" \
    "$(json_esc "$err_msg")"
done

pg_ctl -D "$PGDATA" -m fast stop >/dev/null 2>&1 || true
`
}

// BuildRestoreFilesScript returns the POSIX sh script that restores each directory snapshot
// sequentially into /tmp/restore-dir, counts files, runs git fsck on bare repos, and cleans up.
func BuildRestoreFilesScript() string {
	return MTLSShellPreamble + `
cleanup() {
  rm -rf /tmp/restore-dir /tmp/restic-client.pem /tmp/restic-ca.pem /tmp/restore.err /tmp/fsck.err /tmp/repos.list
}
trap cleanup EXIT

json_esc() {
  printf '%s' "$1" | sed -e 's/\\/\\\\/g' -e 's/"/\\"/g' -e 's/	/ /g' | tr '\n\r' '  '
}

printf '%s\n' "$QITS_RESTORE_ITEMS" | while IFS='	' read -r proj comp dir_name snap verify_git; do
  [ -n "$dir_name" ] || continue
  rm -rf /tmp/restore-dir /tmp/restore.err /tmp/fsck.err /tmp/repos.list
  mkdir -p /tmp/restore-dir
  err_msg=""
  detail=""
  file_count=0
  repo_count=0

  if ! restic restore --no-lock --no-cache "$snap" --target /tmp/restore-dir >/dev/null 2>/tmp/restore.err; then
    err_msg="restic restore $snap: $(cat /tmp/restore.err)"
  else
    file_count=$(find /tmp/restore-dir -type f | wc -l | tr -d '[:space:]')
    [ -n "$file_count" ] || file_count=0
    if [ "$verify_git" = "1" ]; then
      find /tmp/restore-dir -type f -name HEAD > /tmp/repos.list
      while IFS= read -r head_file; do
        [ -n "$head_file" ] || continue
        repo_dir=$(dirname "$head_file")
        if [ -d "$repo_dir/objects" ]; then
          if ! git -c safe.directory='*' --git-dir "$repo_dir" fsck --connectivity-only >/dev/null 2>/tmp/fsck.err; then
            err_msg="git fsck --connectivity-only failed for $repo_dir: $(cat /tmp/fsck.err)"
            break
          fi
          repo_count=$((repo_count + 1))
        fi
      done < /tmp/repos.list
      if [ -z "$err_msg" ]; then
        detail="restored $file_count file(s) and verified $repo_count bare git repo(s) with git fsck --connectivity-only"
      fi
    else
      detail="restored $file_count file(s) from $snap"
    fi
  fi

  rm -rf /tmp/restore-dir

  printf '%s{"projectSlug":"%s","component":"%s","dirName":"%s","snapshotId":"%s","restoredFiles":%s,"verifiedRepos":%s,"detail":"%s","error":"%s"}\n' \
    "` + restoreResultPrefix + `" \
    "$(json_esc "$proj")" \
    "$(json_esc "$comp")" \
    "$(json_esc "$dir_name")" \
    "$(json_esc "$snap")" \
    "$file_count" \
    "$repo_count" \
    "$(json_esc "$detail")" \
    "$(json_esc "$err_msg")"
done
`
}

// ParseRestoreDBOutcomes extracts per-DB structured JSON outcomes from container stdout,
// synthesizing a failure outcome for any requested item missing from stdout.
func ParseRestoreDBOutcomes(stdout string, reqs []RestoreDBRequest) []RestoreDBTestOutcome {
	type key struct{ proj, comp, db, snap string }
	parsed := make(map[key]RestoreDBTestOutcome, len(reqs))
	for _, line := range strings.Split(stdout, "\n") {
		trimmed := strings.TrimSpace(line)
		if !strings.HasPrefix(trimmed, restoreResultPrefix) {
			continue
		}
		payload := strings.TrimPrefix(trimmed, restoreResultPrefix)
		var out RestoreDBTestOutcome
		if err := json.Unmarshal([]byte(payload), &out); err != nil {
			continue
		}
		parsed[key{out.ProjectSlug, out.Component, out.Database, out.SnapshotID}] = out
	}
	results := make([]RestoreDBTestOutcome, 0, len(reqs))
	for _, req := range reqs {
		k := key{req.ProjectSlug, req.Component, req.Database, req.SnapshotID}
		if out, ok := parsed[k]; ok {
			results = append(results, out)
			continue
		}
		results = append(results, RestoreDBTestOutcome{
			ProjectSlug:         req.ProjectSlug,
			Component:           req.Component,
			Database:            req.Database,
			SnapshotID:          req.SnapshotID,
			ExcludedTablesEmpty: false,
			Error:               fmt.Sprintf("restore.db container produced no outcome for %s/%s:%s@%s", req.ProjectSlug, req.Component, req.Database, req.SnapshotID),
		})
	}
	return results
}

// ParseRestoreFilesOutcomes extracts per-directory structured JSON outcomes from container stdout,
// synthesizing a failure outcome for any requested item missing from stdout.
func ParseRestoreFilesOutcomes(stdout string, reqs []RestoreFilesRequest) []RestoreFilesTestOutcome {
	type key struct{ proj, comp, dir, snap string }
	parsed := make(map[key]RestoreFilesTestOutcome, len(reqs))
	for _, line := range strings.Split(stdout, "\n") {
		trimmed := strings.TrimSpace(line)
		if !strings.HasPrefix(trimmed, restoreResultPrefix) {
			continue
		}
		payload := strings.TrimPrefix(trimmed, restoreResultPrefix)
		var out RestoreFilesTestOutcome
		if err := json.Unmarshal([]byte(payload), &out); err != nil {
			continue
		}
		parsed[key{out.ProjectSlug, out.Component, out.DirName, out.SnapshotID}] = out
	}
	results := make([]RestoreFilesTestOutcome, 0, len(reqs))
	for _, req := range reqs {
		k := key{req.ProjectSlug, req.Component, req.DirName, req.SnapshotID}
		if out, ok := parsed[k]; ok {
			results = append(results, out)
			continue
		}
		results = append(results, RestoreFilesTestOutcome{
			ProjectSlug: req.ProjectSlug,
			Component:   req.Component,
			DirName:     req.DirName,
			SnapshotID:  req.SnapshotID,
			Error:       fmt.Sprintf("restore.files container produced no outcome for %s/%s:%s@%s", req.ProjectSlug, req.Component, req.DirName, req.SnapshotID),
		})
	}
	return results
}
