package backup

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/peer"
)

const (
	nodesContainersBasePath  = "/nodes/api/containers"
	nodesBackupConsumer      = "qits-orchestrator"
	nodesBackupMemoryMb      = int32(512)
	defaultNodesPollInterval = 2 * time.Second
	nodesGiveUpTimeout       = 30 * time.Second
	nodesMaxLogPages         = 100
	nodesLogPageLimit        = 1000
	nodesErrorTailMaxChars   = 2048
)

// NodesContainerRequest is the request body of PUT /nodes/api/containers/{container}.
type NodesContainerRequest struct {
	Consumer         string                    `json:"consumer"`
	Reference        string                    `json:"reference,omitempty"`
	Node             string                    `json:"node,omitempty"`
	MemoryMb         int32                     `json:"memoryMb"`
	Image            string                    `json:"image"`
	RegistryLogin    *NodesRegistryLogin       `json:"registryLogin,omitempty"`
	Command          []string                  `json:"command,omitempty"`
	User             string                    `json:"user,omitempty"`
	DropCapabilities bool                      `json:"dropCapabilities,omitempty"`
	NoNewPrivileges  bool                      `json:"noNewPrivileges,omitempty"`
	Environment      map[string]string         `json:"environment,omitempty"`
	Secrets          map[string]string         `json:"secrets,omitempty"`
	Restart          *NodesContainerRestart    `json:"restart,omitempty"`
	Job              bool                      `json:"job,omitempty"`
	Directories      []NodesContainerDirectory `json:"directories,omitempty"`
}

// NodesRegistryLogin holds registry pull credentials for a nodes-control container.
type NodesRegistryLogin struct {
	Username string `json:"username"`
	Password string `json:"password"`
}

// NodesContainerRestart configures Docker's restart policy on a nodes-control container.
type NodesContainerRestart struct {
	Policy string `json:"policy"`
}

// NodesContainerDirectory mounts a host directory under /srv/<project>/<component>/<name>.
type NodesContainerDirectory struct {
	Source   string `json:"source"`
	Path     string `json:"path"`
	ReadOnly bool   `json:"readOnly,omitempty"`
}

// NodesContainerState is the subset of Container returned by PUT/GET/DELETE /nodes/api/containers/{id}.
type NodesContainerState struct {
	ID          string  `json:"id"`
	State       string  `json:"state"`
	ExitCode    *int32  `json:"exitCode"`
	OutOfMemory bool    `json:"outOfMemory"`
	Problem     *string `json:"problem"`
}

// NodesContainerLogLine is one line in ContainerLogs.
type NodesContainerLogLine struct {
	At     time.Time `json:"at"`
	Stream string    `json:"stream"`
	Text   string    `json:"text"`
}

// NodesContainerLogs is the response of GET /nodes/api/containers/{id}/logs.
type NodesContainerLogs struct {
	Lines      []NodesContainerLogLine `json:"lines"`
	NextCursor *string                 `json:"nextCursor"`
	Problem    *string                 `json:"problem"`
}

// PutNodesContainer sends PUT /nodes/api/containers/{id} to nodes-control.
func PutNodesContainer(ctx context.Context, peers peer.Client, containerID string, req NodesContainerRequest) (NodesContainerState, error) {
	raw, err := json.Marshal(req)
	if err != nil {
		return NodesContainerState{}, fmt.Errorf("marshal nodes container request: %w", err)
	}
	body := string(raw)
	path := fmt.Sprintf("%s/%s", nodesContainersBasePath, url.PathEscape(containerID))
	ex := peers.Put(ctx, peer.TargetNodes, path, &body)
	return decodeNodesContainer(ex, "put container")
}

// GetNodesContainer reads GET /nodes/api/containers/{id} from nodes-control.
func GetNodesContainer(ctx context.Context, peers peer.Client, containerID string) (NodesContainerState, error) {
	path := fmt.Sprintf("%s/%s", nodesContainersBasePath, url.PathEscape(containerID))
	ex := peers.Get(ctx, peer.TargetNodes, path)
	return decodeNodesContainer(ex, "get container")
}

// GetNodesContainerLogs reads one page of GET /nodes/api/containers/{id}/logs from nodes-control.
func GetNodesContainerLogs(ctx context.Context, peers peer.Client, containerID, cursor string, limit int) (NodesContainerLogs, error) {
	path := fmt.Sprintf("%s/%s/logs", nodesContainersBasePath, url.PathEscape(containerID))
	q := url.Values{}
	if cursor != "" {
		q.Set("cursor", cursor)
	}
	if limit > 0 {
		q.Set("limit", fmt.Sprintf("%d", limit))
	}
	if enc := q.Encode(); enc != "" {
		path += "?" + enc
	}
	ex := peers.Get(ctx, peer.TargetNodes, path)
	if ex.Answer.Error != nil {
		return NodesContainerLogs{}, fmt.Errorf("get container logs: %s", *ex.Answer.Error)
	}
	if !ex.Answer.OK() {
		status := 0
		if ex.Answer.HTTPStatus != nil {
			status = *ex.Answer.HTTPStatus
		}
		return NodesContainerLogs{}, fmt.Errorf("get container logs: %s answered HTTP %d (%s)", ex.Call.URL, status, trimAnswerBody(ex.Answer.Body))
	}
	var logs NodesContainerLogs
	if err := json.Unmarshal(ex.Answer.RawJSON, &logs); err != nil {
		return NodesContainerLogs{}, fmt.Errorf("decode container logs: %w", err)
	}
	return logs, nil
}

// GiveUpNodesContainer sends DELETE /nodes/api/containers/{id} to nodes-control.
func GiveUpNodesContainer(ctx context.Context, peers peer.Client, containerID string) error {
	path := fmt.Sprintf("%s/%s", nodesContainersBasePath, url.PathEscape(containerID))
	ex := peers.Delete(ctx, peer.TargetNodes, path)
	if ex.Answer.Error != nil {
		return fmt.Errorf("give up container %s: %s", containerID, *ex.Answer.Error)
	}
	if ex.Answer.HTTPStatus != nil && *ex.Answer.HTTPStatus == 404 {
		return nil
	}
	if !ex.Answer.OK() {
		status := 0
		if ex.Answer.HTTPStatus != nil {
			status = *ex.Answer.HTTPStatus
		}
		return fmt.Errorf("give up container %s: %s answered HTTP %d", containerID, ex.Call.URL, status)
	}
	return nil
}

func decodeNodesContainer(ex peer.Exchange, op string) (NodesContainerState, error) {
	if ex.Answer.Error != nil {
		return NodesContainerState{}, fmt.Errorf("%s: %s", op, *ex.Answer.Error)
	}
	if !ex.Answer.OK() {
		status := 0
		if ex.Answer.HTTPStatus != nil {
			status = *ex.Answer.HTTPStatus
		}
		return NodesContainerState{}, fmt.Errorf("%s: %s answered HTTP %d (%s)", op, ex.Call.URL, status, trimAnswerBody(ex.Answer.Body))
	}
	var st NodesContainerState
	if err := json.Unmarshal(ex.Answer.RawJSON, &st); err != nil {
		return NodesContainerState{}, fmt.Errorf("decode %s: %w", op, err)
	}
	return st, nil
}

func trimAnswerBody(body *string) string {
	if body == nil {
		return ""
	}
	s := strings.TrimSpace(*body)
	if len(s) > 512 {
		return s[:512] + "…"
	}
	return s
}

type nodesJobSpec struct {
	Node             string
	Reference        string
	MemoryMb         int32
	User             string
	DropCapabilities bool
	NoNewPrivileges  bool
	Command          []string
	WrapMTLS         bool
	Environment      map[string]string
	Directories      []NodesContainerDirectory
}

func (r *ExecRunner) backupDirectoryOnNode(ctx context.Context, req BackupDirectoryRequest, resticArgs []string) (BackupDirectoryResult, error) {
	reference := fmt.Sprintf("backup %s/%s/%s", req.ProjectSlug, req.Component, req.DirName)
	cmd := append([]string{"restic"}, resticArgs...)
	stdout, _, err := r.runNodesContainerJob(ctx, nodesJobSpec{
		Node:      req.Node,
		Reference: reference,
		MemoryMb:  nodesBackupMemoryMb,
		Command:   cmd,
		WrapMTLS:  true,
		Environment: map[string]string{
			"RESTIC_CACHE_DIR": "/tmp/restic-cache",
		},
		Directories: []NodesContainerDirectory{
			{
				Source:   req.HostPath,
				Path:     req.HostPath,
				ReadOnly: true,
			},
		},
	})
	if err != nil {
		return BackupDirectoryResult{}, fmt.Errorf("restic backup %s on %s: %w", req.HostPath, req.Node, err)
	}
	snapID, sizeBytes, dataAdded, err := parseResticBackupSummary([]byte(stdout))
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

// ValidateRestoreHostPath ensures a node restore directory path is an exact mounted
// directory under /srv/<project>/<component>/<dir> so `restic restore <id>:<dir> --target <dir> --delete`
// can never prune outside the component's managed directory.
func ValidateRestoreHostPath(projectSlug, component, hostPath string) (string, error) {
	raw := strings.TrimSpace(hostPath)
	if raw == "" {
		return "", fmt.Errorf("empty hostPath for directory %s/%s", projectSlug, component)
	}
	if strings.Contains(raw, "..") {
		return "", fmt.Errorf("unsafe restore hostPath %q: must not contain '..'", hostPath)
	}
	clean := filepath.Clean(raw)
	if !filepath.IsAbs(clean) || clean == "/" {
		return "", fmt.Errorf("unsafe restore hostPath %q: must be an absolute non-root path", hostPath)
	}
	if projectSlug != "" && component != "" {
		prefix := "/srv/" + projectSlug + "/" + component + "/"
		if !strings.HasPrefix(clean, prefix) || len(clean) <= len(prefix) {
			return "", fmt.Errorf("unsafe restore hostPath %q: must be under %s", hostPath, prefix)
		}
		return clean, nil
	}
	if !strings.HasPrefix(clean, "/srv/") || len(clean) <= len("/srv/") {
		return "", fmt.Errorf("unsafe restore hostPath %q: must be under /srv/", hostPath)
	}
	return clean, nil
}

func (r *ExecRunner) restoreDirectoryOnNode(ctx context.Context, req RestoreLiveDirRequest) (RestoreLiveDirResult, error) {
	dirPath, err := ValidateRestoreHostPath(req.ProjectSlug, req.Component, req.HostPath)
	if err != nil {
		return RestoreLiveDirResult{}, err
	}
	reference := fmt.Sprintf("restore %s/%s/%s", req.ProjectSlug, req.Component, req.DirName)
	cmd := []string{"restic", "restore", req.SnapshotID + ":" + dirPath, "--target", dirPath, "--delete"}
	if _, _, err := r.runNodesContainerJob(ctx, nodesJobSpec{
		Node:      req.Node,
		Reference: reference,
		MemoryMb:  nodesBackupMemoryMb,
		Command:   cmd,
		WrapMTLS:  true,
		Environment: map[string]string{
			"RESTIC_CACHE_DIR": "/tmp/restic-cache",
		},
		Directories: []NodesContainerDirectory{
			{
				Source:   dirPath,
				Path:     dirPath,
				ReadOnly: false,
			},
		},
	}); err != nil {
		return RestoreLiveDirResult{}, fmt.Errorf("restic restore %s on %s: %w", req.SnapshotID, req.Node, err)
	}
	return RestoreLiveDirResult{
		Detail: fmt.Sprintf("restored directory %s (%s) on %s from snapshot %s", req.DirName, dirPath, req.Node, req.SnapshotID),
	}, nil
}

func (r *ExecRunner) runNodesContainerJob(ctx context.Context, spec nodesJobSpec) (stdout, stderr string, err error) {
	if r.Peers == nil {
		return "", "", fmt.Errorf("nodes-control peer client is not configured")
	}
	image := strings.TrimSpace(r.BackupCfg.RunnerImage)
	if image == "" {
		return "", "", fmt.Errorf("QITS_BACKUP_RUNNER_IMAGE is not configured")
	}
	repo, err := r.ResolveRepository(ctx)
	if err != nil {
		return "", "", err
	}
	secrets, err := r.resticSecretsFor(ctx, repo)
	if err != nil {
		return "", "", err
	}

	command := spec.Command
	if spec.WrapMTLS && (secrets[envResticTLSClientCertPEM] != "" || secrets[envResticCACertPEM] != "") {
		command = append([]string{"/bin/sh", "-eu", "-c", MTLSShellPreamble + "\nexec \"$@\"", "--"}, command...)
	}

	var login *NodesRegistryLogin
	if r.RegistryLogin != nil && strings.Contains(image, "registry.qits.") {
		login = r.RegistryLogin
	}

	memMb := spec.MemoryMb
	if memMb <= 0 {
		memMb = nodesBackupMemoryMb
	}

	containerID := uuid.NewString()
	req := NodesContainerRequest{
		Consumer:         nodesBackupConsumer,
		Reference:        spec.Reference,
		Node:             spec.Node,
		MemoryMb:         memMb,
		Image:            image,
		RegistryLogin:    login,
		Command:          command,
		User:             spec.User,
		DropCapabilities: spec.DropCapabilities,
		NoNewPrivileges:  spec.NoNewPrivileges,
		Environment:      spec.Environment,
		Secrets:          secrets,
		Restart:          &NodesContainerRestart{Policy: "no"},
		Job:              true,
		Directories:      spec.Directories,
	}

	st, err := PutNodesContainer(ctx, r.Peers, containerID, req)
	if err != nil {
		return "", "", err
	}
	defer func() {
		bgCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), nodesGiveUpTimeout)
		defer cancel()
		_ = GiveUpNodesContainer(bgCtx, r.Peers, containerID)
	}()

	poll := r.PollInterval
	if poll <= 0 {
		poll = defaultNodesPollInterval
	}

	for !isTerminalContainerState(st.State) {
		select {
		case <-ctx.Done():
			return "", "", ctx.Err()
		case <-time.After(poll):
		}
		st, err = GetNodesContainer(ctx, r.Peers, containerID)
		if err != nil {
			return "", "", err
		}
	}

	stdout, stderr, logsErr := collectNodesContainerLogs(ctx, r.Peers, containerID)
	if st.State != "exited" {
		detail := fmt.Sprintf("container %s ended in state %s", containerID, st.State)
		if st.OutOfMemory {
			detail += " (out of memory)"
		}
		if st.Problem != nil && strings.TrimSpace(*st.Problem) != "" {
			detail += ": " + strings.TrimSpace(*st.Problem)
		}
		if tail := errorTail(stderr, stdout); tail != "" {
			detail += " | " + tail
		}
		return stdout, stderr, fmt.Errorf("%s", detail)
	}
	if st.ExitCode == nil || *st.ExitCode != 0 {
		code := int32(-1)
		if st.ExitCode != nil {
			code = *st.ExitCode
		}
		detail := fmt.Sprintf("container %s exited with code %d", containerID, code)
		if st.OutOfMemory {
			detail += " (out of memory)"
		}
		if tail := errorTail(stderr, stdout); tail != "" {
			detail += ": " + tail
		} else if logsErr != nil {
			detail += fmt.Sprintf(" (logs unavailable: %v)", logsErr)
		}
		return stdout, stderr, fmt.Errorf("%s", detail)
	}
	if logsErr != nil {
		return stdout, stderr, logsErr
	}
	return stdout, stderr, nil
}

func isTerminalContainerState(state string) bool {
	switch state {
	case "exited", "failed", "gone", "node-away", "stopped":
		return true
	default:
		return false
	}
}

func collectNodesContainerLogs(ctx context.Context, peers peer.Client, containerID string) (stdout, stderr string, err error) {
	var outLines, errLines []string
	cursor := ""
	for page := 0; page < nodesMaxLogPages; page++ {
		resp, err := GetNodesContainerLogs(ctx, peers, containerID, cursor, nodesLogPageLimit)
		if err != nil {
			return strings.Join(outLines, "\n"), strings.Join(errLines, "\n"), err
		}
		for _, line := range resp.Lines {
			if line.Stream == "stderr" {
				errLines = append(errLines, line.Text)
			} else {
				outLines = append(outLines, line.Text)
			}
		}
		if len(resp.Lines) < nodesLogPageLimit || resp.NextCursor == nil || *resp.NextCursor == "" || *resp.NextCursor == cursor {
			break
		}
		cursor = *resp.NextCursor
	}
	return strings.Join(outLines, "\n"), strings.Join(errLines, "\n"), nil
}

func (r *ExecRunner) resticSecretsFor(ctx context.Context, repo string) (map[string]string, error) {
	secrets := make(map[string]string, 4)
	if trimmed := strings.TrimSpace(repo); trimmed != "" {
		secrets["RESTIC_REPOSITORY"] = trimmed
	}
	if pw := strings.TrimSpace(r.BackupCfg.Password); pw != "" {
		secrets["RESTIC_PASSWORD"] = pw
	} else if pf := strings.TrimSpace(r.BackupCfg.PasswordFile); pf != "" {
		raw, err := os.ReadFile(pf)
		if err != nil {
			return nil, fmt.Errorf("read restic password file %s: %w", pf, err)
		}
		if trimmed := strings.TrimSpace(string(raw)); trimmed != "" {
			secrets["RESTIC_PASSWORD"] = trimmed
		}
	}
	if IsHTTPSRepository(repo) {
		if r.WorkloadCert != nil {
			certPEM, err := r.WorkloadCert.CombinedPEM(ctx)
			if err != nil {
				return nil, err
			}
			secrets[envResticTLSClientCertPEM] = strings.TrimSpace(string(certPEM))
		}
		if caPEM := r.trustAnchorsPEM(); caPEM != "" {
			secrets[envResticCACertPEM] = caPEM
		}
	}
	return secrets, nil
}

func errorTail(stderr, stdout string) string {
	s := strings.TrimSpace(stderr)
	if s == "" {
		s = strings.TrimSpace(stdout)
	}
	if len(s) > nodesErrorTailMaxChars {
		return "…" + s[len(s)-nodesErrorTailMaxChars:]
	}
	return s
}
