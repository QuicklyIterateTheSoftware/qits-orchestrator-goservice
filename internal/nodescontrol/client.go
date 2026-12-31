// Package nodescontrol reads backup host topology, node health/maintenance state,
// and live disk resources from nodes-control via the shared peer.Client seam.
package nodescontrol

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"strings"
	"time"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/peer"
)

const (
	BackupPath    = "/nodes/api/backup"
	NodesPath     = "/nodes/api/nodes"
	ResourcesPath = "/nodes/api/resources"

	dockerMountTarget = "/var/lib/docker"
)

// ErrNotFound is returned when nodes-control answers HTTP 404 (for example,
// when an older nodes-control does not yet serve GET /nodes/api/backup).
var ErrNotFound = errors.New("nodes-control resource not found")

// BackupHost describes the node hosting the platform restic REST server.
type BackupHost struct {
	NodeID       string     `json:"nodeId"`
	Target       string     `json:"target"`
	URL          string     `json:"url"`
	Path         string     `json:"path"`
	State        string     `json:"state"`
	CertNotAfter *time.Time `json:"certNotAfter"`
	Problem      *string    `json:"problem"`
	ReportedAt   *time.Time `json:"reportedAt"`
}

// RestoreTestNode is one candidate node reported by GET /nodes/api/backup.
type RestoreTestNode struct {
	NodeID      string `json:"nodeId"`
	Target      string `json:"target"`
	Online      bool   `json:"online"`
	DockerReady bool   `json:"dockerReady"`
}

// BackupResponse is the response of GET /nodes/api/backup.
type BackupResponse struct {
	BackupHost       *BackupHost       `json:"backupHost"`
	RestoreTestNodes []RestoreTestNode `json:"restoreTestNodes"`
}

// NodeMaintenance is non-nil on GET /nodes/api/nodes when a node is in maintenance.
type NodeMaintenance struct {
	Reason *string `json:"reason"`
}

// NodeHealth is non-nil on GET /nodes/api/nodes when a node has an active health problem.
type NodeHealth struct {
	Reason string `json:"reason"`
}

// Node is the subset of GET /nodes/api/nodes used for restore-test eligibility.
type Node struct {
	ID            string           `json:"id"`
	Target        string           `json:"target"`
	JoinedAt      *time.Time       `json:"joinedAt"`
	LastContactAt *time.Time       `json:"lastContactAt"`
	Maintenance   *NodeMaintenance `json:"maintenance"`
	Health        *NodeHealth      `json:"health"`
	Capabilities  struct {
		Docker           bool       `json:"docker"`
		DockerReportedAt *time.Time `json:"dockerReportedAt"`
	} `json:"capabilities"`
}

// FileSystemUsage is one mounted filesystem entry of GET /nodes/api/resources.
type FileSystemUsage struct {
	MountPoint     string `json:"mountPoint"`
	SizeBytes      int64  `json:"sizeBytes"`
	AvailableBytes int64  `json:"availableBytes"`
}

// NodeResources is one node's live resource reading from GET /nodes/api/resources.
type NodeResources struct {
	NodeID      string            `json:"nodeId"`
	Target      string            `json:"target"`
	State       string            `json:"state"`
	AgeSeconds  *int64            `json:"ageSeconds"`
	FileSystems []FileSystemUsage `json:"fileSystems"`
}

// Client wraps a peer.Client for typed reads against nodes-control.
type Client struct {
	Peers peer.Client
}

// NewClient constructs a nodes-control client backed by peers.
func NewClient(peers peer.Client) *Client {
	return &Client{Peers: peers}
}

// GetBackup calls GET /nodes/api/backup.
func (c *Client) GetBackup(ctx context.Context) (BackupResponse, error) {
	return GetBackup(ctx, c.Peers)
}

// ListNodes calls GET /nodes/api/nodes.
func (c *Client) ListNodes(ctx context.Context) ([]Node, error) {
	return ListNodes(ctx, c.Peers)
}

// ListResources calls GET /nodes/api/resources.
func (c *Client) ListResources(ctx context.Context) ([]NodeResources, error) {
	return ListResources(ctx, c.Peers)
}

// GetBackup calls GET /nodes/api/backup via peers.
func GetBackup(ctx context.Context, peers peer.Client) (BackupResponse, error) {
	if peers == nil {
		return BackupResponse{}, errors.New("nodes-control peer client is not configured")
	}
	ex := peers.Get(ctx, peer.TargetNodes, BackupPath)
	if ex.Answer.Error != nil {
		return BackupResponse{}, fmt.Errorf("get nodes backup config: %s", *ex.Answer.Error)
	}
	if ex.Answer.HTTPStatus != nil && *ex.Answer.HTTPStatus == 404 {
		return BackupResponse{}, fmt.Errorf("get nodes backup config: %s: %w", ex.Call.URL, ErrNotFound)
	}
	if !ex.Answer.OK() {
		status := 0
		if ex.Answer.HTTPStatus != nil {
			status = *ex.Answer.HTTPStatus
		}
		return BackupResponse{}, fmt.Errorf("get nodes backup config: %s answered HTTP %d", ex.Call.URL, status)
	}
	var out BackupResponse
	if err := json.Unmarshal(ex.Answer.RawJSON, &out); err != nil {
		return BackupResponse{}, fmt.Errorf("decode nodes backup config: %w", err)
	}
	return out, nil
}

// ListNodes calls GET /nodes/api/nodes via peers.
func ListNodes(ctx context.Context, peers peer.Client) ([]Node, error) {
	if peers == nil {
		return nil, errors.New("nodes-control peer client is not configured")
	}
	ex := peers.Get(ctx, peer.TargetNodes, NodesPath)
	if ex.Answer.Error != nil {
		return nil, fmt.Errorf("list nodes: %s", *ex.Answer.Error)
	}
	if !ex.Answer.OK() {
		status := 0
		if ex.Answer.HTTPStatus != nil {
			status = *ex.Answer.HTTPStatus
		}
		return nil, fmt.Errorf("list nodes: %s answered HTTP %d", ex.Call.URL, status)
	}
	var out []Node
	if err := json.Unmarshal(ex.Answer.RawJSON, &out); err != nil {
		return nil, fmt.Errorf("decode nodes: %w", err)
	}
	return out, nil
}

// ListResources calls GET /nodes/api/resources via peers.
func ListResources(ctx context.Context, peers peer.Client) ([]NodeResources, error) {
	if peers == nil {
		return nil, errors.New("nodes-control peer client is not configured")
	}
	ex := peers.Get(ctx, peer.TargetNodes, ResourcesPath)
	if ex.Answer.Error != nil {
		return nil, fmt.Errorf("list node resources: %s", *ex.Answer.Error)
	}
	if !ex.Answer.OK() {
		status := 0
		if ex.Answer.HTTPStatus != nil {
			status = *ex.Answer.HTTPStatus
		}
		return nil, fmt.Errorf("list node resources: %s answered HTTP %d", ex.Call.URL, status)
	}
	var out []NodeResources
	if err := json.Unmarshal(ex.Answer.RawJSON, &out); err != nil {
		return nil, fmt.Errorf("decode node resources: %w", err)
	}
	return out, nil
}

// DockerFileSystem returns the filesystem backing /var/lib/docker using longest-prefix
// mount matching, falling back to /.
func DockerFileSystem(res NodeResources) (FileSystemUsage, bool) {
	var best FileSystemUsage
	bestLen := -1
	for _, fs := range res.FileSystems {
		mp := strings.TrimSpace(fs.MountPoint)
		if mp == "" {
			continue
		}
		clean := path.Clean(mp)
		matched := false
		switch {
		case clean == "/":
			matched = true
		case clean == dockerMountTarget:
			matched = true
		case strings.HasPrefix(dockerMountTarget, clean+"/"):
			matched = true
		}
		if matched && len(clean) > bestLen {
			best = fs
			bestLen = len(clean)
		}
	}
	return best, bestLen >= 0
}
