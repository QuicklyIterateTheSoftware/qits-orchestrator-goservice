package restoretest

import (
	"context"
	"fmt"
	"math"
	"sort"
	"strings"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/nodescontrol"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/peer"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/backup"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/store"
)

const (
	giB                  int64 = 1 << 30
	scratchOverheadBytes int64 = 1 * giB
	minScratchFloorBytes int64 = 2 * giB
	dbScratchMultiplier        = 2.0
	dirScratchMultiplier       = 1.25
)

// BackupSizeReader is the narrow subset of store.BackupStore needed to estimate scratch disk requirements.
type BackupSizeReader interface {
	ListAllItems(ctx context.Context) ([]store.BackupItem, error)
	ListActiveSnapshots(ctx context.Context) ([]store.BackupSnapshot, error)
}

// ShortfallSetter tracks the live 0/1 disk-shortfall gauge state.
type ShortfallSetter interface {
	Set(shortfall bool)
}

// ScratchEstimate summarizes the measured backup sizes and computed scratch space need.
type ScratchEstimate struct {
	MaxDBBytes           int64 `json:"maxDbBytes"`
	MaxDirBytes          int64 `json:"maxDirBytes"`
	RequiredScratchBytes int64 `json:"requiredScratchBytes"`
}

// CandidateDiskStatus describes one eligible online restore-test node's disk pre-flight status.
type CandidateDiskStatus struct {
	NodeID         string `json:"nodeId"`
	Target         string `json:"target"`
	IsBackupHost   bool   `json:"isBackupHost"`
	MountPoint     string `json:"mountPoint,omitempty"`
	SizeBytes      int64  `json:"sizeBytes"`
	AvailableBytes int64  `json:"availableBytes"`
	ReserveBytes   int64  `json:"reserveBytes"`
	NeededBytes    int64  `json:"neededBytes"`
	ShortfallBytes int64  `json:"shortfallBytes"`
	Qualifies      bool   `json:"qualifies"`
	Reason         string `json:"reason,omitempty"`
}

// PreflightResult is the full outcome of evaluating restore-test node eligibility and disk space.
type PreflightResult struct {
	BackupHost          string                `json:"backupHost,omitempty"`
	Scratch             ScratchEstimate       `json:"scratch"`
	OnlineEligibleCount int                   `json:"onlineEligibleCount"`
	Candidates          []CandidateDiskStatus `json:"candidates"`
	Qualifying          []CandidateDiskStatus `json:"qualifying"`
	SelectedNode        string                `json:"selectedNode,omitempty"`
	DiskShortfall       bool                  `json:"diskShortfall"`
}

// ComputeRequiredScratchFrom calculates required scratch bytes from recorded items and active snapshots:
//   - maxDBBytes = max(data_bytes, latest_snapshot.size_bytes) across active DB items
//   - maxDirBytes = max(data_bytes, latest_snapshot.size_bytes) across active directory items
//   - requiredScratchBytes = max(ceil(maxDBBytes * 2.0), ceil(maxDirBytes * 1.25)) + 1 GiB (floor 2 GiB)
func ComputeRequiredScratchFrom(items []store.BackupItem, snapshots []store.BackupSnapshot) ScratchEstimate {
	type itemKey struct{ project, component, kind, name string }

	latestSnapSize := make(map[itemKey]int64)
	for _, s := range snapshots {
		k := itemKey{s.ProjectSlug, s.Component, s.Kind, s.ItemName}
		// ListActiveSnapshots is ordered newest-first; keep the first (newest) snapshot per item.
		if _, seen := latestSnapSize[k]; !seen {
			latestSnapSize[k] = s.SizeBytes
		}
	}

	seenItems := make(map[itemKey]bool)
	var maxDB, maxDir int64

	record := func(kind string, size int64) {
		switch kind {
		case backup.ItemKindDatabase:
			if size > maxDB {
				maxDB = size
			}
		case backup.ItemKindDirectory:
			if size > maxDir {
				maxDir = size
			}
		}
	}

	for _, it := range items {
		k := itemKey{it.ProjectSlug, it.Component, it.Kind, it.Name}
		snapSize, hasSnap := latestSnapSize[k]
		if !it.BackedUp && !hasSnap {
			continue
		}
		seenItems[k] = true
		size := it.DataBytes
		if snapSize > size {
			size = snapSize
		}
		record(it.Kind, size)
	}

	for k, snapSize := range latestSnapSize {
		if seenItems[k] {
			continue
		}
		record(k.kind, snapSize)
	}

	dbNeed := int64(math.Ceil(float64(maxDB) * dbScratchMultiplier))
	dirNeed := int64(math.Ceil(float64(maxDir) * dirScratchMultiplier))
	req := dbNeed
	if dirNeed > req {
		req = dirNeed
	}
	req += scratchOverheadBytes
	if req < minScratchFloorBytes {
		req = minScratchFloorBytes
	}

	return ScratchEstimate{
		MaxDBBytes:           maxDB,
		MaxDirBytes:          maxDir,
		RequiredScratchBytes: req,
	}
}

// ComputeRequiredScratch loads backup items and active snapshots from reader and computes scratch need.
func ComputeRequiredScratch(ctx context.Context, reader BackupSizeReader) (ScratchEstimate, error) {
	if reader == nil {
		return ComputeRequiredScratchFrom(nil, nil), nil
	}
	items, err := reader.ListAllItems(ctx)
	if err != nil {
		return ScratchEstimate{}, fmt.Errorf("list backup items for scratch estimate: %w", err)
	}
	snaps, err := reader.ListActiveSnapshots(ctx)
	if err != nil {
		return ScratchEstimate{}, fmt.Errorf("list active snapshots for scratch estimate: %w", err)
	}
	return ComputeRequiredScratchFrom(items, snaps), nil
}

// ComputeReserve computes max(reserveFloor, ceil(fsSizeBytes * reserveRatio)).
func ComputeReserve(fsSizeBytes, reserveFloor int64, reserveRatio float64) int64 {
	if reserveFloor < 0 {
		reserveFloor = 0
	}
	if reserveRatio < 0 {
		reserveRatio = 0
	}
	ratioBytes := int64(math.Ceil(float64(fsSizeBytes) * reserveRatio))
	if ratioBytes > reserveFloor {
		return ratioBytes
	}
	return reserveFloor
}

// EvaluatePreflight queries nodes-control for eligible restore-test nodes, node health/maintenance,
// and live filesystem availability, then ranks qualifying nodes (preferring non-backup-host, then most free disk).
func EvaluatePreflight(
	ctx context.Context,
	cfg config.RestoreTestConfig,
	peers peer.Client,
	sizes BackupSizeReader,
	preferredNode string,
) (PreflightResult, error) {
	if peers == nil {
		return PreflightResult{}, fmt.Errorf("nodes-control peer client is not configured")
	}

	scratch, err := ComputeRequiredScratch(ctx, sizes)
	if err != nil {
		return PreflightResult{}, err
	}

	backupResp, err := nodescontrol.GetBackup(ctx, peers)
	if err != nil {
		return PreflightResult{}, err
	}
	nodes, err := nodescontrol.ListNodes(ctx, peers)
	if err != nil {
		return PreflightResult{}, err
	}
	resources, err := nodescontrol.ListResources(ctx, peers)
	if err != nil {
		return PreflightResult{}, err
	}

	nodeByID := make(map[string]nodescontrol.Node, len(nodes))
	nodeByTarget := make(map[string]nodescontrol.Node, len(nodes))
	for _, n := range nodes {
		if n.ID != "" {
			nodeByID[n.ID] = n
		}
		if n.Target != "" {
			nodeByTarget[n.Target] = n
		}
	}

	resByID := make(map[string]nodescontrol.NodeResources, len(resources))
	resByTarget := make(map[string]nodescontrol.NodeResources, len(resources))
	for _, r := range resources {
		if r.NodeID != "" {
			resByID[r.NodeID] = r
		}
		if r.Target != "" {
			resByTarget[r.Target] = r
		}
	}

	backupHostTarget := ""
	if backupResp.BackupHost != nil {
		backupHostTarget = strings.TrimSpace(backupResp.BackupHost.Target)
	}

	out := PreflightResult{
		BackupHost: backupHostTarget,
		Scratch:    scratch,
	}

	for _, cand := range backupResp.RestoreTestNodes {
		if !cand.Online || !cand.DockerReady {
			continue
		}
		node, ok := nodeByID[cand.NodeID]
		if !ok {
			node, ok = nodeByTarget[cand.Target]
		}
		if !ok {
			continue
		}
		if !node.Capabilities.Docker || node.Maintenance != nil || node.Health != nil {
			continue
		}

		out.OnlineEligibleCount++
		status := CandidateDiskStatus{
			NodeID:       cand.NodeID,
			Target:       cand.Target,
			IsBackupHost: backupHostTarget != "" && cand.Target == backupHostTarget,
		}

		res, hasRes := resByID[cand.NodeID]
		if !hasRes {
			res, hasRes = resByTarget[cand.Target]
		}
		if !hasRes || res.State != "current" {
			state := "missing"
			if hasRes && res.State != "" {
				state = res.State
			}
			status.Reason = fmt.Sprintf("resources state is %s (need current)", state)
			out.Candidates = append(out.Candidates, status)
			continue
		}

		fs, hasFS := nodescontrol.DockerFileSystem(res)
		if !hasFS {
			status.Reason = "no filesystem mount matching /var/lib/docker or /"
			out.Candidates = append(out.Candidates, status)
			continue
		}

		reserve := ComputeReserve(fs.SizeBytes, cfg.DiskReserveBytes, cfg.DiskReserveRatio)
		needed := scratch.RequiredScratchBytes + reserve
		status.MountPoint = fs.MountPoint
		status.SizeBytes = fs.SizeBytes
		status.AvailableBytes = fs.AvailableBytes
		status.ReserveBytes = reserve
		status.NeededBytes = needed
		if fs.AvailableBytes >= needed {
			status.Qualifies = true
			out.Qualifying = append(out.Qualifying, status)
		} else {
			status.ShortfallBytes = needed - fs.AvailableBytes
			status.Reason = fmt.Sprintf("short by %s on %s", formatBytes(status.ShortfallBytes), fs.MountPoint)
		}
		out.Candidates = append(out.Candidates, status)
	}

	SortQualifyingCandidates(out.Qualifying)

	preferred := strings.TrimSpace(preferredNode)
	if preferred != "" {
		for _, q := range out.Qualifying {
			if q.Target == preferred {
				out.SelectedNode = q.Target
				break
			}
		}
	}
	if out.SelectedNode == "" && len(out.Qualifying) > 0 {
		out.SelectedNode = out.Qualifying[0].Target
	}

	out.DiskShortfall = out.OnlineEligibleCount > 0 && len(out.Qualifying) == 0
	return out, nil
}

// SortQualifyingCandidates orders qualifying nodes preferring non-backup-host,
// then highest available disk space, then target name ascending.
func SortQualifyingCandidates(candidates []CandidateDiskStatus) {
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].IsBackupHost != candidates[j].IsBackupHost {
			return !candidates[i].IsBackupHost
		}
		if candidates[i].AvailableBytes != candidates[j].AvailableBytes {
			return candidates[i].AvailableBytes > candidates[j].AvailableBytes
		}
		return candidates[i].Target < candidates[j].Target
	})
}

// ShortfallMessage returns a diagnostic warning describing the required scratch space,
// safety reserve, and each candidate node's available space and shortfall.
func (r PreflightResult) ShortfallMessage() string {
	parts := make([]string, 0, len(r.Candidates))
	for _, c := range r.Candidates {
		if c.MountPoint == "" {
			parts = append(parts, fmt.Sprintf("%s: %s", c.Target, c.Reason))
			continue
		}
		parts = append(parts, fmt.Sprintf(
			"%s (%s): available %s, reserve %s, needed %s, shortfall %s",
			c.Target, c.MountPoint,
			formatBytes(c.AvailableBytes),
			formatBytes(c.ReserveBytes),
			formatBytes(c.NeededBytes),
			formatBytes(c.ShortfallBytes),
		))
	}
	return fmt.Sprintf(
		"no eligible restore-test node meets disk pre-flight (required scratch %s): %s",
		formatBytes(r.Scratch.RequiredScratchBytes),
		strings.Join(parts, "; "),
	)
}

func formatBytes(b int64) string {
	const (
		kiB = 1024
		miB = 1024 * kiB
		gB  = 1024 * miB
	)
	switch {
	case b >= gB:
		return fmt.Sprintf("%.2f GiB", float64(b)/float64(gB))
	case b >= miB:
		return fmt.Sprintf("%.1f MiB", float64(b)/float64(miB))
	case b >= kiB:
		return fmt.Sprintf("%.1f KiB", float64(b)/float64(kiB))
	default:
		return fmt.Sprintf("%d B", b)
	}
}
