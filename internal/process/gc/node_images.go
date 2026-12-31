package gc

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"
)

// NodeResourcesPath is the disk usage endpoint of nodes-control.
const NodeResourcesPath = "/nodes/api/resources"

func sortedTags(tags []agentImageTag) []agentImageTag {
	out := append([]agentImageTag{}, tags...)
	slices.SortFunc(out, func(a, b agentImageTag) int { return strings.Compare(a.Image+":"+a.Version, b.Image+":"+b.Version) })
	return slices.Compact(out)
}

func sortedNames(names []string) []string {
	out := append([]string{}, names...)
	slices.Sort(out)
	return slices.Compact(out)
}

// nodeImages builds the member nodeImages sent to qits-artifacts from pins.agent-images
// (GET /nodes/api/pins/images) alone (qits-6069).
func nodeImages(agents json.RawMessage, now time.Time) (json.RawMessage, bool) {
	if len(agents) == 0 {
		return nil, false
	}
	wanted, err := readAgentImages(agents)
	if err != nil {
		return nil, false
	}
	generatedAt := now.UTC()
	if wanted.GeneratedAt != nil && !wanted.GeneratedAt.IsZero() {
		generatedAt = wanted.GeneratedAt.UTC()
	}
	digests := make([]string, 0, len(wanted.Digests))
	for _, d := range wanted.Digests {
		digests = append(digests, d.Digest)
	}
	out, err := json.Marshal(struct {
		GeneratedAt time.Time       `json:"generatedAt"`
		Pins        []agentImageTag `json:"pins"`
		Digests     []string        `json:"digests"`
	}{generatedAt, sortedTags(wanted.Pins), sortedNames(digests)})
	return out, err == nil
}

// NodesDiskUsage summarises GET /nodes/api/resources: the file systems of every node.
func NodesDiskUsage(raw json.RawMessage) string {
	var nodes []struct {
		Target      string `json:"target"`
		State       string `json:"state"`
		AgeSeconds  *int64 `json:"ageSeconds"`
		FileSystems []struct {
			MountPoint     string `json:"mountPoint"`
			SizeBytes      int64  `json:"sizeBytes"`
			AvailableBytes int64  `json:"availableBytes"`
		} `json:"fileSystems"`
	}
	if json.Unmarshal(raw, &nodes) != nil || len(nodes) == 0 {
		return "no usage figures in the answer"
	}
	parts := make([]string, 0, len(nodes))
	for _, n := range nodes {
		var disks []string
		for _, f := range n.FileSystems {
			disks = append(disks, fmt.Sprintf("%s %s of %s free", f.MountPoint, Bytes(f.AvailableBytes), Bytes(f.SizeBytes)))
		}
		line := n.Target + ": " + strings.Join(disks, ", ")
		if len(disks) == 0 {
			line = n.Target + ": no figures"
		} else if n.State != "current" && n.AgeSeconds != nil {
			line += fmt.Sprintf(" (%s ago)", time.Duration(*n.AgeSeconds)*time.Second)
		}
		parts = append(parts, line)
	}
	return strings.Join(parts, "; ")
}
