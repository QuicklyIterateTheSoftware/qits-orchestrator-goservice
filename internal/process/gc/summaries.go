package gc

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
)

// NamedClients is the max number of removed client ids / warnings / toggles named before "…".
const NamedClients = 5

// Bytes formats a byte count using SI powers of 1000 (matching docker system df and GcSummaries.bytes).
func Bytes(value int64) string {
	if value < 1000 {
		return fmt.Sprintf("%d B", value)
	}
	units := []string{"kB", "MB", "GB", "TB", "PB"}
	scaled := float64(value)
	unit := -1
	for scaled >= 1000 && unit < len(units)-1 {
		scaled /= 1000
		unit++
	}
	return fmt.Sprintf("%.1f %s", scaled, units[unit])
}

// DiskUsage summarises one target's GET /system/api/targets/{id}/docker/disk-usage: docker system
// df's rows {types:[{Type, TotalCount, Active, Size, Reclaimable}]}, sizes as docker prints them.
func DiskUsage(raw json.RawMessage) string {
	if len(raw) == 0 {
		return "no usage figures in the answer"
	}
	var doc struct {
		Types []struct {
			Type        string `json:"Type"`
			Size        string `json:"Size"`
			Reclaimable string `json:"Reclaimable"`
		} `json:"types"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil || len(doc.Types) == 0 {
		return "no usage figures in the answer"
	}
	parts := make([]string, 0, len(doc.Types))
	for _, row := range doc.Types {
		part := diskUsageLabel(row.Type) + " " + strings.TrimSpace(row.Size)
		// "1.4GB (66%)": the amount, without docker's share, so the line does not nest brackets.
		reclaimable := strings.TrimSpace(row.Reclaimable)
		if i := strings.Index(reclaimable, " ("); i >= 0 {
			reclaimable = reclaimable[:i]
		}
		if reclaimable != "" && !isZeroSize(reclaimable) {
			part += " (" + reclaimable + " reclaimable)"
		}
		parts = append(parts, part)
	}
	return strings.Join(parts, ", ")
}

func diskUsageLabel(dockerType string) string {
	switch dockerType {
	case "Local Volumes":
		return "volumes"
	default:
		return strings.ToLower(strings.TrimSpace(dockerType))
	}
}

func isZeroSize(size string) bool {
	return strings.TrimLeft(size, "0.") == "B"
}

// StoreUsage summarises GET /artifacts/api/store/summary.
func StoreUsage(raw json.RawMessage) string {
	if len(raw) == 0 {
		return "no store figures in the answer"
	}
	var doc struct {
		DiskTotalBytes int64 `json:"diskTotalBytes"`
		OciUnionBytes  int64 `json:"ociUnionBytes"`
		DocsBytes      int64 `json:"docsBytes"`
		SbomBytes      int64 `json:"sbomBytes"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return "no store figures in the answer"
	}
	return fmt.Sprintf("store %s (oci %s, docs %s, sboms %s)",
		Bytes(doc.DiskTotalBytes), Bytes(doc.OciUnionBytes), Bytes(doc.DocsBytes), Bytes(doc.SbomBytes))
}

// RepositoryCatalogue summarises GET /githost/api/repository-records.
func RepositoryCatalogue(raw json.RawMessage) string {
	var doc struct {
		Repositories []json.RawMessage `json:"repositories"`
	}
	if len(raw) > 0 {
		_ = json.Unmarshal(raw, &doc)
	}
	n := len(doc.Repositories)
	noun := "repositories"
	if n == 1 {
		noun = "repository"
	}
	return fmt.Sprintf("%d %s in the catalogue", n, noun)
}

// BranchesSweep summarises POST /workspaces/api/gc/branches.
func BranchesSweep(raw json.RawMessage) string {
	if len(raw) == 0 {
		return "no sweep report in the answer"
	}
	var doc struct {
		DryRun               bool              `json:"dryRun"`
		RepositoriesExamined int               `json:"repositoriesExamined"`
		BranchesExamined     int               `json:"branchesExamined"`
		Removed              []json.RawMessage `json:"removed"`
		Errors               []json.RawMessage `json:"errors"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return "no sweep report in the answer"
	}
	dry := ""
	if doc.DryRun {
		dry = " (dry run)"
	}
	errs := ""
	if len(doc.Errors) > 0 {
		noun := "errors"
		if len(doc.Errors) == 1 {
			noun = "error"
		}
		errs = fmt.Sprintf(", %d %s", len(doc.Errors), noun)
	}
	return fmt.Sprintf("removed %d of %d branches across %d repositories%s%s",
		len(doc.Removed), doc.BranchesExamined, doc.RepositoriesExamined, dry, errs)
}

// leftOutOfSweep says how many repositories the branch sweep was not asked for; "" for none.
func leftOutOfSweep(n int) string {
	if n == 0 {
		return ""
	}
	return fmt.Sprintf("; %d not swept: no project, name or main branch in the catalogue", n)
}

// DeploymentPins summarises GET /deployments/api/pins.
func DeploymentPins(raw json.RawMessage) string {
	var doc struct {
		Pins []json.RawMessage `json:"pins"`
	}
	if len(raw) > 0 {
		_ = json.Unmarshal(raw, &doc)
	}
	n := len(doc.Pins)
	if n == 1 {
		return "1 application pinned"
	}
	return fmt.Sprintf("%d applications pinned", n)
}

// DependencyPins summarises GET /maintenance/api/pins.
func DependencyPins(raw json.RawMessage) string {
	var doc struct {
		Pins         []json.RawMessage `json:"pins"`
		Repositories []json.RawMessage `json:"repositories"`
	}
	if len(raw) > 0 {
		_ = json.Unmarshal(raw, &doc)
	}
	pins := len(doc.Pins)
	repos := len(doc.Repositories)
	pinLabel := " manifest pins across "
	if pins == 1 {
		pinLabel = " manifest pin across "
	}
	repoLabel := " repositories"
	if repos == 1 {
		repoLabel = " repository"
	}
	return fmt.Sprintf("%d%s%d%s", pins, pinLabel, repos, repoLabel)
}

// WorkspaceLaunchPins summarises GET /workspaces/api/pins.
func WorkspaceLaunchPins(raw json.RawMessage) string {
	return launchPins(raw, "a workspace/editor start")
}

// ProjectLaunchPins summarises GET /projects/api/pins.
func ProjectLaunchPins(raw json.RawMessage) string {
	return launchPins(raw, "an agent/refinement start")
}

func launchPins(raw json.RawMessage, start string) string {
	var doc struct {
		Pins []json.RawMessage `json:"pins"`
	}
	if len(raw) > 0 {
		_ = json.Unmarshal(raw, &doc)
	}
	n := len(doc.Pins)
	if n == 1 {
		return fmt.Sprintf("1 launch image — what %s would pull today", start)
	}
	return fmt.Sprintf("%d launch images — what %s would pull today", n, start)
}

// RunnerImagePins summarises GET /system/api/pins: the pinned or running runner images, and the
// targets they are kept for. An image of the service pin alone names no target.
func RunnerImagePins(raw json.RawMessage) string {
	var doc struct {
		Pins []struct {
			Targets []struct {
				Name string `json:"name"`
			} `json:"targets"`
		} `json:"pins"`
	}
	if len(raw) > 0 {
		_ = json.Unmarshal(raw, &doc)
	}
	targets := map[string]bool{}
	for _, pin := range doc.Pins {
		for _, t := range pin.Targets {
			targets[t.Name] = true
		}
	}
	images, hosts := "images", "targets"
	if len(doc.Pins) == 1 {
		images = "image"
	}
	if len(targets) == 1 {
		hosts = "target"
	}
	return fmt.Sprintf("%d runner %s (%d %s)", len(doc.Pins), images, len(targets), hosts)
}

// ImagesInUse summarises GET /system/api/pins/images-in-use: the images, and which targets were not
// asked now. Those count with their last list, or not at all when they never gave one.
func ImagesInUse(raw json.RawMessage) string {
	var doc struct {
		Pins    []json.RawMessage `json:"pins"`
		Digests []json.RawMessage `json:"digests"`
		Targets []struct {
			Name    string  `json:"name"`
			Reading string  `json:"reading"`
			ReadAt  *string `json:"readAt"`
			Unnamed int     `json:"unnamed"`
		} `json:"targets"`
	}
	if len(raw) > 0 {
		_ = json.Unmarshal(raw, &doc)
	}
	images, hosts := "images", "targets"
	if len(doc.Pins) == 1 {
		images = "image"
	}
	if len(doc.Targets) == 1 {
		hosts = "target"
	}
	out := fmt.Sprintf("%d %s in use on %d %s", len(doc.Pins), images, len(doc.Targets), hosts)
	if len(doc.Digests) > 0 {
		out += fmt.Sprintf(", %d by digest", len(doc.Digests))
	}
	unnamed := 0
	for _, t := range doc.Targets {
		unnamed += t.Unnamed
		switch t.Reading {
		case "LAST_KNOWN":
			at := "an unknown time"
			if t.ReadAt != nil {
				at = *t.ReadAt
			}
			out += "; " + t.Name + " is not connected: its list of " + at
		case "NEVER":
			out += "; " + t.Name + " never gave a list"
		}
	}
	if unnamed > 0 {
		out += fmt.Sprintf("; %d more without a tag or a digest on their target", unnamed)
	}
	return out
}

// ArtifactsPlan summarises POST /artifacts/api/gc/plan.
func ArtifactsPlan(raw json.RawMessage) string {
	if len(raw) == 0 {
		return "no plan summary in the answer"
	}
	var doc struct {
		Summary *struct {
			IdentitiesCondemned int     `json:"identitiesCondemned"`
			Reclaimable         *string `json:"reclaimable"`
			ReclaimableBytes    int64   `json:"reclaimableBytes"`
			Executable          bool    `json:"executable"`
		} `json:"summary"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil || doc.Summary == nil {
		return "no plan summary in the answer"
	}
	reclaimable := Bytes(doc.Summary.ReclaimableBytes)
	if doc.Summary.Reclaimable != nil {
		reclaimable = *doc.Summary.Reclaimable
	}
	warnings := artifactsWarnings(raw)
	suffix := ""
	if warnings != "" {
		suffix = "; " + warnings
	}
	return fmt.Sprintf("%d identities, %s reclaimable, executable=%t%s%s",
		doc.Summary.IdentitiesCondemned, reclaimable, doc.Summary.Executable, baselineCounts(raw), suffix)
}

// ArtifactsPlanProblems returns warnings on a dry-run artifacts plan, or "".
func ArtifactsPlanProblems(raw json.RawMessage) string {
	return artifactsWarnings(raw)
}

// ArtifactsSweep summarises POST /artifacts/api/gc/sweep.
func ArtifactsSweep(raw json.RawMessage) string {
	if len(raw) == 0 {
		return "no sweep outcome in the answer"
	}
	var doc struct {
		Aborted *string `json:"aborted"`
		Sweep   *struct {
			BlobsUnlinked  int   `json:"blobsUnlinked"`
			BytesReclaimed int64 `json:"bytesReclaimed"`
		} `json:"sweep"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return "no sweep outcome in the answer"
	}
	if doc.Aborted != nil && strings.TrimSpace(*doc.Aborted) != "" {
		return "aborted: " + *doc.Aborted
	}
	if doc.Sweep == nil {
		return "no sweep outcome in the answer"
	}
	problems := ArtifactsSweepProblems(raw)
	suffix := ""
	if problems != "" {
		suffix = "; " + problems
	}
	return fmt.Sprintf("%d blobs unlinked, %s reclaimed%s%s",
		doc.Sweep.BlobsUnlinked, Bytes(doc.Sweep.BytesReclaimed), baselineCounts(raw), suffix)
}

// BaselinePins summarises POST /githost/api/gc/baseline-pins.
func BaselinePins(raw json.RawMessage) string {
	list, _ := readBaselinePins(raw)
	baselines, refs := "baselines", "refs"
	if len(list.Blobs) == 1 {
		baselines = "baseline"
	}
	if list.Refs == 1 {
		refs = "ref"
	}
	return fmt.Sprintf("%d test %s pinned by %d %s (branches and kept tags)", len(list.Blobs), baselines, list.Refs, refs)
}

// baselineCounts reads the ci-baselines line of a plan or sweep report; "" when it counts nothing.
func baselineCounts(raw json.RawMessage) string {
	var doc struct {
		Types []struct {
			Type           string `json:"type"`
			DeadCount      *int   `json:"deadCount"`
			DeletedCount   *int   `json:"deletedCount"`
			WithheldCount  int    `json:"withheldCount"`
			RemainingCount int    `json:"remainingCount"`
			KeptCount      int    `json:"keptCount"`
		} `json:"types"`
	}
	if json.Unmarshal(raw, &doc) != nil {
		return ""
	}
	for _, t := range doc.Types {
		if t.Type != "ci-baselines" {
			continue
		}
		if t.DeadCount != nil {
			return fmt.Sprintf("; test baselines: %d dead, %d kept", *t.DeadCount, t.KeptCount)
		}
		if t.DeletedCount != nil {
			out := fmt.Sprintf("; test baselines: %d deleted, %d kept", *t.DeletedCount, t.KeptCount)
			if t.WithheldCount > 0 {
				out += fmt.Sprintf(", %d dead but too young", t.WithheldCount)
			}
			if t.RemainingCount > 0 {
				out += fmt.Sprintf(", %d left for the next run", t.RemainingCount)
			}
			return out
		}
	}
	return ""
}

// ArtifactsSweepProblems extracts abort / refused-type / warning problems from a 200 sweep report.
func ArtifactsSweepProblems(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var doc struct {
		Aborted *string `json:"aborted"`
		Types   []struct {
			Type  string  `json:"type"`
			Error *string `json:"error"`
		} `json:"types"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return ""
	}
	if doc.Aborted != nil && strings.TrimSpace(*doc.Aborted) != "" {
		return "aborted: " + *doc.Aborted
	}
	var problems []string
	var refused []string
	for _, t := range doc.Types {
		if t.Error != nil && strings.TrimSpace(*t.Error) != "" {
			name := t.Type
			if name == "" {
				name = "?"
			}
			refused = append(refused, name)
		}
	}
	if len(refused) > 0 {
		noun := " types refused ("
		if len(refused) == 1 {
			noun = " type refused ("
		}
		problems = append(problems, fmt.Sprintf("%d%s%s)", len(refused), noun, strings.Join(refused, ", ")))
	}
	if w := artifactsWarnings(raw); w != "" {
		problems = append(problems, w)
	}
	return strings.Join(problems, "; ")
}

func artifactsWarnings(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var doc struct {
		Warnings []struct {
			Type     *string `json:"type"`
			Identity *string `json:"identity"`
		} `json:"warnings"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil || len(doc.Warnings) == 0 {
		return ""
	}
	named := make([]string, 0, min(len(doc.Warnings), NamedClients)+1)
	for _, w := range doc.Warnings {
		if len(named) == NamedClients {
			named = append(named, "…")
			break
		}
		t := "?"
		if w.Type != nil {
			t = *w.Type
		}
		id := "?"
		if w.Identity != nil {
			id = *w.Identity
		}
		named = append(named, t+" "+id)
	}
	noun := " warnings: "
	if len(doc.Warnings) == 1 {
		noun = " warning: "
	}
	return fmt.Sprintf("%d%s%s", len(doc.Warnings), noun, strings.Join(named, ", "))
}

// Images summarises one target's POST /system/api/targets/{id}/docker/gc/images report: removed
// and kept images counted by reason, the bytes reclaimed (or, on a dry run, the bytes the removals
// would free), and the removals that failed.
func Images(raw json.RawMessage) string {
	if len(raw) == 0 {
		return "no image figures in the answer"
	}
	type image struct {
		Reason    string `json:"reason"`
		SizeBytes int64  `json:"sizeBytes"`
	}
	var doc struct {
		DryRun         bool              `json:"dryRun"`
		Removed        []image           `json:"removed"`
		Kept           []image           `json:"kept"`
		Failed         []json.RawMessage `json:"failed"`
		BytesReclaimed int64             `json:"bytesReclaimed"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return "no image figures in the answer"
	}
	var reclaimed string
	if doc.DryRun {
		var would int64
		for _, im := range doc.Removed {
			would += im.SizeBytes
		}
		reclaimed = Bytes(would) + " would be reclaimed (dry run)"
	} else {
		reclaimed = Bytes(doc.BytesReclaimed) + " reclaimed"
	}
	failed := ""
	if len(doc.Failed) > 0 {
		failed = fmt.Sprintf(", %d failed", len(doc.Failed))
	}
	removedReasons := make([]string, 0, len(doc.Removed))
	for _, im := range doc.Removed {
		removedReasons = append(removedReasons, im.Reason)
	}
	keptReasons := make([]string, 0, len(doc.Kept))
	for _, im := range doc.Kept {
		keptReasons = append(keptReasons, im.Reason)
	}
	return fmt.Sprintf("%d images removed%s, %s, %d kept%s%s",
		len(doc.Removed), formatOrderedReasons(countReasons(removedReasons)),
		reclaimed,
		len(doc.Kept), formatOrderedReasons(countReasons(keptReasons)),
		failed)
}

// countReasons counts reasons in order of first appearance; blank reasons are not counted.
func countReasons(reasons []string) []orderedCount {
	var out []orderedCount
	for _, reason := range reasons {
		if reason == "" {
			continue
		}
		found := false
		for i := range out {
			if out[i].key == reason {
				out[i].value++
				found = true
				break
			}
		}
		if !found {
			out = append(out, orderedCount{key: reason, value: 1})
		}
	}
	return out
}

type orderedCount struct {
	key   string
	value int64
}

func parseOrderedCounts(raw json.RawMessage) ([]orderedCount, bool) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return nil, false
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	tok, err := dec.Token()
	if err != nil || tok != json.Delim('{') {
		return nil, false
	}
	var out []orderedCount
	for dec.More() {
		kTok, err := dec.Token()
		if err != nil {
			return nil, false
		}
		k, ok := kTok.(string)
		if !ok {
			return nil, false
		}
		// One Decode per value: a failed Decode has already consumed it, so a second attempt
		// would read the next key instead. A fractional count is truncated, as Jackson's asLong.
		var n json.Number
		var v int64
		if err := dec.Decode(&n); err == nil {
			if i, err := n.Int64(); err == nil {
				v = i
			} else if f, err := n.Float64(); err == nil {
				v = int64(f)
			}
		}
		out = append(out, orderedCount{key: k, value: v})
	}
	return out, true
}

func formatOrderedReasons(items []orderedCount) string {
	if len(items) == 0 {
		return ""
	}
	parts := make([]string, 0, len(items))
	for _, it := range items {
		parts = append(parts, fmt.Sprintf("%s %d", it.key, it.value))
	}
	return " (" + strings.Join(parts, ", ") + ")"
}

func sumOrderedCounts(items []orderedCount) int64 {
	var total int64
	for _, it := range items {
		total += it.value
	}
	return total
}

// Volumes summarises one target's POST /system/api/targets/{id}/docker/gc/volumes report.
func Volumes(raw json.RawMessage) string {
	if len(raw) == 0 {
		return "no volume figures in the answer"
	}
	var doc struct {
		Removed         []json.RawMessage `json:"removed"`
		Kept            []json.RawMessage `json:"kept"`
		RemovedByReason json.RawMessage   `json:"removedByReason"`
		KeptByReason    json.RawMessage   `json:"keptByReason"`
		Examined        *int64            `json:"examined"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return "no volume figures in the answer"
	}
	remMap, hasRem := parseOrderedCounts(doc.RemovedByReason)
	keptMap, hasKept := parseOrderedCounts(doc.KeptByReason)

	remTotal := int64(len(doc.Removed))
	if hasRem {
		remTotal = sumOrderedCounts(remMap)
	}
	keptTotal := int64(len(doc.Kept))
	if hasKept {
		keptTotal = sumOrderedCounts(keptMap)
	}
	examined := ""
	if doc.Examined != nil {
		examined = fmt.Sprintf(" of %d examined", *doc.Examined)
	}
	return fmt.Sprintf("%d volumes removed%s, %d kept%s%s",
		remTotal, formatOrderedReasons(remMap),
		keptTotal, formatOrderedReasons(keptMap),
		examined)
}

// BuildCache summarises one target's POST /system/api/targets/{id}/docker/gc/build-cache report.
func BuildCache(raw json.RawMessage) string {
	if len(raw) == 0 {
		return "no build cache figures in the answer"
	}
	var doc struct {
		Host struct {
			ReclaimedBytes int64 `json:"reclaimedBytes"`
		} `json:"host"`
		Builders []struct {
			ReclaimedBytes int64 `json:"reclaimedBytes"`
		} `json:"builders"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return "no build cache figures in the answer"
	}
	var fromBuilders int64
	for _, b := range doc.Builders {
		fromBuilders += b.ReclaimedBytes
	}
	noun := " builders "
	if len(doc.Builders) == 1 {
		noun = " builder "
	}
	return fmt.Sprintf("host %s reclaimed, %d%s%s reclaimed",
		Bytes(doc.Host.ReclaimedBytes), len(doc.Builders), noun, Bytes(fromBuilders))
}

// TagsSweep summarises POST /githost/api/gc/tags.
func TagsSweep(raw json.RawMessage) string {
	if len(raw) == 0 {
		return "no tag-sweep report in the answer"
	}
	var doc struct {
		DryRun       bool `json:"dryRun"`
		Repositories int  `json:"repositories"`
		Deleted      []struct {
			Host bool `json:"host"`
			Twin bool `json:"twin"`
		} `json:"deleted"`
		Kept struct {
			Newest        int `json:"newest"`
			PinnedVersion int `json:"pinnedVersion"`
			Gitlink       int `json:"gitlink"`
			InFlight      int `json:"inFlight"`
			Young         int `json:"young"`
		} `json:"kept"`
		Errors []json.RawMessage `json:"errors"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return "no tag-sweep report in the answer"
	}
	host, twin := 0, 0
	for _, t := range doc.Deleted {
		if t.Host {
			host++
		}
		if t.Twin {
			twin++
		}
	}
	verb := " tags decommissioned across "
	if doc.DryRun {
		verb = " tags would be decommissioned across "
	}
	errNoun := " errors"
	if len(doc.Errors) == 1 {
		errNoun = " error"
	}
	return fmt.Sprintf("%d%s%d repositories (%d host, %d twin); kept: newest %d, pinnedVersion %d, gitlink %d, inFlight %d, young %d; %d%s",
		len(doc.Deleted), verb, doc.Repositories, host, twin,
		doc.Kept.Newest, doc.Kept.PinnedVersion, doc.Kept.Gitlink, doc.Kept.InFlight, doc.Kept.Young,
		len(doc.Errors), errNoun)
}

// IdpClientClaims summarises GET /deployments/api/claims/idp-clients.
func IdpClientClaims(raw json.RawMessage) string {
	var doc struct {
		Claims []struct {
			ApplicationName string `json:"applicationName"`
		} `json:"claims"`
	}
	if len(raw) > 0 {
		_ = json.Unmarshal(raw, &doc)
	}
	apps := make(map[string]struct{})
	for _, c := range doc.Claims {
		if strings.TrimSpace(c.ApplicationName) != "" {
			apps[c.ApplicationName] = struct{}{}
		}
	}
	claimLabel := " service-client claims across "
	if len(doc.Claims) == 1 {
		claimLabel = " service-client claim across "
	}
	appLabel := " applications"
	if len(apps) == 1 {
		appLabel = " application"
	}
	return fmt.Sprintf("%d%s%d%s", len(doc.Claims), claimLabel, len(apps), appLabel)
}

// IdpServiceClients summarises POST /idp/api/gc/service-clients.
func IdpServiceClients(raw json.RawMessage) string {
	if len(raw) == 0 {
		return "no service-client report in the answer"
	}
	var doc struct {
		DryRun  bool `json:"dryRun"`
		Removed []struct {
			ClientID *string `json:"clientId"`
		} `json:"removed"`
		Kept       []json.RawMessage `json:"kept"`
		KeptCounts struct {
			Claimed int `json:"claimed"`
			Grace   int `json:"grace"`
			Caller  int `json:"caller"`
		} `json:"keptCounts"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return "no service-client report in the answer"
	}
	named := make([]string, 0, min(len(doc.Removed), NamedClients)+1)
	for _, c := range doc.Removed {
		if len(named) == NamedClients {
			named = append(named, "…")
			break
		}
		id := "?"
		if c.ClientID != nil {
			id = *c.ClientID
		}
		named = append(named, id)
	}
	verb := "removed "
	if doc.DryRun {
		verb = "would remove "
	}
	noun := " service clients"
	if len(doc.Removed) == 1 {
		noun = " service client"
	}
	namedPart := ""
	if len(named) > 0 {
		namedPart = " (" + strings.Join(named, ", ") + ")"
	}
	return fmt.Sprintf("%s%d%s%s; kept %d (claimed %d, grace %d, caller %d)",
		verb, len(doc.Removed), noun, namedPart,
		len(doc.Kept), doc.KeptCounts.Claimed, doc.KeptCounts.Grace, doc.KeptCounts.Caller)
}

// MirrorImagePins summarises GET /maintenance/api/pins/images.
func MirrorImagePins(raw json.RawMessage) string {
	var pins []json.RawMessage
	if len(raw) > 0 {
		_ = json.Unmarshal(raw, &pins)
	}
	noun := " image pins"
	if len(pins) == 1 {
		noun = " image pin"
	}
	return fmt.Sprintf("%d%s — what qits-mirror keeps its mirrored tags by", len(pins), noun)
}

// MirrorSweep summarises POST /artifacts/api/mirror/gc/sweep.
func MirrorSweep(raw json.RawMessage) string {
	if len(raw) == 0 {
		return "no mirror sweep report in the answer"
	}
	var doc struct {
		DryRun bool `json:"dryRun"`
		Types  []struct {
			Type      *string           `json:"type"`
			Condemned int               `json:"condemned"`
			Deleted   int               `json:"deleted"`
			Kept      int               `json:"kept"`
			Pinned    int               `json:"pinned"`
			Errors    []json.RawMessage `json:"errors"`
			Failure   *string           `json:"failure"`
		} `json:"types"`
		Blobs struct {
			Reclaimable      int   `json:"reclaimable"`
			ReclaimableBytes int64 `json:"reclaimableBytes"`
			Unlinked         int   `json:"unlinked"`
			ReclaimedBytes   int64 `json:"reclaimedBytes"`
		} `json:"blobs"`
		Pins struct {
			Supplied bool `json:"supplied"`
			Images   int  `json:"images"`
		} `json:"pins"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return "no mirror sweep report in the answer"
	}
	condemned, deleted, kept, pinned, errs := 0, 0, 0, 0, 0
	var failed []string
	for _, t := range doc.Types {
		condemned += t.Condemned
		deleted += t.Deleted
		kept += t.Kept
		pinned += t.Pinned
		errs += len(t.Errors)
		if t.Failure != nil && strings.TrimSpace(*t.Failure) != "" {
			name := "?"
			if t.Type != nil {
				name = *t.Type
			}
			failed = append(failed, name)
		}
	}
	removed := deleted
	verb := "deleted "
	if doc.DryRun {
		removed = condemned
		verb = "would delete "
	}
	entryNoun := " cached entries"
	if removed == 1 {
		entryNoun = " cached entry"
	}
	typeNoun := " cache types; "
	if len(doc.Types) == 1 {
		typeNoun = " cache type; "
	}
	var blobPart string
	if doc.DryRun {
		blobPart = fmt.Sprintf("%d blobs reclaimable (%s)", doc.Blobs.Reclaimable, Bytes(doc.Blobs.ReclaimableBytes))
	} else {
		blobPart = fmt.Sprintf("%d blobs unlinked, %s reclaimed", doc.Blobs.Unlinked, Bytes(doc.Blobs.ReclaimedBytes))
	}
	pinPart := "tags judged by the mirror's own window, no image pins"
	if doc.Pins.Supplied {
		pinPart = fmt.Sprintf("tags judged by %d image pins", doc.Pins.Images)
	}
	errNoun := " errors"
	if errs == 1 {
		errNoun = " error"
	}
	failPart := ""
	if len(failed) > 0 {
		failPart = "; failed: " + strings.Join(failed, ", ")
	}
	return fmt.Sprintf("%s%d%s, kept %d (%d pinned) across %d%s%s; %s; %d%s%s",
		verb, removed, entryNoun, kept, pinned, len(doc.Types), typeNoun,
		blobPart, pinPart, errs, errNoun, failPart)
}

// TogglesRetirement summarises POST /toggles/api/retirement/runs.
func TogglesRetirement(raw json.RawMessage) string {
	if len(raw) == 0 {
		return "no retirement report in the answer"
	}
	var doc struct {
		DryRun bool              `json:"dryRun"`
		Used   []json.RawMessage `json:"used"`
		Filed  []struct {
			Slug   *string `json:"slug"`
			Ticket *string `json:"ticket"`
		} `json:"filed"`
		Kept    []json.RawMessage `json:"kept"`
		Dropped []json.RawMessage `json:"dropped"`
		Failed  []json.RawMessage `json:"failed"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return "no retirement report in the answer"
	}
	named := make([]string, 0, min(len(doc.Filed), NamedClients)+1)
	for _, f := range doc.Filed {
		if len(named) == NamedClients {
			named = append(named, "…")
			break
		}
		slug := "?"
		if f.Slug != nil {
			slug = *f.Slug
		}
		if f.Ticket != nil && strings.TrimSpace(*f.Ticket) != "" {
			named = append(named, slug+" "+*f.Ticket)
		} else {
			named = append(named, slug)
		}
	}
	fileVerb := "filed "
	dropVerb := "dropped "
	if doc.DryRun {
		fileVerb = "would file "
		dropVerb = "would drop "
	}
	ticketNoun := " removal tickets"
	if len(doc.Filed) == 1 {
		ticketNoun = " removal ticket"
	}
	namedPart := ""
	if len(named) > 0 {
		namedPart = " (" + strings.Join(named, ", ") + ")"
	}
	usedNoun := " toggles"
	if len(doc.Used) == 1 {
		usedNoun = " toggle"
	}
	return fmt.Sprintf("%s%d%s%s; kept %d; %s%d; %d%s used by a deployed pact; %d failed",
		fileVerb, len(doc.Filed), ticketNoun, namedPart,
		len(doc.Kept), dropVerb, len(doc.Dropped),
		len(doc.Used), usedNoun, len(doc.Failed))
}
