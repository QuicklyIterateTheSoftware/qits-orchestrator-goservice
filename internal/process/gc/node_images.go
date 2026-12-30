package gc

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/peer"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
)

// The images of the nodes (qits-5958): every image that the Docker of a node holds, used or not, and the
// version of each node's agent, both from nodes-control. With the images of the agents (qits-5791) they
// are the member nodeImages of the pins, which takes the place of what qits-system says is in use.
//
// nodes-control has no single answer for it. Since nodes-154 the list of a node's images says when the agent
// looked, and then only that says how old it is: the list of before stays after a start of the agent. The list
// of an older nodes-control has no time and is empty when the agent has not looked yet, so there the node itself
// and its clean-up say how much it is worth. A list that is no answer stops the deletion in the registry;
// judgeNode has the rules.
//
// Since nodes-154 an image has all its names. An older nodes-control names it once, by its first name, and by its
// digest. qits-artifacts therefore keeps every tag that such a digest is behind.

const (
	NodesPath         = "/nodes/api/nodes"
	AgentPinsPath     = "/nodes/api/pins"
	AgentImagesPath   = "/nodes/api/pins/images"
	NodeResourcesPath = "/nodes/api/resources"

	// nodeOnlineWithin: an agent reports far more often. One that was heard of within it is there.
	nodeOnlineWithin = 5 * time.Minute
	// nodeLookWithin is for a timed list: an agent looks at its images every minute. For one from before nodes-154
	// nodes-control gives the time of its clean-up, which looks every 10 minutes. The list is older when the looks fail.
	nodeLookWithin = 20 * time.Minute
	// nodeCleanupWithin is for a list without a time, of which only the clean-up says something.
	nodeCleanupWithin = time.Hour
	// nodeUnreadStopsFor is how long a node that never gave a list stops the deletion after it was last
	// heard of, as a target of qits-system does.
	nodeUnreadStopsFor = 24 * time.Hour
)

// How a node's list was read, as qits-system says it of a target; NO_DOCKER is a node without one.
const (
	ReadingNow       = "NOW"
	ReadingLastKnown = "LAST_KNOWN"
	ReadingNever     = "NEVER"
	ReadingNoDocker  = "NO_DOCKER"
)

// NodeImagesPath is the list of the images of one node.
func NodeImagesPath(id string) string { return NodesPath + "/" + url.PathEscape(id) + "/images" }

// NodeCleanupPath is what the agent of one node found when it last looked.
func NodeCleanupPath(id string) string { return NodesPath + "/" + url.PathEscape(id) + "/cleanup" }

// NodesAnswer is the answer of the step pins.node-images, put together from those of nodes-control.
type NodesAnswer struct {
	GeneratedAt time.Time       `json:"generatedAt"`
	Nodes       []NodeReading   `json:"nodes"`
	Pins        []agentImageTag `json:"pins"`
	Digests     []string        `json:"digests"`
}

// NodeReading is one node's part of it.
type NodeReading struct {
	Name       string     `json:"name"`
	Reading    string     `json:"reading"`
	ReportedAt *time.Time `json:"reportedAt,omitempty"`
	LookedAt   *time.Time `json:"lookedAt,omitempty"`
	Images     int        `json:"images"`
	// Unnamed have neither a digest nor a name in a registry, so no registry has them.
	Unnamed int `json:"unnamed"`
}

// PlatformNode is what the gc reads of a row of GET /nodes/api/nodes.
type PlatformNode struct {
	ID            string     `json:"id"`
	Target        string     `json:"target"`
	JoinedAt      *time.Time `json:"joinedAt"`
	LastContactAt *time.Time `json:"lastContactAt"`
	Capabilities  struct {
		Docker           bool       `json:"docker"`
		DockerReportedAt *time.Time `json:"dockerReportedAt"`
	} `json:"capabilities"`
}

// NodeImage is what the gc reads of an image of GET /nodes/api/nodes/{node}/images.
type NodeImage struct {
	ID         string  `json:"id"`
	Repository string  `json:"repository"`
	Tag        string  `json:"tag"`
	Digest     *string `json:"digest"`
	// Tags and Digests are all full names of the image. An older nodes-control has neither.
	Tags    []string `json:"tags"`
	Digests []string `json:"digests"`
}

// names are the names of the image in a registry with repositories, and its digests.
func (i NodeImage) names() (tags []agentImageTag, digests []string) {
	tag := func(repository, tag string) {
		if name := registryName(repository); name != "" && imageTag.MatchString(tag) {
			tags = append(tags, agentImageTag{name, tag})
		}
	}
	digest := func(digest string) {
		if imageDigest.MatchString(digest) {
			digests = append(digests, digest)
		}
	}
	tag(i.Repository, i.Tag)
	if i.Digest != nil {
		digest(*i.Digest)
	}
	for _, name := range i.Tags {
		if at := strings.LastIndexByte(name, ':'); at > strings.LastIndexByte(name, '/') {
			tag(name[:at], name[at+1:])
		}
	}
	for _, name := range i.Digests {
		_, one, _ := strings.Cut(name, "@")
		digest(one)
	}
	if len(digests) == 0 {
		digest(i.ID) // with containerd's store it is the digest
	}
	return tags, digests
}

// NodeImageList is the answer of GET /nodes/api/nodes/{node}/images.
type NodeImageList struct {
	Images []NodeImage
	// Timed: the answer has lookedAt, so nodes-control has nodes-154.
	Timed bool
	// LookedAt is when the agent looked at the images. Of a timed list nil is: there is no list yet.
	LookedAt *time.Time
}

// NodeCleanup is what the gc reads of GET /nodes/api/nodes/{node}/cleanup.
type NodeCleanup struct {
	LookedAt *time.Time `json:"lookedAt"`
	Found    []struct {
		Kind string `json:"kind"`
		ID   string `json:"id"`
		Name string `json:"name"`
	} `json:"found"`
}

// notListed are the images that the clean-up found and the list lacks: those that have a name, by it, and
// the IDs of those that have none.
//
// The two come from two loops of the agent. After a start the list may be made before the agent knows which
// images are the platform's, and then has only those with a container. The clean-up keeps what it found in a file.
// An image without a name is no sign of that: the agent forgets with each start that it was the platform's.
func (c NodeCleanup) notListed(images []NodeImage) (named, nameless []string) {
	listed := map[string]bool{}
	for _, i := range images {
		listed[i.ID] = true
	}
	for _, f := range c.Found {
		switch {
		case f.Kind != "image" || listed[f.ID]:
		case f.Name == f.ID:
			nameless = append(nameless, f.ID)
		default:
			named = append(named, cmp.Or(f.Name, f.ID))
		}
	}
	return named, nameless
}

func (c NodeCleanup) images() (n int) {
	for _, f := range c.Found {
		if f.Kind == "image" {
			n++
		}
	}
	return n
}

// nodesError is why the images of the nodes are not known.
type nodesError struct {
	text string
	// again: a later read may know them.
	again, interrupted bool
}

func (e *nodesError) Error() string { return e.text }

// readNodes gets one answer of nodes-control whole.
func readNodes(ctx context.Context, peers peer.Client, path string, into any) error {
	res := process.OfKeepSet(peers.Get(ctx, peer.TargetNodes, path), func(peer.Answer) string { return "" })
	if res.Status != process.StatusSucceeded {
		return &nodesError{text: *res.Error, again: answered503(res), interrupted: res.Interrupted}
	}
	if err := json.Unmarshal(res.Answer.RawJSON, into); err != nil {
		return &nodesError{text: res.Call.URL + " answered something else than expected: " + err.Error()}
	}
	return nil
}

// ReadPlatformNodes reads the nodes. No node at all is no answer.
func ReadPlatformNodes(ctx context.Context, peers peer.Client) ([]PlatformNode, error) {
	var nodes []PlatformNode
	if err := readNodes(ctx, peers, NodesPath, &nodes); err != nil {
		return nil, err
	}
	if len(nodes) == 0 {
		return nil, &nodesError{text: peers.URL(peer.TargetNodes, NodesPath) + " answered no nodes"}
	}
	for _, n := range nodes {
		if n.ID == "" || n.Target == "" {
			return nil, &nodesError{text: peers.URL(peer.TargetNodes, NodesPath) + " answered a node without an id or a name"}
		}
	}
	return nodes, nil
}

// ReadNodeImages reads the images of one node.
func ReadNodeImages(ctx context.Context, peers peer.Client, id string) (NodeImageList, error) {
	var out NodeImageList
	var doc struct {
		Images   *[]NodeImage    `json:"images"`
		LookedAt json.RawMessage `json:"lookedAt"` // left out and null are not the same
	}
	if err := readNodes(ctx, peers, NodeImagesPath(id), &doc); err != nil {
		return out, err
	}
	if doc.Images == nil {
		return out, &nodesError{text: peers.URL(peer.TargetNodes, NodeImagesPath(id)) + " answered without an 'images' array"}
	}
	out.Images, out.Timed = *doc.Images, doc.LookedAt != nil
	if out.Timed {
		if err := json.Unmarshal(doc.LookedAt, &out.LookedAt); err != nil {
			return out, &nodesError{text: peers.URL(peer.TargetNodes, NodeImagesPath(id)) + " answered a 'lookedAt' that is no time: " + err.Error()}
		}
	}
	return out, nil
}

// ReadNodeCleanup reads when the agent of one node last looked, and what it found.
func ReadNodeCleanup(ctx context.Context, peers peer.Client, id string) (NodeCleanup, error) {
	var out NodeCleanup
	return out, readNodes(ctx, peers, NodeCleanupPath(id), &out)
}

// ReadAgentVersions reads the images of the agents themselves.
func ReadAgentVersions(ctx context.Context, peers peer.Client) (agentImagePins, error) {
	return readAgentPins(ctx, peers, AgentPinsPath)
}

func readAgentPins(ctx context.Context, peers peer.Client, path string) (agentImagePins, error) {
	var raw json.RawMessage
	if err := readNodes(ctx, peers, path, &raw); err != nil {
		return agentImagePins{}, err
	}
	out, err := readAgentImages(raw)
	if err != nil {
		return out, &nodesError{text: peers.URL(peer.TargetNodes, path) + " " + err.Error()}
	}
	return out, nil
}

// judgeNode says how a node's list was read, or why it is no answer. One that is offline or asleep counts
// with what it last said, however long ago, as with qits-system.
//
// How old a timed list is, only its own time says. Without a time in it nobody knows what the node has, whatever
// its clean-up found.
func judgeNode(n PlatformNode, list NodeImageList, c NodeCleanup, now time.Time) (string, error) {
	stop := func(format string, args ...any) (string, error) {
		return "", &nodesError{text: "node " + n.Target + " " + fmt.Sprintf(format, args...), again: true}
	}
	images, lookedAt, within := len(list.Images), c.LookedAt, nodeCleanupWithin
	if list.Timed {
		within = nodeLookWithin
		lookedAt = list.LookedAt
		if lookedAt == nil {
			images = 0
		}
	}
	lacks, _ := c.notListed(list.Images)
	partial := func() (string, error) {
		return stop("has an incomplete list of its images: it lacks %d that its clean-up found, such as %s", len(lacks), lacks[0])
	}
	// Without images, only a look that found none says that there are none.
	none := images == 0 && lookedAt != nil && c.images() == 0
	reported := n.Capabilities.DockerReportedAt
	if reported != nil && n.JoinedAt != nil && reported.Before(*n.JoinedAt) {
		reported = nil // the machine from before said it
	}
	if n.JoinedAt == nil || reported == nil {
		seen := later(n.JoinedAt, n.LastContactAt)
		switch {
		case images > 0 && len(lacks) > 0:
			return partial()
		case images > 0, list.Timed && lookedAt != nil:
			return ReadingLastKnown, nil
		case n.JoinedAt != nil && now.Sub(*seen) < nodeUnreadStopsFor:
			return stop("has not said yet which images it has; it stops the deletion until it does, or until %s after it was last heard of", spellSpan(nodeUnreadStopsFor))
		}
		return ReadingNever, nil
	}
	// A timed list with a time is of a Docker, which is then only silent.
	if !n.Capabilities.Docker && images == 0 && c.images() == 0 && (!list.Timed || lookedAt == nil) {
		return ReadingNoDocker, nil
	}
	online := now.Sub(*later(n.LastContactAt, reported)) < nodeOnlineWithin
	if !online {
		if images == 0 && !none {
			return stop("is away since %s and its images are not known; when it is gone for good, take it out with `qits nodes remove`", later(n.LastContactAt, reported).UTC().Format(time.RFC3339))
		}
		if len(lacks) > 0 {
			return partial()
		}
		return ReadingLastKnown, nil
	}
	switch {
	case !n.Capabilities.Docker:
		return stop("is there, but its Docker does not answer its agent, so its list of images is an old one")
	case now.Sub(*reported) >= nodeOnlineWithin:
		return stop("is there, but last said at %s what its Docker holds", reported.UTC().Format(time.RFC3339))
	case images == 0 && !none:
		return stop("has not listed its images yet")
	case len(lacks) > 0:
		return partial()
	case lookedAt == nil:
		return stop("has not said when it looked at its images")
	case now.Sub(*lookedAt) >= within:
		return stop("last looked at its images at %s", lookedAt.UTC().Format(time.RFC3339))
	}
	return ReadingNow, nil
}

// later is the later of two times, nil when there is none.
func later(a, b *time.Time) *time.Time {
	if a == nil || b != nil && b.After(*a) {
		return b
	}
	return a
}

func spellSpan(d time.Duration) string { return fmt.Sprintf("%d hours", int(d.Hours())) }

// registryName is the image's name as this platform's registry has it: without the host, as
// <repository>/<image>. "" when it can be no image of a registry with repositories. The host is not
// compared: an image of another registry with the name of one of ours then only keeps that one.
func registryName(repository string) string {
	path := strings.Split(repository, "/")
	if len(path) > 1 && (strings.ContainsAny(path[0], ".:") || path[0] == "localhost") {
		path = path[1:]
	}
	name := strings.Join(path, "/")
	if len(path) < 2 || slices.Contains(path, "") || strings.ContainsAny(name, ":@") || strings.Contains(path[0], ".") {
		return ""
	}
	return name
}

// readImagesOfNodes reads all of them once.
func readImagesOfNodes(ctx context.Context, peers peer.Client, now time.Time) (NodesAnswer, error) {
	out := NodesAnswer{GeneratedAt: now.UTC(), Nodes: []NodeReading{}}
	nodes, err := ReadPlatformNodes(ctx, peers)
	if err != nil {
		return out, err
	}
	agents, err := ReadAgentVersions(ctx, peers)
	if err != nil {
		return out, err
	}
	tags := slices.Clone(agents.Pins)
	digests := []string{}
	for _, d := range agents.Digests {
		digests = append(digests, d.Digest)
	}
	var problems []error
	for _, n := range nodes {
		cleanup, err := ReadNodeCleanup(ctx, peers, n.ID)
		if err != nil {
			return out, err
		}
		images, err := ReadNodeImages(ctx, peers, n.ID)
		if err != nil {
			return out, err
		}
		reading, err := judgeNode(n, images, cleanup, now)
		if err == nil && reading == ReadingNoDocker {
			err = runsNothing(ctx, peers, n.Target)
		}
		if err != nil {
			problems = append(problems, err)
			continue
		}
		row := NodeReading{Name: n.Target, Reading: reading, ReportedAt: n.Capabilities.DockerReportedAt, LookedAt: cleanup.LookedAt, Images: len(images.Images)}
		if images.Timed {
			row.LookedAt = images.LookedAt
		}
		for _, image := range images.Images {
			named, known := image.names()
			tags, digests = append(tags, named...), append(digests, known...)
			if len(named) == 0 && (len(known) == 0 || len(known) == 1 && known[0] == image.ID && image.Digest == nil) {
				row.Unnamed++
			}
		}
		_, nameless := cleanup.notListed(images.Images)
		for _, id := range nameless {
			if imageDigest.MatchString(id) {
				digests = append(digests, id)
			}
		}
		out.Nodes = append(out.Nodes, row)
	}
	if len(problems) > 0 {
		all := &nodesError{again: true}
		texts := make([]string, 0, len(problems))
		for _, p := range problems {
			var one *nodesError
			if errors.As(p, &one) {
				all.again = all.again && one.again
				all.interrupted = all.interrupted || one.interrupted
			}
			texts = append(texts, p.Error())
		}
		all.text = strings.Join(texts, "; ")
		return out, all
	}
	// The pins come last, after every list. A node that joined again or was deleted since pins.agent-images read
	// them is in no list, though its machine may run on: nodes-control then has its images among the pins, and
	// moves them there in one step. What is read here is in addition to that step.
	pinned, err := readAgentPins(ctx, peers, AgentImagesPath)
	if err != nil {
		return out, err
	}
	tags = append(tags, pinned.Pins...)
	for _, d := range pinned.Digests {
		digests = append(digests, d.Digest)
	}
	out.Pins, out.Digests = sortedTags(tags), sortedNames(digests)
	return out, nil
}

// runsNothing refuses a node without a Docker that is to run something: its Docker is only silent.
func runsNothing(ctx context.Context, peers peer.Client, node string) error {
	images, err := readAgentPins(ctx, peers, AgentImagesPath)
	if err != nil {
		return err
	}
	if images.runs[node] {
		return &nodesError{text: "node " + node + " has containers, but its Docker does not answer its agent, and its images are not known", again: true}
	}
	return nil
}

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

// ReadNodesImages reads the images of all nodes, and again as a pin source is when nodes-control is not
// ready or a node's list is no answer yet.
func ReadNodesImages(ctx context.Context, peers peer.Client, attempts int, delay time.Duration, sleeper Sleeper, now func() time.Time) process.StepResult {
	if sleeper == nil {
		sleeper = DefaultSleeper
	}
	if now == nil {
		now = time.Now
	}
	call := peer.Call{Method: http.MethodGet, URL: peers.URL(peer.TargetNodes, NodesPath+"/{node}/images")}
	made := 1
	answer, err := readImagesOfNodes(ctx, peers, now())
	for ; made < attempts && err != nil; made++ {
		var why *nodesError
		if !errors.As(err, &why) || !why.again {
			break
		}
		if sleeper(ctx, delay) != nil {
			return failedNodes(call, err, made, delay, true)
		}
		answer, err = readImagesOfNodes(ctx, peers, now())
	}
	if err != nil {
		return failedNodes(call, err, made, delay, false)
	}
	raw, err := json.Marshal(answer)
	if err != nil {
		return failedNodes(call, err, made, delay, false)
	}
	status, body, summary := http.StatusOK, peer.BoundBody(raw), answer.summary()
	if made > 1 {
		summary += fmt.Sprintf(" (after %d attempts)", made)
	}
	return process.StepResult{Status: process.StatusSucceeded, Call: &call, Answer: &peer.Answer{HTTPStatus: &status, Body: &body, RawJSON: raw}, Summary: &summary}
}

func failedNodes(call peer.Call, err error, made int, delay time.Duration, interrupted bool) process.StepResult {
	text := err.Error() + "; without the images of the nodes nothing in the registry is deleted"
	if made > 1 {
		text += fmt.Sprintf(" (%d attempts, %s apart)", made, spellDelay(delay))
	}
	var why *nodesError
	if errors.As(err, &why) {
		interrupted = interrupted || why.interrupted
	}
	return process.StepResult{Status: process.StatusFailed, Call: &call, Error: &text, Interrupted: interrupted}
}

func (a NodesAnswer) summary() string {
	out := fmt.Sprintf("%d images by tag and %d by digest on %d %s", len(a.Pins), len(a.Digests), len(a.Nodes), plural(len(a.Nodes), "node", "nodes"))
	for _, n := range a.Nodes {
		switch n.Reading {
		case ReadingLastKnown:
			out += "; " + n.Name + " is away, as last known"
			if n.ReportedAt != nil {
				out += " at " + n.ReportedAt.UTC().Format(time.RFC3339)
			}
		case ReadingNever:
			out += "; " + n.Name + " never listed its images, so none of it are kept"
		case ReadingNoDocker:
			out += "; " + n.Name + " has no Docker"
		}
	}
	return out
}

// nodeImages is the member nodeImages: the images of the nodes and those of the agents.
func nodeImages(nodes, agents json.RawMessage) (json.RawMessage, bool) {
	var answer NodesAnswer
	if json.Unmarshal(nodes, &answer) != nil || answer.Pins == nil || answer.Digests == nil {
		return nil, false
	}
	wanted, err := readAgentImages(agents)
	if err != nil {
		return nil, false
	}
	digests := answer.Digests
	for _, d := range wanted.Digests {
		digests = append(digests, d.Digest)
	}
	out, err := json.Marshal(struct {
		GeneratedAt time.Time       `json:"generatedAt"`
		Pins        []agentImageTag `json:"pins"`
		Digests     []string        `json:"digests"`
	}{answer.GeneratedAt, sortedTags(append(answer.Pins, wanted.Pins...)), sortedNames(digests)})
	return out, err == nil
}

// fromNodesAlone: what qits-system says is in use keeps nothing any more. pins.comparison still asks it.
func fromNodesAlone(cfg config.GcConfig) bool {
	return cfg.ImagesInUseFrom == config.ImagesInUseFromNodes
}

// ofQitsSystem are the sources that go with qits-system.
func ofQitsSystem(stepID string) bool {
	return stepID == StepPinsRunnerImages || stepID == StepPinsImagesInUse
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
