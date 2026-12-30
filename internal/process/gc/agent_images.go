package gc

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
)

// The images of the nodes' agents (qits-5791): what nodes-control has the agents run, or an agent says
// that it runs: mirrors, containers and services. The images in use of qits-system name only what has a
// container now. These are kept as well while there is none, and on a machine without a runner.
//
// qits-artifacts gets them as it gets the images in use, and refuses all pins for one that it cannot
// file. nodes-control names a digest where the tag would be, and images of other registries too.

var imageTag = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}$`)

const nothingDeleted = "; without the images of the agents nothing in the registry is deleted"

// agentImageName is the image of a release of nodes-control, and so of the agent.
const agentImageName = "qits/nodes-control"

type agentImagePins struct {
	Pins    []agentImageTag    `json:"pins"`
	Digests []agentImageDigest `json:"digests,omitempty"`
	// foreign are the images of other registries, which this one cannot delete.
	foreign []string
	nodes   map[string]bool
	// runs are the nodes that run something in Docker, or are to.
	runs map[string]bool
}

type agentImageTag struct {
	Image   string `json:"image"`
	Version string `json:"version"`
}

type agentImageDigest struct {
	Image  string `json:"image"`
	Digest string `json:"digest"`
}

// readAgentImages refuses an answer without pins, or with one that is no image and tag or digest: left
// out, it would be a keep that is lost. The reason of a pin does not matter for that: PINNED, RUNNING, ROLLBACK (a
// service can go back to it), REMOVED (a machine had it whose node was removed within a day) and any other all keep.
func readAgentImages(raw json.RawMessage) (agentImagePins, error) {
	out := agentImagePins{Pins: []agentImageTag{}, nodes: map[string]bool{}, runs: map[string]bool{}}
	var doc struct {
		Pins *[]struct {
			Image   string `json:"image"`
			Version string `json:"version"`
			Targets []struct {
				Name   string `json:"name"`
				Reason string `json:"reason"`
			} `json:"targets"`
		} `json:"pins"`
	}
	if json.Unmarshal(raw, &doc) != nil || doc.Pins == nil {
		return out, errors.New("answered without a 'pins' array" + nothingDeleted)
	}
	for _, p := range *doc.Pins {
		if strings.TrimSpace(p.Image) == "" || strings.TrimSpace(p.Version) == "" {
			return out, errors.New("answered a pin without an image or a version" + nothingDeleted)
		}
		for _, t := range p.Targets {
			out.nodes[t.Name] = true
			// What a removed machine had says nothing of the node now, and the agent that a node is to install runs without
			// Docker. Every other reason counts, also one that nobody here knows.
			if t.Reason != "REMOVED" && !(t.Reason == "PINNED" && p.Image == agentImageName) {
				out.runs[t.Name] = true
			}
		}
		path := strings.Split(p.Image, "/")
		switch {
		// Images of this registry come without its host and as <repository>/<image>. A host, or a name
		// without a repository, is of another one.
		case len(path) == 1 || strings.ContainsAny(path[0], ".:") || path[0] == "localhost":
			out.foreign = append(out.foreign, p.Image)
		case slices.Contains(path, "") || strings.ContainsAny(p.Image, ":@"):
			return out, fmt.Errorf("answered %q, which is no name of an image%s", p.Image, nothingDeleted)
		case imageDigest.MatchString(p.Version):
			out.Digests = append(out.Digests, agentImageDigest{p.Image, p.Version})
		case imageTag.MatchString(p.Version):
			out.Pins = append(out.Pins, agentImageTag{p.Image, p.Version})
		default:
			return out, fmt.Errorf("answered %q for %s, which is neither a tag nor a sha256 digest%s", p.Version, p.Image, nothingDeleted)
		}
	}
	return out, nil
}

func checkAgentImages(raw json.RawMessage) error {
	_, err := readAgentImages(raw)
	return err
}

// withAgentImages is the runner images' answer with the images of the agents added to its own; false
// when either is not there or cannot be read.
func withAgentImages(runnerImages, agents json.RawMessage) (json.RawMessage, bool) {
	images, err := readAgentImages(agents)
	if err != nil {
		return nil, false
	}
	added, err := json.Marshal(images)
	if err != nil {
		return nil, false
	}
	return withImagesInUse(runnerImages, added)
}

// AgentImages summarises GET /nodes/api/pins/images. It names the images that are not kept because they
// are of another registry.
func AgentImages(raw json.RawMessage) string {
	images, _ := readAgentImages(raw)
	kept := len(images.Pins) + len(images.Digests)
	names, nodes := "images", "nodes"
	if kept == 1 {
		names = "image"
	}
	if len(images.nodes) == 1 {
		nodes = "node"
	}
	out := fmt.Sprintf("%d %s of the agents of %d %s", kept, names, len(images.nodes), nodes)
	if len(images.Digests) > 0 {
		out += fmt.Sprintf(", %d by digest", len(images.Digests))
	}
	if len(images.foreign) > 0 {
		slices.Sort(images.foreign)
		out += "; not of this registry: " + strings.Join(slices.Compact(images.foreign), ", ")
	}
	return out
}
