package gc

import (
	"encoding/json"
	"errors"
	"regexp"
	"strings"
)

// The images in use on the targets (qits-5448): every image of the platform's registry that a container
// on a target uses, whoever started it. qits-system lists them apart from its runner images, because
// qits-maintenance counts the versions of that list as deployed. qits-artifacts knows the member
// runnerImages only, so the images in use are sent within it: their tags among its pins, and those a
// container uses by digest as its member digests. A qits-artifacts from before the digests ignores that
// member and keeps by tag alone.
//
// Nothing else gets them. The host cleanup of a target sees its containers itself, and the other steps
// delete no image.

var imageDigest = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)

// checkImagesInUse refuses an answer that names no pins, or one that is not an image and a tag or
// digest: sent on, it would be a keep that is lost. A qits-system from before the digests names none.
func checkImagesInUse(raw json.RawMessage) error {
	var doc struct {
		Pins *[]struct {
			Image   string `json:"image"`
			Version string `json:"version"`
		} `json:"pins"`
		Digests []struct {
			Image  string `json:"image"`
			Digest string `json:"digest"`
		} `json:"digests"`
	}
	if json.Unmarshal(raw, &doc) != nil || doc.Pins == nil {
		return errors.New("answered without a 'pins' array; without the images in use nothing in the registry is deleted")
	}
	for _, p := range *doc.Pins {
		if strings.TrimSpace(p.Image) == "" || strings.TrimSpace(p.Version) == "" {
			return errors.New("answered a pin without an image or a version; without the images in use nothing in the registry is deleted")
		}
	}
	for _, p := range doc.Digests {
		if strings.TrimSpace(p.Image) == "" || !imageDigest.MatchString(p.Digest) {
			return errors.New("answered an image in use without a name or a sha256 digest; without the images in use nothing in the registry is deleted")
		}
	}
	return nil
}

// withImagesInUse is the runner images' answer with the images in use added to its own;
// false when either is not there or has no pins array.
func withImagesInUse(runnerImages, inUse json.RawMessage) (json.RawMessage, bool) {
	var own map[string]json.RawMessage
	var ownPins, added struct {
		Pins    *[]json.RawMessage `json:"pins"`
		Digests []json.RawMessage  `json:"digests"`
	}
	if json.Unmarshal(runnerImages, &own) != nil || json.Unmarshal(runnerImages, &ownPins) != nil ||
		json.Unmarshal(inUse, &added) != nil || ownPins.Pins == nil || added.Pins == nil {
		return nil, false
	}
	if len(*added.Pins) == 0 && len(added.Digests) == 0 {
		return runnerImages, true
	}
	pins, err := json.Marshal(append(*ownPins.Pins, *added.Pins...))
	if err != nil {
		return nil, false
	}
	own["pins"] = pins
	if len(added.Digests) > 0 {
		if own["digests"], err = json.Marshal(append(ownPins.Digests, added.Digests...)); err != nil {
			return nil, false
		}
	}
	out, err := json.Marshal(own)
	return out, err == nil
}
