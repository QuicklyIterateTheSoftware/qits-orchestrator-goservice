package gc

import (
	"encoding/json"
	"errors"
	"strings"
)

// The images in use on the targets (qits-5448): every image of the platform's registry that a container
// on a target uses, whoever started it. qits-system lists them apart from its runner images, because
// qits-maintenance counts the versions of that list as deployed. qits-artifacts and the git host know
// the member runnerImages only, so the images in use are sent within it.

// checkImagesInUse refuses an answer that names no pins, or one that is not an image and a tag: sent
// on, it would be a keep that is lost.
func checkImagesInUse(raw json.RawMessage) error {
	var doc struct {
		Pins *[]struct {
			Image   string `json:"image"`
			Version string `json:"version"`
		} `json:"pins"`
	}
	if json.Unmarshal(raw, &doc) != nil || doc.Pins == nil {
		return errors.New("answered without a 'pins' array; without the images in use nothing is deleted")
	}
	for _, p := range *doc.Pins {
		if strings.TrimSpace(p.Image) == "" || strings.TrimSpace(p.Version) == "" {
			return errors.New("answered a pin without an image or a version; without the images in use nothing is deleted")
		}
	}
	return nil
}

// withImagesInUse is the runner images' answer with the pins of the images in use added to its own;
// false when either is not there or has no pins array.
func withImagesInUse(runnerImages, inUse json.RawMessage) (json.RawMessage, bool) {
	var own map[string]json.RawMessage
	var ownPins, added struct {
		Pins *[]json.RawMessage `json:"pins"`
	}
	if json.Unmarshal(runnerImages, &own) != nil || json.Unmarshal(runnerImages, &ownPins) != nil ||
		json.Unmarshal(inUse, &added) != nil || ownPins.Pins == nil || added.Pins == nil {
		return nil, false
	}
	if len(*added.Pins) == 0 {
		return runnerImages, true
	}
	pins, err := json.Marshal(append(*ownPins.Pins, *added.Pins...))
	if err != nil {
		return nil, false
	}
	own["pins"] = pins
	out, err := json.Marshal(own)
	return out, err == nil
}
