package gc

import (
	"encoding/json"
	"slices"
	"testing"
)

func TestTheBuildersGetTheImagesInUseOnlyWhenBothSourcesAnswered(t *testing.T) {
	const own = `{"pins":[{"ecosystem":"docker","name":"qits/workspace","version":"1"},{"ecosystem":"go","name":"x","version":"2"},{"ecosystem":"docker","name":"golang","version":"1.27"}]}`
	const external = `[{"name":"golang","version":"1.27"},{"name":"node","version":"24-alpine"}]`
	for _, c := range []struct {
		own, external string
		want          []string
	}{
		{own, external, []string{"golang:1.27", "node:24-alpine", "qits/workspace:1"}},
		{own, "", nil},
		{"", external, nil},
		{own, "[]", nil},
		{`{"pins":[]}`, external, nil},
	} {
		got := buildImagePins(func(step string) (json.RawMessage, bool) {
			text := map[string]string{StepPinsDependencies: c.own, StepPinsMirrorImages: c.external}[step]
			return json.RawMessage(text), text != ""
		})
		if !slices.Equal(got, c.want) {
			t.Errorf("%s %s: %v, want %v", c.own, c.external, got, c.want)
		}
	}
}
