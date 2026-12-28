package gc

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/peer"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
)

// PinSource describes one of the seven platform pin sources.
type PinSource struct {
	StepID   string
	StepName string
	Target   string
	Path     string
	// Member is the answer's name in the pins that are sent on. The images in use and those of the
	// agents have none: qits-artifacts gets them within the runner images (RegistryPinsObject).
	Member  string
	Summary func(peer.Answer) string
	// Check says what is wrong with an answer that is JSON but no pin set; nil checks nothing.
	Check func(json.RawMessage) error
}

// PinSources are the seven keep-set pin sources in declaration order.
var PinSources = []PinSource{
	{
		StepID:   StepPinsDeployments,
		StepName: "Deployment pins",
		Target:   peer.TargetDeployments,
		Path:     "/deployments/api/pins",
		Member:   "deployments",
		Summary:  func(a peer.Answer) string { return DeploymentPins(a.RawJSON) },
	},
	{
		StepID:   StepPinsDependencies,
		StepName: "Dependency pins",
		Target:   peer.TargetMaintenance,
		Path:     "/maintenance/api/pins",
		Member:   "dependencies",
		Summary:  func(a peer.Answer) string { return DependencyPins(a.RawJSON) },
	},
	{
		StepID:   StepPinsWorkspaces,
		StepName: "Workspace launch pins",
		Target:   peer.TargetWorkspaces,
		Path:     "/workspaces/api/pins",
		Member:   "workspaceLaunches",
		Summary:  func(a peer.Answer) string { return WorkspaceLaunchPins(a.RawJSON) },
	},
	{
		StepID:   StepPinsProjects,
		StepName: "Project launch pins",
		Target:   peer.TargetProjects,
		Path:     "/projects/api/pins",
		Member:   "projectLaunches",
		Summary:  func(a peer.Answer) string { return ProjectLaunchPins(a.RawJSON) },
	},
	{
		StepID:   StepPinsRunnerImages,
		StepName: "Runner image pins",
		Target:   peer.TargetSystem,
		Path:     "/system/api/pins",
		Member:   "runnerImages",
		Summary:  func(a peer.Answer) string { return RunnerImagePins(a.RawJSON) },
	},
	{
		StepID:   StepPinsImagesInUse,
		StepName: "Images in use on the targets",
		Target:   peer.TargetSystem,
		Path:     "/system/api/pins/images-in-use",
		Summary:  func(a peer.Answer) string { return ImagesInUse(a.RawJSON) },
		Check:    checkImagesInUse,
	},
	{
		StepID:   StepPinsAgentImages,
		StepName: "Images of the nodes' agents",
		Target:   peer.TargetNodes,
		Path:     "/nodes/api/pins/images",
		Summary:  func(a peer.Answer) string { return AgentImages(a.RawJSON) },
		Check:    checkAgentImages,
	},
}

// Sleeper waits between 503 retries; tests inject a no-op sleeper.
type Sleeper func(ctx context.Context, d time.Duration) error

// DefaultSleeper sleeps for d or returns ctx.Err() if cancelled.
func DefaultSleeper(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// ReadPinSource reads one PinSource with 503 retry semantics.
func ReadPinSource(
	ctx context.Context,
	peers peer.Client,
	source PinSource,
	attempts int,
	delay time.Duration,
	sleeper Sleeper,
) process.StepResult {
	res := ReadPin(ctx, peers, source.Target, source.Path, source.Summary, attempts, delay, sleeper)
	if res.Status != process.StatusSucceeded || source.Check == nil {
		return res
	}
	if err := source.Check(res.Answer.RawJSON); err != nil {
		errMsg := res.Call.URL + " " + err.Error()
		return process.StepResult{Status: process.StatusFailed, Call: res.Call, Answer: res.Answer, Error: &errMsg}
	}
	return res
}

// ReadPin performs a keep-set GET, retrying only on HTTP 503 up to attempts times.
func ReadPin(
	ctx context.Context,
	peers peer.Client,
	target, path string,
	summary func(peer.Answer) string,
	attempts int,
	delay time.Duration,
	sleeper Sleeper,
) process.StepResult {
	if attempts < 1 {
		attempts = 1
	}
	if sleeper == nil {
		sleeper = DefaultSleeper
	}
	res := process.OfKeepSet(peers.Get(ctx, target, path), summary)
	made := 1
	for made < attempts && answered503(res) {
		if err := sleeper(ctx, delay); err != nil {
			res.Interrupted = true
			break
		}
		res = process.OfKeepSet(peers.Get(ctx, target, path), summary)
		made++
	}
	if made == 1 {
		return res
	}
	if res.Status == process.StatusSucceeded && res.Summary != nil {
		s := fmt.Sprintf("%s (after %d attempts)", *res.Summary, made)
		res.Summary = &s
		return res
	}
	if res.Error != nil {
		e := fmt.Sprintf("%s (%d attempts, %s apart)", *res.Error, made, spellDelay(delay))
		res.Error = &e
	}
	return res
}

func answered503(res process.StepResult) bool {
	return res.Status == process.StatusFailed &&
		res.Answer != nil &&
		res.Answer.Error == nil &&
		res.Answer.HTTPStatus != nil &&
		*res.Answer.HTTPStatus == 503
}

func spellDelay(d time.Duration) string {
	ms := d.Milliseconds()
	if ms%1000 == 0 {
		return fmt.Sprintf("%ds", ms/1000)
	}
	return fmt.Sprintf("%dms", ms)
}

// PinsObject builds the {"deployments": ..., "dependencies": ..., ...} JSON object
// in declaration order, omitting any source without an answer. Each is as its source gave it.
//
// The git host gets these. It reads the members it knows by name and runnerImages is none of them, so
// the images in use and those of the agents are not sent to it, and its steps do not depend on them.
func PinsObject(answerFn func(stepID string) (json.RawMessage, bool)) json.RawMessage {
	return pinsObject(answerFn, false)
}

// RegistryPinsObject is PinsObject for qits-artifacts: the runner images carry the images in use and
// those of the agents as well, and are omitted when one of the three answers is missing. qits-artifacts then refuses to delete anything.
func RegistryPinsObject(answerFn func(stepID string) (json.RawMessage, bool)) json.RawMessage {
	return pinsObject(answerFn, true)
}

func pinsObject(answerFn func(stepID string) (json.RawMessage, bool), imagesInUse bool) json.RawMessage {
	var buf bytes.Buffer
	buf.WriteByte('{')
	first := true
	for _, src := range PinSources {
		if src.Member == "" {
			continue
		}
		raw, ok := answerFn(src.StepID)
		if ok && imagesInUse && src.StepID == StepPinsRunnerImages {
			inUse, _ := answerFn(StepPinsImagesInUse)
			raw, ok = withImagesInUse(raw, inUse)
			if ok {
				agents, _ := answerFn(StepPinsAgentImages)
				raw, ok = withAgentImages(raw, agents)
			}
		}
		if !ok || len(raw) == 0 {
			continue
		}
		if !first {
			buf.WriteByte(',')
		}
		first = false
		key, _ := json.Marshal(src.Member)
		buf.Write(key)
		buf.WriteByte(':')
		buf.Write(raw)
	}
	buf.WriteByte('}')
	return buf.Bytes()
}

// RegistryPinsBody builds {"pins": <RegistryPinsObject>} as JSON text.
func RegistryPinsBody(answerFn func(stepID string) (json.RawMessage, bool)) string {
	var buf bytes.Buffer
	buf.WriteString(`{"pins":`)
	buf.Write(RegistryPinsObject(answerFn))
	buf.WriteByte('}')
	return buf.String()
}

// PinRead pairs one PinSource with its read result.
type PinRead struct {
	Source PinSource
	Result process.StepResult
}

// Succeeded reports whether the read succeeded.
func (r PinRead) Succeeded() bool { return r.Result.Status == process.StatusSucceeded }

// PinReading holds the seven pin reads of one moment.
type PinReading struct {
	Reads []PinRead
}

// ReadAllPins reads all seven PinSources in declaration order.
func ReadAllPins(ctx context.Context, peers peer.Client, attempts int, delay time.Duration, sleeper Sleeper) PinReading {
	reads := make([]PinRead, 0, len(PinSources))
	for _, src := range PinSources {
		reads = append(reads, PinRead{
			Source: src,
			Result: ReadPinSource(ctx, peers, src, attempts, delay, sleeper),
		})
	}
	return PinReading{Reads: reads}
}

// Answer returns a source's parsed JSON answer when its read succeeded.
func (r PinReading) Answer(stepID string) (json.RawMessage, bool) {
	for _, item := range r.Reads {
		if item.Source.StepID == stepID && item.Succeeded() && item.Result.Answer != nil && len(item.Result.Answer.RawJSON) > 0 {
			return item.Result.Answer.RawJSON, true
		}
	}
	return nil, false
}

// Body returns {"pins": {...}} for qits-artifacts, omitting any failed pin source.
func (r PinReading) Body() string {
	return RegistryPinsBody(r.Answer)
}

// buildImagePins is the images the platform's image builds stand on, as
// name:version: the docker pins of the repositories and their open release
// requests, the platform's own and the external ones. nil, which has a runner
// keep by the ones it was given last, unless both sources answered with some.
func buildImagePins(answerFn func(stepID string) (json.RawMessage, bool)) []string {
	type pin struct {
		Ecosystem string `json:"ecosystem"`
		Name      string `json:"name"`
		Version   string `json:"version"`
	}
	var own struct {
		Pins []pin `json:"pins"`
	}
	var external []pin
	ownRaw, ok := answerFn(StepPinsDependencies)
	if !ok || json.Unmarshal(ownRaw, &own) != nil || len(own.Pins) == 0 {
		return nil
	}
	externalRaw, ok := answerFn(StepPinsMirrorImages)
	if !ok || json.Unmarshal(externalRaw, &external) != nil || len(external) == 0 {
		return nil
	}
	var images []string
	for _, p := range own.Pins {
		if p.Ecosystem == "docker" && p.Name != "" && p.Version != "" {
			images = append(images, p.Name+":"+p.Version)
		}
	}
	for _, p := range external {
		if p.Name != "" && p.Version != "" {
			images = append(images, p.Name+":"+p.Version)
		}
	}
	slices.Sort(images)
	return slices.Compact(images)
}
