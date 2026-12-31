package gc

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/peer"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
)

// PinSource describes one of the five platform pin sources.
type PinSource struct {
	StepID   string
	StepName string
	Target   string
	Path     string
	// Member is the answer's name in the pins that are sent on. The images of the
	// agents have none: qits-artifacts gets them within those of the nodes (RegistryPinsObject).
	Member  string
	Summary func(peer.Answer) string
	// Check says what is wrong with an answer that is JSON but no pin set; nil checks nothing.
	Check func(json.RawMessage) error
}

// PinSources are the five keep-set pin sources in declaration order.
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
// The git host gets these. It has no use for the images of the nodes and their agents, so they are not
// sent to it, and its steps do not depend on them.
func PinsObject(answerFn func(stepID string) (json.RawMessage, bool)) json.RawMessage {
	var buf bytes.Buffer
	buf.WriteByte('{')
	first := true
	for _, src := range PinSources {
		if src.Member == "" {
			continue
		}
		raw, ok := answerFn(src.StepID)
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

// RegistryPinsObject is PinsObject for qits-artifacts, with the member nodeImages built from
// pins.agent-images (GET /nodes/api/pins/images) alone (qits-6069).
//
// When pins.agent-images is missing, the member is not sent: qits-artifacts then refuses to delete
// anything.
func RegistryPinsObject(answerFn func(stepID string) (json.RawMessage, bool)) json.RawMessage {
	return RegistryPinsObjectAt(answerFn, time.Now())
}

// RegistryPinsObjectAt is RegistryPinsObject with an explicit fallback clock when pins.agent-images
// carries no generatedAt.
func RegistryPinsObjectAt(answerFn func(stepID string) (json.RawMessage, bool), now time.Time) json.RawMessage {
	pins := PinsObject(answerFn)
	agents, _ := answerFn(StepPinsAgentImages)
	ofNodes, ok := nodeImages(agents, now)
	if !ok {
		return pins
	}
	out := strings.TrimSuffix(string(pins), "}")
	if len(out) > 1 {
		out += ","
	}
	return json.RawMessage(out + `"nodeImages":` + string(ofNodes) + "}")
}

// PinRead pairs one PinSource with its read result.
type PinRead struct {
	Source PinSource
	Result process.StepResult
}

// Succeeded reports whether the read succeeded.
func (r PinRead) Succeeded() bool { return r.Result.Status == process.StatusSucceeded }

// PinReading holds the pin reads of one moment.
type PinReading struct {
	Reads []PinRead
	Now   time.Time
}

// ReadAllPins reads the PinSources in declaration order.
func ReadAllPins(ctx context.Context, peers peer.Client, cfg config.GcConfig, sleeper Sleeper, now func() time.Time) PinReading {
	at := time.Now()
	if now != nil {
		at = now()
	}
	out := PinReading{Now: at}
	for _, src := range PinSources {
		out.Reads = append(out.Reads, PinRead{
			Source: src,
			Result: ReadPinSource(ctx, peers, src, cfg.PinsRetryAttempts, cfg.PinsRetryDelay, sleeper),
		})
	}
	return out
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
	at := r.Now
	if at.IsZero() {
		at = time.Now()
	}
	return `{"pins":` + string(RegistryPinsObjectAt(r.Answer, at)) + "}"
}
