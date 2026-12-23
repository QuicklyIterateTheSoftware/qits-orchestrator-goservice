package gc

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"time"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/peer"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
)

// PinSource describes one platform pin source.
type PinSource struct {
	StepID   string
	StepName string
	Target   string
	Path     string
	Member   string
	Summary  func(peer.Answer) string
}

// PinSources are the keep-set pin sources that are gc steps of their own, in declaration order.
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
}

// RunnerImagePinSource is qits-system's runner image pins (qits-4786). It is no step of its own:
// artifacts.plan reads it, because a new dependsOn edge would break the deployed consumers' pacts.
// Its StepID only keys the answer in the run context and in a PinReading.
var RunnerImagePinSource = PinSource{
	StepID:   RunnerImagePinsKey,
	StepName: "Runner image pins",
	Target:   peer.TargetSystem,
	Path:     "/system/api/pins",
	Member:   "runnerImages",
	Summary:  func(a peer.Answer) string { return RunnerImagePins(a.RawJSON) },
}

// registryPinSources are everything qits-artifacts is handed.
var registryPinSources = append(append([]PinSource(nil), PinSources...), RunnerImagePinSource)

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
	return ReadPin(ctx, peers, source.Target, source.Path, source.Summary, attempts, delay, sleeper)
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

// PinsObject builds the {"deployments": ..., "dependencies": ..., ...} JSON object of PinSources
// in declaration order, omitting any source without an answer. It is what qits-githost is handed.
func PinsObject(answerFn func(stepID string) (json.RawMessage, bool)) json.RawMessage {
	return pinsObject(PinSources, answerFn)
}

func pinsObject(sources []PinSource, answerFn func(stepID string) (json.RawMessage, bool)) json.RawMessage {
	var buf bytes.Buffer
	buf.WriteByte('{')
	first := true
	for _, src := range sources {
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

// PinsBody builds {"pins": {...}} as qits-artifacts takes it: PinsObject plus runnerImages.
func PinsBody(answerFn func(stepID string) (json.RawMessage, bool)) string {
	var buf bytes.Buffer
	buf.WriteString(`{"pins":`)
	buf.Write(pinsObject(registryPinSources, answerFn))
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

// PinReading holds the five pin reads of one moment.
type PinReading struct {
	Reads []PinRead
}

// ReadAllPins reads every source qits-artifacts is handed, in declaration order.
func ReadAllPins(ctx context.Context, peers peer.Client, attempts int, delay time.Duration, sleeper Sleeper) PinReading {
	reads := make([]PinRead, 0, len(registryPinSources))
	for _, src := range registryPinSources {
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

// Body returns {"pins": {...}} omitting any failed pin source.
func (r PinReading) Body() string {
	return PinsBody(r.Answer)
}
