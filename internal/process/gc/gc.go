package gc

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/peer"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
)

// DiskUsageSkippedForDeployment is the summary of usage.before/usage.after in a deployment-triggered run (qits-4367).
const DiskUsageSkippedForDeployment = "skipped: deployment-triggered run does not size volumes (qits-4367)"

// Process kind and step IDs, matching GcProcess in qits-orchestrator-service.
const (
	Kind = "gc"

	StepUsageBefore          = "usage.before"
	StepArtifactsUsageBefore = "artifacts.usage.before"
	StepPinsDeployments      = "pins.deployments"
	StepPinsDependencies     = "pins.dependencies"
	StepPinsWorkspaces       = "pins.workspaces"
	StepPinsProjects         = "pins.projects"
	// RunnerImagePinsKey is no step: see RunnerImagePinSource.
	RunnerImagePinsKey       = "pins.runner-images"
	StepPinsMirrorImages     = "pins.mirror-images"
	StepArtifactsPlan        = "artifacts.plan"
	StepArtifactsSweep       = "artifacts.sweep"
	StepContainersImages     = "containers.images"
	StepContainersVolumes    = "containers.volumes"
	StepContainersBuildCache = "containers.build-cache"
	StepReposCatalogue       = "repos.catalogue"
	StepBranchesSweep        = "branches.sweep"
	StepTagsSweep            = "tags.sweep"
	StepClaimsIdpClients     = "claims.idp-clients"
	StepIdpServiceClients    = "idp.service-clients"
	StepMirrorSweep          = "mirror.sweep"
	StepArtifactsUsageAfter  = "artifacts.usage.after"
	StepUsageAfter           = "usage.after"
	StepTogglesRetirement    = "toggles.retirement"
)

const (
	StorePath             = "/artifacts/api/store/summary"
	MirrorImagePinsPath   = "/maintenance/api/pins/images"
	MirrorSweepPath       = "/artifacts/api/mirror/gc/sweep"
	TogglesRetirementPath = "/toggles/api/retirement/runs"
	RepositoryRecordsPath = "/githost/api/repository-records"
	TagsSweepPath         = "/githost/api/gc/tags"
)

var pinStepIDs = []string{
	StepPinsDeployments,
	StepPinsDependencies,
	StepPinsWorkspaces,
	StepPinsProjects,
}

func withPins(own string) []string {
	out := make([]string, 0, 1+len(pinStepIDs))
	out = append(out, own)
	out = append(out, pinStepIDs...)
	return out
}

func pinsThen(own string) []string {
	out := make([]string, 0, len(pinStepIDs)+1)
	out = append(out, pinStepIDs...)
	out = append(out, own)
	return out
}

// Process is the gc TechnicalProcess.
type Process struct {
	Config  config.GcConfig
	Sleeper Sleeper
}

// New creates a gc Process with the given configuration.
func New(cfg config.GcConfig) *Process {
	return &Process{
		Config:  cfg,
		Sleeper: DefaultSleeper,
	}
}

func (p *Process) Kind() string { return Kind }
func (p *Process) Name() string { return "Garbage collection" }
func (p *Process) Description() string {
	return "Reads the platform's pin set once, then asks every store's own owner to delete what" +
		" nothing pins: registry identities and blobs (qits-artifacts), host images, orphan" +
		" volumes and buildkit cache (every connected target, through qits-system), service" +
		" clients nothing claims (qits-idp), and mirrored images no manifest pins (qits-mirror)." +
		" Measures every target's disk and the registry store before and after, and last asks" +
		" qits-toggles to ticket every toggle no deployed pact uses any more."
}
func (p *Process) DryRunnable() bool    { return true }
func (p *Process) AgentStartable() bool { return true }

// Steps returns the 21 steps of the gc process in exact declaration order.
func (p *Process) Steps() []process.StepDefinition {
	return []process.StepDefinition{
		{
			ID:        StepUsageBefore,
			Name:      "Disk usage before",
			Target:    peer.TargetSystem,
			DependsOn: []string{},
			Body:      p.diskUsage,
		},
		{
			ID:        StepArtifactsUsageBefore,
			Name:      "Registry store before",
			Target:    peer.TargetArtifacts,
			DependsOn: []string{},
			Body: func(ctx context.Context, rc *process.RunContext) process.StepResult {
				return process.Of(
					rc.Peers.Get(ctx, peer.TargetArtifacts, StorePath),
					func(a peer.Answer) string { return StoreUsage(a.RawJSON) },
				)
			},
		},
		p.pinStep(PinSources[0]),
		p.pinStep(PinSources[1]),
		p.pinStep(PinSources[2]),
		p.pinStep(PinSources[3]),
		{
			ID:        StepPinsMirrorImages,
			Name:      "Mirror image pins",
			Target:    peer.TargetMaintenance,
			DependsOn: []string{},
			Body:      p.mirrorImagePins,
		},
		{
			ID:        StepArtifactsPlan,
			Name:      "Plan the registry collection",
			Target:    peer.TargetArtifacts,
			DependsOn: append([]string(nil), pinStepIDs...),
			Body:      p.artifactsPlan,
		},
		{
			ID:        StepArtifactsSweep,
			Name:      "Sweep the registry",
			Target:    peer.TargetArtifacts,
			DependsOn: withPins(StepArtifactsPlan),
			Body: func(ctx context.Context, rc *process.RunContext) process.StepResult {
				if rc.DryRun {
					return process.Skipped("dry run")
				}
				// The plan's own read, never a second one; without it nothing is swept.
				if _, ok := rc.Answer(RunnerImagePinsKey); !ok {
					return process.Refused("artifacts.plan left no runner image pins — nothing is swept")
				}
				body := PinsBody(rc.Answer)
				return process.OfReport(
					rc.Peers.Post(ctx, peer.TargetArtifacts, "/artifacts/api/gc/sweep", &body),
					func(a peer.Answer) string { return ArtifactsSweep(a.RawJSON) },
					func(a peer.Answer) string { return ArtifactsSweepProblems(a.RawJSON) },
				)
			},
		},
		{
			ID:        StepContainersImages,
			Name:      "Collect host images",
			Target:    peer.TargetSystem,
			DependsOn: append([]string(nil), pinStepIDs...),
			Body: func(ctx context.Context, rc *process.RunContext) process.StepResult {
				body := p.imagesBody(rc)
				return askEveryTarget(ctx, rc, hostDoor{
					method: http.MethodPost, door: DoorGcImages, body: &body,
					timeout: p.Config.HostCleanupCallTimeout, summarize: Images,
				})
			},
		},
		{
			ID:        StepContainersVolumes,
			Name:      "Collect orphan volumes",
			Target:    peer.TargetSystem,
			DependsOn: withPins(StepUsageBefore),
			Body: func(ctx context.Context, rc *process.RunContext) process.StepResult {
				body := p.volumesBody(rc)
				return askEveryTarget(ctx, rc, hostDoor{
					method: http.MethodPost, door: DoorGcVolumes, body: &body,
					timeout: p.Config.HostCleanupCallTimeout, summarize: Volumes,
				})
			},
		},
		{
			ID:        StepContainersBuildCache,
			Name:      "Prune the build cache",
			Target:    peer.TargetSystem,
			DependsOn: withPins(StepUsageBefore),
			Body: func(ctx context.Context, rc *process.RunContext) process.StepResult {
				body := p.buildCacheBody(rc)
				return askEveryTarget(ctx, rc, hostDoor{
					method: http.MethodPost, door: DoorGcBuildCache, body: &body,
					timeout: p.Config.HostCleanupCallTimeout, summarize: BuildCache,
				})
			},
		},
		{
			ID:        StepReposCatalogue,
			Name:      "Repository catalogue",
			Target:    peer.TargetGithost,
			DependsOn: []string{},
			Body: func(ctx context.Context, rc *process.RunContext) process.StepResult {
				return process.Of(
					rc.Peers.Get(ctx, peer.TargetGithost, RepositoryRecordsPath),
					func(a peer.Answer) string { return RepositoryCatalogue(a.RawJSON) },
				)
			},
		},
		{
			ID:        StepBranchesSweep,
			Name:      "Sweep merged branches",
			Target:    peer.TargetWorkspaces,
			DependsOn: withPins(StepReposCatalogue),
			Body: func(ctx context.Context, rc *process.RunContext) process.StepResult {
				body := p.branchesBody(rc)
				return process.Of(
					rc.Peers.Post(ctx, peer.TargetWorkspaces, "/workspaces/api/gc/branches", &body),
					func(a peer.Answer) string { return BranchesSweep(a.RawJSON) },
				)
			},
		},
		{
			ID:        StepTagsSweep,
			Name:      "Decommissioned git tags",
			Target:    peer.TargetGithost,
			DependsOn: pinsThen(StepReposCatalogue),
			Body: func(ctx context.Context, rc *process.RunContext) process.StepResult {
				body := p.tagsSweepBody(rc)
				return process.Of(
					rc.Peers.PostWithTimeout(ctx, peer.TargetGithost, TagsSweepPath, &body, p.Config.TagsSweepCallTimeout),
					func(a peer.Answer) string { return TagsSweep(a.RawJSON) },
				)
			},
		},
		{
			ID:        StepClaimsIdpClients,
			Name:      "Service-client claims",
			Target:    peer.TargetDeployments,
			DependsOn: []string{},
			Body: func(ctx context.Context, rc *process.RunContext) process.StepResult {
				return process.Of(
					rc.Peers.Get(ctx, peer.TargetDeployments, "/deployments/api/claims/idp-clients"),
					func(a peer.Answer) string { return IdpClientClaims(a.RawJSON) },
				)
			},
		},
		{
			ID:        StepIdpServiceClients,
			Name:      "Unclaimed service clients",
			Target:    peer.TargetIdp,
			DependsOn: withPins(StepClaimsIdpClients),
			Body:      serviceClients,
		},
		{
			ID:        StepMirrorSweep,
			Name:      "Evict the mirror",
			Target:    peer.TargetArtifacts,
			DependsOn: []string{},
			Body:      p.mirrorSweep,
		},
		{
			ID:        StepArtifactsUsageAfter,
			Name:      "Registry store after",
			Target:    peer.TargetArtifacts,
			DependsOn: []string{StepArtifactsSweep},
			Body: func(ctx context.Context, rc *process.RunContext) process.StepResult {
				return process.Of(
					rc.Peers.Get(ctx, peer.TargetArtifacts, StorePath),
					func(a peer.Answer) string { return StoreUsage(a.RawJSON) },
				)
			},
		},
		{
			ID:        StepUsageAfter,
			Name:      "Disk usage after",
			Target:    peer.TargetSystem,
			DependsOn: []string{StepArtifactsSweep, StepContainersImages, StepContainersVolumes, StepContainersBuildCache},
			Body:      p.diskUsage,
		},
		{
			ID:        StepTogglesRetirement,
			Name:      "Retire unused toggles",
			Target:    peer.TargetToggles,
			DependsOn: []string{},
			Body:      togglesRetirement,
		},
	}
}

// diskUsage is usage.before and usage.after: every connected target's docker system df.
//
// A deployment-triggered run (process.TriggerEvent, started by schedule.GcDeployTrigger) does not
// call any target (qits-4367): docker system df sizes every volume, and on 2026-12-22 it timed out
// at 120 s on a busy node and kept dockerd busy afterwards. Four such runs started in one hour, so
// the sizing there cost more than the figures were worth. The step is skipped by policy, which
// does not cascade to its dependents. A scheduled or manual run still measures.
func (p *Process) diskUsage(ctx context.Context, rc *process.RunContext) process.StepResult {
	if rc.Trigger == process.TriggerEvent {
		return process.Skipped(DiskUsageSkippedForDeployment)
	}
	return askEveryTarget(ctx, rc, hostDoor{
		method: http.MethodGet, door: DoorDiskUsage,
		timeout: p.Config.HostCleanupCallTimeout, summarize: DiskUsage,
	})
}

// artifactsPlan reads qits-system's runner image pins (qits-4786) and asks qits-artifacts for a
// plan with them. Unread, it fails, and artifacts.sweep is skipped with it.
func (p *Process) artifactsPlan(ctx context.Context, rc *process.RunContext) process.StepResult {
	read := ReadPinSource(ctx, rc.Peers, RunnerImagePinSource, p.Config.PinsRetryAttempts, p.Config.PinsRetryDelay, p.Sleeper)
	if read.Status != process.StatusSucceeded {
		reason := ""
		if read.Error != nil {
			reason = *read.Error
		}
		msg := "qits-system's runner image pins could not be read: " + reason + " — nothing is planned or swept"
		return process.StepResult{Status: process.StatusFailed, Call: read.Call, Answer: read.Answer, Error: &msg, Interrupted: read.Interrupted}
	}
	rc.Record(RunnerImagePinsKey, read.Answer.RawJSON, read.Summary)

	body := PinsBody(rc.Answer)
	res := process.OfReport(
		rc.Peers.Post(ctx, peer.TargetArtifacts, "/artifacts/api/gc/plan", &body),
		func(a peer.Answer) string { return ArtifactsPlan(a.RawJSON) },
		func(a peer.Answer) string {
			if rc.DryRun {
				return ArtifactsPlanProblems(a.RawJSON)
			}
			return ""
		},
	)
	if res.Summary != nil && read.Summary != nil {
		summary := *res.Summary + "; " + *read.Summary
		res.Summary = &summary
	}
	return res
}

func (p *Process) pinStep(src PinSource) process.StepDefinition {
	return process.StepDefinition{
		ID:        src.StepID,
		Name:      src.StepName,
		Target:    src.Target,
		DependsOn: []string{},
		Body: func(ctx context.Context, rc *process.RunContext) process.StepResult {
			return ReadPinSource(ctx, rc.Peers, src, p.Config.PinsRetryAttempts, p.Config.PinsRetryDelay, p.Sleeper)
		},
	}
}

func (p *Process) mirrorImagePins(ctx context.Context, rc *process.RunContext) process.StepResult {
	res := ReadPin(
		ctx,
		rc.Peers,
		peer.TargetMaintenance,
		MirrorImagePinsPath,
		func(a peer.Answer) string { return MirrorImagePins(a.RawJSON) },
		p.Config.PinsRetryAttempts,
		p.Config.PinsRetryDelay,
		p.Sleeper,
	)
	if res.Status != process.StatusSucceeded {
		return res
	}
	var arr []json.RawMessage
	if res.Answer == nil || json.Unmarshal(res.Answer.RawJSON, &arr) != nil || len(arr) == 0 {
		errMsg := res.Call.URL + " answered no image pins; an empty or non-array image pin set is not a pin set"
		return process.StepResult{
			Status: process.StatusFailed,
			Call:   res.Call,
			Answer: res.Answer,
			Error:  &errMsg,
		}
	}
	return res
}

func (p *Process) mirrorSweep(ctx context.Context, rc *process.RunContext) process.StepResult {
	failure, hasFailure := rc.Failure(StepPinsMirrorImages)
	var images json.RawMessage
	if !hasFailure {
		if raw, ok := rc.Answer(StepPinsMirrorImages); ok {
			var arr []json.RawMessage
			if json.Unmarshal(raw, &arr) == nil && len(arr) > 0 {
				images = raw
			}
		}
	}
	var buf bytes.Buffer
	buf.WriteByte('{')
	if len(images) > 0 {
		buf.WriteString(`"pins":{"images":`)
		buf.Write(images)
		buf.WriteString(`},`)
	}
	fmt.Fprintf(&buf, `"dryRun":%t}`, rc.DryRun)
	body := buf.String()

	res := process.Of(
		rc.Peers.PostWithTimeout(ctx, peer.TargetArtifacts, MirrorSweepPath, &body, p.Config.MirrorSweepCallTimeout),
		func(a peer.Answer) string { return MirrorSweep(a.RawJSON) },
	)
	if len(images) > 0 {
		return res
	}
	reason := StepPinsMirrorImages + " gave no image pins"
	if hasFailure {
		reason = StepPinsMirrorImages + " failed: " + failure
	}
	absent := "sent without image pins (" + reason + ")"
	if res.Status == process.StatusSucceeded {
		sum := absent
		if res.Summary != nil {
			sum = absent + "; " + *res.Summary
		}
		res.Summary = &sum
		return res
	}
	errMsg := absent
	if res.Error != nil {
		errMsg = *res.Error + "; " + absent
	}
	res.Error = &errMsg
	return res
}

func togglesRetirement(ctx context.Context, rc *process.RunContext) process.StepResult {
	path := TogglesRetirementPath
	if rc.DryRun {
		path += "?dryRun=true"
	}
	return process.Of(
		rc.Peers.Post(ctx, peer.TargetToggles, path, nil),
		func(a peer.Answer) string { return TogglesRetirement(a.RawJSON) },
	)
}

func (p *Process) imagesBody(rc *process.RunContext) string {
	keep := []string{}
	if raw, ok := rc.Answer(StepPinsDeployments); ok {
		var doc struct {
			Pins []struct {
				ApplicationName string   `json:"applicationName"`
				Shas            []string `json:"shas"`
			} `json:"pins"`
		}
		if json.Unmarshal(raw, &doc) == nil {
			for _, pin := range doc.Pins {
				if strings.TrimSpace(pin.ApplicationName) == "" {
					continue
				}
				for _, sha := range pin.Shas {
					if strings.TrimSpace(sha) != "" {
						keep = append(keep, "qits/"+pin.ApplicationName+":"+sha)
					}
				}
			}
		}
	}
	prefixes := p.Config.ImageKeepPrefixes
	if prefixes == nil {
		prefixes = []string{}
	}
	payload := struct {
		DryRun       bool     `json:"dryRun"`
		MinAge       string   `json:"minAge"`
		Keep         []string `json:"keep"`
		KeepPrefixes []string `json:"keepPrefixes"`
	}{
		DryRun:       rc.DryRun,
		MinAge:       config.FormatISODuration(p.Config.ImageMinAge),
		Keep:         keep,
		KeepPrefixes: prefixes,
	}
	b, _ := json.Marshal(payload)
	return string(b)
}

func (p *Process) branchesBody(rc *process.RunContext) string {
	type sweepRepo struct {
		ID         string `json:"id"`
		Name       string `json:"name"`
		MainBranch string `json:"mainBranch"`
	}
	repos := []sweepRepo{}
	if raw, ok := rc.Answer(StepReposCatalogue); ok {
		var doc struct {
			Repositories []struct {
				ID         string `json:"id"`
				Name       string `json:"name"`
				MainBranch string `json:"mainBranch"`
			} `json:"repositories"`
		}
		if json.Unmarshal(raw, &doc) == nil {
			for _, r := range doc.Repositories {
				if strings.TrimSpace(r.ID) == "" {
					continue
				}
				repos = append(repos, sweepRepo{
					ID:         r.ID,
					Name:       r.Name,
					MainBranch: r.MainBranch,
				})
			}
		}
	}
	prefixes := p.Config.BranchKeepPrefixes
	if prefixes == nil {
		prefixes = []string{}
	}
	payload := struct {
		DryRun       bool        `json:"dryRun"`
		Repositories []sweepRepo `json:"repositories"`
		KeepPrefixes []string    `json:"keepPrefixes"`
	}{
		DryRun:       rc.DryRun,
		Repositories: repos,
		KeepPrefixes: prefixes,
	}
	b, _ := json.Marshal(payload)
	return string(b)
}

func (p *Process) tagsSweepBody(rc *process.RunContext) string {
	var buf bytes.Buffer
	fmt.Fprintf(&buf, `{"dryRun":%t,"pins":`, rc.DryRun)
	buf.Write(PinsObject(rc.Answer))
	buf.WriteByte('}')
	return buf.String()
}

func serviceClients(ctx context.Context, rc *process.RunContext) process.StepResult {
	var claims json.RawMessage
	if raw, ok := rc.Answer(StepClaimsIdpClients); ok {
		var doc struct {
			Claims json.RawMessage `json:"claims"`
		}
		if json.Unmarshal(raw, &doc) == nil {
			claims = bytes.TrimSpace(doc.Claims)
		}
	}
	var arr []json.RawMessage
	if len(claims) == 0 || json.Unmarshal(claims, &arr) != nil || len(arr) == 0 {
		return process.Refused(
			StepClaimsIdpClients +
				" answered no claims; an empty claim set is never sent, because it would leave every service client unclaimed",
		)
	}
	var buf bytes.Buffer
	fmt.Fprintf(&buf, `{"dryRun":%t,"claims":`, rc.DryRun)
	buf.Write(claims)
	buf.WriteByte('}')
	body := buf.String()
	return process.Of(
		rc.Peers.Post(ctx, peer.TargetIdp, "/idp/api/gc/service-clients", &body),
		func(a peer.Answer) string { return IdpServiceClients(a.RawJSON) },
	)
}

func (p *Process) volumesBody(rc *process.RunContext) string {
	payload := struct {
		DryRun bool   `json:"dryRun"`
		MinAge string `json:"minAge"`
	}{
		DryRun: rc.DryRun,
		MinAge: config.FormatISODuration(p.Config.VolumeMinAge),
	}
	b, _ := json.Marshal(payload)
	return string(b)
}

func (p *Process) buildCacheBody(rc *process.RunContext) string {
	payload := struct {
		DryRun                  bool  `json:"dryRun"`
		KeepStorageBytes        int64 `json:"keepStorageBytes"`
		BuilderKeepStorageBytes int64 `json:"builderKeepStorageBytes"`
	}{
		DryRun:                  rc.DryRun,
		KeepStorageBytes:        p.Config.BuildCacheKeepBytes,
		BuilderKeepStorageBytes: p.Config.BuilderCacheKeepBytes,
	}
	b, _ := json.Marshal(payload)
	return string(b)
}
