package gc

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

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
	StepPinsRunnerImages     = "pins.runner-images"
	StepPinsImagesInUse      = "pins.images-in-use"
	StepPinsAgentImages      = "pins.agent-images"
	StepPinsNodeImages       = "pins.node-images"
	StepPinsComparison       = "pins.comparison"
	StepPinsBaselines        = "pins.baselines"
	StepPinsMirrorImages     = "pins.mirror-images"
	StepArtifactsPlan        = "artifacts.plan"
	StepArtifactsSweep       = "artifacts.sweep"
	StepContainersBuildCache = "containers.build-cache"
	StepReposCatalogue       = "repos.catalogue"
	StepBranchesSweep        = "branches.sweep"
	StepBranchesStale        = "branches.stale"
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
	BaselinePinsPath      = "/githost/api/gc/baseline-pins"
)

// pinStepIDs are the pin sources every step that deletes depends on.
var pinStepIDs = []string{
	StepPinsDeployments,
	StepPinsDependencies,
	StepPinsWorkspaces,
	StepPinsProjects,
	StepPinsRunnerImages,
}

// registryPinStepIDs are those of the steps that delete in the registry. Only these send the images in
// use and those of the agents and the nodes on, so one target or node that does not say what it uses, or
// nodes-control when it does not answer, stops nothing else (qits-5448, qits-5791, qits-5958).
var registryPinStepIDs = append(slices.Clone(pinStepIDs), StepPinsImagesInUse, StepPinsAgentImages, StepPinsNodeImages)

func withPins(own string) []string { return append([]string{own}, pinStepIDs...) }

func pinsThen(own string) []string { return append(slices.Clone(pinStepIDs), own) }

// Process is the gc TechnicalProcess.
type Process struct {
	Config  config.GcConfig
	Sleeper Sleeper
	// StaleBranchesOnlyReport makes branches.stale ask for a dry run in every run.
	StaleBranchesOnlyReport bool
	// Now is the time by which a node's list of images is old; nil is time.Now.
	Now func() time.Time
}

// New creates a gc Process with the given configuration.
func New(cfg config.GcConfig) *Process {
	return &Process{
		Config:  cfg,
		Sleeper: DefaultSleeper,

		StaleBranchesOnlyReport: staleBranchesOnlyReport,
	}
}

func (p *Process) Kind() string { return Kind }
func (p *Process) Name() string { return "Garbage collection" }
func (p *Process) Description() string {
	return "Reads the platform's pin set once, then asks every store's own owner to delete what" +
		" nothing pins: registry identities and blobs (qits-artifacts), what the runner of every" +
		" connected target keeps in its own builder (through qits-system), service" +
		" clients nothing claims (qits-idp), stale branches of finished work items (qits-projects)," +
		" and mirrored images no manifest pins (qits-mirror)." +
		" Measures every target's disk and the registry store before and after, and last asks" +
		" qits-toggles to ticket every toggle no deployed pact uses any more."
}
func (p *Process) DryRunnable() bool    { return true }
func (p *Process) AgentStartable() bool { return true }

// Steps returns the 26 steps of the gc process in exact declaration order.
func (p *Process) Steps() []process.StepDefinition {
	return []process.StepDefinition{
		{
			ID:        StepUsageBefore,
			Name:      "Disk usage before",
			Target:    p.diskUsageTarget(),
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
		p.pinStep(PinSources[4]),
		p.pinStep(PinSources[5]),
		p.pinStep(PinSources[6]),
		{
			ID:        StepPinsNodeImages,
			Name:      "Images of the nodes",
			Target:    peer.TargetNodes,
			DependsOn: []string{},
			Body: func(ctx context.Context, rc *process.RunContext) process.StepResult {
				return ReadNodesImages(ctx, rc.Peers, p.Config.PinsRetryAttempts, p.Config.PinsRetryDelay, p.Sleeper, p.Now)
			},
		},
		{
			ID:        StepPinsComparison,
			Name:      "Compare the images in use with those of the nodes",
			Target:    peer.TargetArtifacts,
			DependsOn: slices.Clone(registryPinStepIDs),
			Body:      p.comparison,
		},
		{
			ID:        StepPinsBaselines,
			Name:      "Test baseline pins",
			Target:    peer.TargetGithost,
			DependsOn: slices.Clone(pinStepIDs),
			Body:      p.baselinePins,
		},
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
			DependsOn: slices.Clone(registryPinStepIDs),
			Body: func(ctx context.Context, rc *process.RunContext) process.StepResult {
				return p.postPins(ctx, rc, "/artifacts/api/gc/plan",
					func(a peer.Answer) string { return ArtifactsPlan(a.RawJSON) },
					func(a peer.Answer) string {
						if rc.DryRun {
							return ArtifactsPlanProblems(a.RawJSON)
						}
						return ""
					},
				)
			},
		},
		{
			ID:        StepArtifactsSweep,
			Name:      "Sweep the registry",
			Target:    peer.TargetArtifacts,
			DependsOn: append([]string{StepArtifactsPlan}, registryPinStepIDs...),
			Body: func(ctx context.Context, rc *process.RunContext) process.StepResult {
				if rc.DryRun {
					return process.Skipped("dry run")
				}
				if _, failed := rc.Failure(StepPinsComparison); failed && fromNodesAlone(p.Config) {
					return process.SkippedByFailure(StepPinsComparison)
				}
				return p.postPins(ctx, rc, "/artifacts/api/gc/sweep",
					func(a peer.Answer) string { return ArtifactsSweep(a.RawJSON) },
					func(a peer.Answer) string { return ArtifactsSweepProblems(a.RawJSON) },
				)
			},
		},
		{
			ID:        StepContainersBuildCache,
			Name:      "Clean the runners' own builders",
			Target:    peer.TargetSystem,
			DependsOn: withPins(StepUsageBefore),
			Body: func(ctx context.Context, rc *process.RunContext) process.StepResult {
				if !p.Config.RunnerBuildersEnabled {
					return process.Skipped("the runners have no builders of their own any more (QITS_ORCHESTRATOR_GC_RUNNER_BUILDERS_ENABLED)")
				}
				body := buildCacheBody(rc)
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
				body, leftOut := p.branchesBody(rc)
				return process.Of(
					rc.Peers.Post(ctx, peer.TargetWorkspaces, "/workspaces/api/gc/branches", &body),
					func(a peer.Answer) string { return BranchesSweep(a.RawJSON) + leftOutOfSweep(leftOut) },
				)
			},
		},
		{
			// After branches.sweep, which takes the merged ones, but without an edge to it: it needs
			// nothing of that step.
			ID:        StepBranchesStale,
			Name:      "Remove stale branches of finished items",
			Target:    peer.TargetProjects,
			DependsOn: slices.Clone(pinStepIDs),
			Body:      p.staleBranches,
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
			Target:    p.diskUsageTarget(),
			DependsOn: []string{StepArtifactsSweep, StepContainersBuildCache},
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
//
// When the images in use come from the nodes alone (qits-5958), so do these figures: the file systems
// that the agents measure anyway.
func (p *Process) diskUsage(ctx context.Context, rc *process.RunContext) process.StepResult {
	if fromNodesAlone(p.Config) {
		return process.Of(
			rc.Peers.Get(ctx, peer.TargetNodes, NodeResourcesPath),
			func(a peer.Answer) string { return NodesDiskUsage(a.RawJSON) },
		)
	}
	if rc.Trigger == process.TriggerEvent {
		return process.Skipped(DiskUsageSkippedForDeployment)
	}
	return askEveryTarget(ctx, rc, hostDoor{
		method: http.MethodGet, door: DoorDiskUsage,
		timeout: p.Config.HostCleanupCallTimeout, summarize: DiskUsage,
	})
}

func (p *Process) diskUsageTarget() string {
	if fromNodesAlone(p.Config) {
		return peer.TargetNodes
	}
	return peer.TargetSystem
}

func (p *Process) pinStep(src PinSource) process.StepDefinition {
	return process.StepDefinition{
		ID:        src.StepID,
		Name:      src.StepName,
		Target:    src.Target,
		DependsOn: []string{},
		Body: func(ctx context.Context, rc *process.RunContext) process.StepResult {
			if fromNodesAlone(p.Config) && ofQitsSystem(src.StepID) {
				return process.Skipped("the images in use come from the nodes alone")
			}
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
	return sentWithout(res, "image pins", StepPinsMirrorImages, failure, hasFailure)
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

// branchesBody names each repository of the catalogue by its project's slug and its name (qits-4936).
// One that lacks either, or a main branch to compare with, is left out and counted: its branches stay.
// The main branch itself is not sent. A name can become another repository's after the catalogue was
// read, and that one's branches must not be compared with this one's main branch: qits-workspaces
// takes the one of the repository it finds.
func (p *Process) branchesBody(rc *process.RunContext) (body string, leftOut int) {
	type sweepRepo struct {
		ProjectSlug string `json:"projectSlug"`
		Name        string `json:"name"`
	}
	repos := []sweepRepo{}
	if raw, ok := rc.Answer(StepReposCatalogue); ok {
		var doc struct {
			Repositories []struct {
				ProjectSlug string `json:"projectSlug"`
				Name        string `json:"name"`
				MainBranch  string `json:"mainBranch"`
			} `json:"repositories"`
		}
		if json.Unmarshal(raw, &doc) == nil {
			for _, r := range doc.Repositories {
				if strings.TrimSpace(r.ProjectSlug) == "" || strings.TrimSpace(r.Name) == "" || strings.TrimSpace(r.MainBranch) == "" {
					leftOut++
					continue
				}
				repos = append(repos, sweepRepo{ProjectSlug: r.ProjectSlug, Name: r.Name})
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
	return string(b), leftOut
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

// buildCacheBody names the images in use (qits-5447): a runner's own builder keeps by them, never by
// size. It sends no size for docker's build cache and the other builders, which the runner cleans until
// that ends too (qits-5496): it takes its own default for them, 10 GiB each.
func buildCacheBody(rc *process.RunContext) string {
	payload := struct {
		DryRun     bool     `json:"dryRun"`
		KeepImages []string `json:"keepImages,omitempty"`
	}{
		DryRun:     rc.DryRun,
		KeepImages: buildImagePins(rc.Answer),
	}
	b, _ := json.Marshal(payload)
	return string(b)
}
