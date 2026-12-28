package contracts_test

import (
	"context"
	"crypto/sha1"
	_ "embed"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/peer"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/gc"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/sbomcheck"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/scan"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/testkit"
)

//go:embed testdata/planGcRepositoriesWithSuppliedPins.json
var artifactsCleanupPlanJSON string

const (
	stateTheGcProcess                = "the gc process"
	stateTheGcProcessBeforeFirstRun  = "the gc process before its first run"
	stateAFinishedGcDryRun           = "a finished gc dry run"
	stateARunningGcRun               = "a running gc run"
	stateNoActiveGcRun               = "no active gc run"
	stateARepositoryTheCleanupCanPln = "a repository the cleanup can plan"
	stateTheScanProcess              = "the scan process"
	stateAFinishedScanRun            = "a finished scan run"
	stateOneStepOfAFinishedScanRun   = "one step of a finished scan run"
	stateNoActiveScanRun             = "no active scan run"
	stateTheSbomCheckProcess         = "the sbom-check process"
	stateAFinishedSbomCheckRun       = "a finished sbom-check run"
	stateNoActiveSbomCheckRun        = "no active sbom-check run"

	seededInternalScan = "6f1c2a3b-4d5e-4f60-8a7b-9c0d1e2f3a4b"
	seededExternalScan = "7a2b3c4d-5e6f-4a70-8b8c-9d0e1f2a3b4c"
	seededSbomReport   = `{"ranAt":"2026-10-01T02:15:00Z","filed":true,"entries":[{"project":"qits","repository":"qits-ci-service","ecosystem":"maven","name":"eu.wohlben.qits:qits-ci","version":"2026.930.1","reason":"MISSING"}],"warnings":[],"tickets":[{"project":"qits","ecosystem":"maven","name":"eu.wohlben.qits:qits-ci","ticketSlug":"qits-703","versions":["2026.930.1"]}]}`

	runningRunFinishedSteps = 3

	// The host steps' answers (qits-4263): one connected target, localhost, through qits-system.
	seededTargets          = `[{"id":"t-1","name":"localhost","connected":true,"hostCleanup":"NODE"}]`
	seededDiskUsageReport  = `{"types":[{"Type":"Images","TotalCount":"3","Active":"1","Size":"2.1GB","Reclaimable":"1.4GB (66%)"},{"Type":"Build Cache","TotalCount":"0","Active":"0","Size":"0B","Reclaimable":"0B"}]}`
	seededImagesReport     = `{"dryRun":true,"examined":0,"bytesReclaimed":0,"removed":[],"kept":[],"failed":[],"scope":"NODE","targetId":"t-1"}`
	seededVolumesReport    = `{"dryRun":true,"examined":0,"removedByReason":{},"keptByReason":{},"removed":[],"kept":[],"failed":[],"scope":"NODE","targetId":"t-1"}`
	seededBuildCacheReport = `{"dryRun":true,"host":{"reclaimedBytes":0,"detail":null,"error":null},"builders":[],"scope":"NODE","targetId":"t-1"}`
)

// seededWorkstationError is what the second target of usage.before failed with: a docker daemon's own words.
const seededWorkstationError = "answered 502: DOCKER_FAILED Error response from daemon: failed to retrieve container list: snapshotter.Usage failed for 844dc8ec96510915fd17c150be0cdef809c8215e6707893b8d390ba89f8ba87c: lstat /var/lib/containerd/io.containerd.snapshotter.v1.overlayfs/snapshots/210094/fs/tmp/qits-auto-baselines-2018372612/blob-10727: no such file or directory"

// seededUsageBefore is usage.before with a second target that failed; the step succeeds all the same.
var (
	seededUsageBefore = `{"targets":[{"id":"t-1","name":"localhost","hostCleanup":"NODE","status":"ANSWERED","httpStatus":200,"report":` + seededDiskUsageReport +
		`},{"id":"t-2","name":"workstation","hostCleanup":"OWN","status":"FAILED","httpStatus":502,"error":"` + seededWorkstationError + `"}]}`
	seededUsageBeforeSummary = "1 of 2 targets answered — localhost (NODE): images 2.1GB (1.4GB reclaimable), build cache 0B; workstation (OWN): failed — " + seededWorkstationError
)

// The stale branches a dry run would remove: more than the summary names, with names as long as real ones.
var seededRemovedBranches = []struct{ repository, branch, item string }{
	{"qits-ci", "ticket/qits-7", "qits-7"},
	{"qits-ci", "epic/qits-12", "qits-12"},
	{"qits-ci", "ticket/qits-3658-verify", "qits-3658"},
	{"qits-ci", "ticket/qits-241", "qits-241"},
	{"qits-ci", "ticket/qits-1086-retry", "qits-1086"},
	{"qits-ci", "ticket/qits-1532", "qits-1532"},
	{"qits-ci", "epic/qits-1900", "qits-1900"},
	{"qits-ci", "ticket/qits-2077", "qits-2077"},
	{"qits-projects-service", "ticket/qits-7", "qits-7"},
	{"qits-projects-service", "epic/qits-12", "qits-12"},
	{"qits-projects-service", "ticket/qits-418", "qits-418"},
	{"qits-projects-service", "ticket/qits-902-follow-up", "qits-902"},
	{"qits-projects-service", "ticket/qits-1311", "qits-1311"},
	{"qits-projects-service", "ticket/qits-2645", "qits-2645"},
	{"qits-projects-service", "epic/qits-2800", "qits-2800"},
	{"qits-projects-service", "ticket/qits-3014", "qits-3014"},
	{"archived_qits-ci-service", "ticket/qits-95", "qits-95"},
	{"archived_qits-ci-service", "ticket/qits-377", "qits-377"},
	{"archived_qits-ci-service", "epic/qits-640", "qits-640"},
	{"archived_qits-ci-service", "ticket/qits-1203", "qits-1203"},
	{"archived_qits-ci-service", "ticket/qits-1749-verify", "qits-1749"},
	{"archived_qits-ci-service", "ticket/qits-2231", "qits-2231"},
}

var seededStaleBranches, seededStaleBranchesSummary = seededStaleSweep()

// seededStaleSweep writes the sweep's answer and the step's summary of it from the same branches, the
// summary as gc's staleBranchesLine words it for a dry run.
func seededStaleSweep() (answer, summary string) {
	const kept = 8
	var removed, named []string
	for i, r := range seededRemovedBranches {
		commit := fmt.Sprintf("%x", sha1.Sum([]byte(r.repository+" "+r.branch)))
		removed = append(removed, fmt.Sprintf(`{"project":"qits","repository":%q,"branch":%q,"item":%q,"commit":%q,"lastCommitAt":"2026-01-01T00:00:00Z","keptRef":"refs/qits/given-up/%s/%s"}`,
			r.repository, r.branch, r.item, commit, r.branch, commit))
		if i < gc.NamedBranches {
			named = append(named, fmt.Sprintf("qits/%s %s (%s, commit %s)", r.repository, r.branch, r.item, commit))
		}
	}
	examined := len(removed) + kept
	answer = fmt.Sprintf(`{"dryRun":true,"repositoriesExamined":3,"branchesExamined":%d,"removed":[%s],"kept":[{"reason":"YOUNG","count":%d}],"errors":[],"more":false}`,
		examined, strings.Join(removed, ","), kept)
	summary = fmt.Sprintf("would remove %d of %d branches across 3 repositories; would remove: %s, and %d more in the answer; kept %d: %d with a commit of the last 14 days",
		len(removed), examined, strings.Join(named, ", "), len(removed)-len(named), kept, kept)
	return answer, summary
}

// seededHostAnswer is a host step's answer for the one seeded target, as gc.HostAnswer marshals it.
func seededHostAnswer(report string) string {
	return `{"targets":[{"id":"t-1","name":"localhost","hostCleanup":"NODE","status":"ANSWERED","httpStatus":200,"report":` + report + `}]}`
}

var (
	seededStart          = time.Date(2026, 10, 1, 3, 0, 0, 0, time.UTC)
	seededScanStart      = time.Date(2026, 10, 1, 0, 30, 0, 0, time.UTC)
	seededSbomCheckStart = time.Date(2026, 10, 1, 2, 15, 0, 0, time.UTC)
)

type seededStep struct {
	method   string
	path     string
	response string
	summary  string
}

var seededGcSteps = map[string]seededStep{
	gc.StepUsageBefore:          {"GET", "/system/api/targets/{id}/docker/disk-usage", seededUsageBefore, seededUsageBeforeSummary},
	gc.StepArtifactsUsageBefore: {"GET", "/artifacts/api/store/summary", `{"diskTotalBytes":10,"ociUnionBytes":8,"docsBytes":1,"sbomBytes":1}`, "store 10 B: oci 8 B, docs 1 B, sbom 1 B"},
	gc.StepPinsDeployments:      {"GET", "/deployments/api/pins", `{"pins":[{"applicationName":"qits-ci","shas":["abc"]}]}`, "1 deployment pin across 1 application"},
	gc.StepPinsDependencies:     {"GET", "/maintenance/api/pins", `{"repositories":[{"name":"qits-ci-service"}],"pins":[]}`, "0 manifest pins across 1 repository"},
	gc.StepPinsWorkspaces:       {"GET", "/workspaces/api/pins", `{"pins":[]}`, "0 workspace launch pins"},
	gc.StepPinsProjects:         {"GET", "/projects/api/pins", `{"pins":[]}`, "0 project launch pins"},
	gc.StepPinsRunnerImages:     {"GET", "/system/api/pins", `{"pins":[]}`, "0 runner images (0 targets)"},
	gc.StepPinsImagesInUse:      {"GET", "/system/api/pins/images-in-use", `{"pins":[],"targets":[]}`, "0 images in use on 0 targets"},
	gc.StepPinsAgentImages:      {"GET", "/nodes/api/pins/images", `{"pins":[]}`, "0 images of the agents of 0 nodes"},
	gc.StepPinsBaselines: {"POST", "/githost/api/gc/baseline-pins",
		`{"blobs":{"count":2,"digest":"sha256:4d5e6f"},"generatedAt":"2026-01-01T03:00:00Z","refs":7}`, "2 test baselines pinned by 7 refs (branches and kept tags)"},
	gc.StepPinsMirrorImages:     {"GET", "/maintenance/api/pins/images", `[{"name":"node","version":"24-alpine"}]`, "1 image pin — what qits-mirror keeps its mirrored tags by"},
	gc.StepArtifactsPlan:        {"POST", "/artifacts/api/gc/plan", `{"summary":{"executable":true}}`, "plan executable"},
	gc.StepArtifactsSweep:       {"", "", "", ""},
	gc.StepContainersImages:     {"POST", "/system/api/targets/{id}/docker/gc/images", seededHostAnswer(seededImagesReport), "1 of 1 target answered — localhost (NODE): 0 images removed, 0 B would be reclaimed (dry run), 0 kept"},
	gc.StepContainersVolumes:    {"POST", "/system/api/targets/{id}/docker/gc/volumes", seededHostAnswer(seededVolumesReport), "1 of 1 target answered — localhost (NODE): 0 volumes removed, 0 kept of 0 examined"},
	gc.StepContainersBuildCache: {"POST", "/system/api/targets/{id}/docker/gc/build-cache", seededHostAnswer(seededBuildCacheReport), "1 of 1 target answered — localhost (NODE): host 0 B reclaimed, 0 builders 0 B reclaimed"},
	gc.StepReposCatalogue:       {"GET", "/githost/api/repository-records", `{"repositories":[]}`, "0 repositories"},
	gc.StepBranchesSweep:        {"POST", "/workspaces/api/gc/branches", `{"dryRun":true,"removed":[],"errors":[]}`, "removed 0 of 0 branches"},
	gc.StepBranchesStale:        {"POST", gc.StaleBranchesPath, seededStaleBranches, seededStaleBranchesSummary},
	gc.StepTagsSweep:            {"POST", "/githost/api/gc/tags", `{"dryRun":true,"deleted":[],"errors":[]}`, "0 tags decommissioned"},
	gc.StepClaimsIdpClients:     {"GET", "/deployments/api/claims/idp-clients", `{"claims":[]}`, "0 service-client claims"},
	gc.StepIdpServiceClients:    {"POST", "/idp/api/gc/service-clients", `{"dryRun":true,"removed":[],"kept":[]}`, "removed 0 service clients"},
	gc.StepMirrorSweep:          {"POST", "/artifacts/api/mirror/gc/sweep", `{"dryRun":true,"pins":{"supplied":true,"images":1},"types":[],"blobs":{"reclaimable":0,"reclaimableBytes":0}}`, "would delete 0 cached entries"},
	gc.StepArtifactsUsageAfter:  {"GET", "/artifacts/api/store/summary", `{"diskTotalBytes":10,"ociUnionBytes":8,"docsBytes":1,"sbomBytes":1}`, "store 10 B: oci 8 B, docs 1 B, sbom 1 B"},
	gc.StepUsageAfter:           {"GET", "/system/api/targets/{id}/docker/disk-usage", seededHostAnswer(seededDiskUsageReport), "1 of 1 target answered — localhost (NODE): images 2.1GB (1.4GB reclaimable), build cache 0B"},
	gc.StepTogglesRetirement:    {"POST", "/toggles/api/retirement/runs?dryRun=true", `{"dryRun":true,"at":"2026-01-01T03:00:00Z","used":[],"filed":[{"slug":"toggles-smoke","ticket":null,"unusedSince":"2025-12-29T03:00:00Z"}],"kept":[],"dropped":[],"failed":[]}`, "would file 1 removal ticket (toggles-smoke); kept 0; would drop 0; 0 toggles used by a deployed pact; 0 failed"},
}

type providerStates struct {
	t   *testing.T
	env *testkit.Env

	mu            sync.Mutex
	seededRunning []string
}

func (s *providerStates) drain() {
	s.mu.Lock()
	ids := append([]string(nil), s.seededRunning...)
	s.seededRunning = nil
	s.mu.Unlock()
	for _, id := range ids {
		if err := s.env.Store.Close(context.Background(), id, process.StatusFailed, "closed by the provider state that seeded it", time.Now().UTC()); err != nil {
			s.t.Fatalf("close seeded running run %s: %v", id, err)
		}
	}
	s.env.AwaitNoActiveRun(s.t)
}

func (s *providerStates) handlers() map[string]func() map[string]any {
	return map[string]func() map[string]any{
		stateTheGcProcess:                func() map[string]any { return s.theProcess(gc.Kind) },
		stateTheGcProcessBeforeFirstRun:  s.theGcProcessBeforeFirstRun,
		stateAFinishedGcDryRun:           s.aFinishedGcDryRun,
		stateARunningGcRun:               s.aRunningGcRun,
		stateNoActiveGcRun:               s.noActiveGcRun,
		stateARepositoryTheCleanupCanPln: s.aRepositoryTheCleanupCanPlan,
		stateTheScanProcess:              func() map[string]any { return s.theProcess(scan.Kind) },
		stateAFinishedScanRun:            s.aFinishedScanRun,
		stateOneStepOfAFinishedScanRun:   s.aFinishedScanRun,
		stateNoActiveScanRun:             s.noActiveScanRun,
		stateTheSbomCheckProcess:         func() map[string]any { return s.theProcess(sbomcheck.Kind) },
		stateAFinishedSbomCheckRun:       s.aFinishedSbomCheckRun,
		stateNoActiveSbomCheckRun:        s.noActiveSbomCheckRun,
	}
}

func (s *providerStates) theProcess(kind string) map[string]any {
	s.drain()
	return map[string]any{"kind": kind}
}

func (s *providerStates) theGcProcessBeforeFirstRun() map[string]any {
	s.drain()
	if err := s.env.Store.ForgetRuns(context.Background(), gc.Kind); err != nil {
		s.t.Fatalf("forget gc runs: %v", err)
	}
	return map[string]any{"kind": gc.Kind}
}

func (s *providerStates) aFinishedGcDryRun() map[string]any {
	s.drain()
	ctx := context.Background()
	if err := s.env.Store.ForgetRuns(ctx, gc.Kind); err != nil {
		s.t.Fatalf("forget gc runs: %v", err)
	}
	steps := s.env.Gc.Steps()
	runID, err := s.env.Store.Open(ctx, gc.Kind, process.TriggerManual, true, steps, seededStart)
	if err != nil {
		s.t.Fatalf("open seeded gc run: %v", err)
	}
	var lines []string
	at := seededStart
	for _, step := range steps {
		seeded, ok := seededGcSteps[step.ID]
		if !ok {
			s.t.Fatalf("missing seeded step for %s", step.ID)
		}
		if err := s.env.Store.StepRunning(ctx, runID, step.ID, at); err != nil {
			s.t.Fatalf("step running %s: %v", step.ID, err)
		}
		at = at.Add(time.Second)
		var res process.StepResult
		if seeded.method == "" {
			res = process.Skipped("dry run")
			lines = append(lines, step.ID+" "+string(res.Status)+" ("+*res.Error+")")
		} else {
			var body *string
			if seeded.method == "POST" && step.ID != gc.StepTogglesRetirement {
				b := `{"dryRun":true}`
				body = &b
			}
			call := peer.Call{Method: seeded.method, URL: s.env.Peers.URL(step.Target, seeded.path), Body: body}
			status := 200
			resp := seeded.response
			sum := seeded.summary
			res = process.StepResult{
				Status:  process.StatusSucceeded,
				Call:    &call,
				Answer:  &peer.Answer{HTTPStatus: &status, Body: &resp},
				Summary: &sum,
			}
			lines = append(lines, step.ID+" "+string(res.Status)+" ("+*res.Summary+")")
		}
		if err := s.env.Store.StepFinished(ctx, runID, step.ID, res, at); err != nil {
			s.t.Fatalf("step finished %s: %v", step.ID, err)
		}
	}
	if err := s.env.Store.Close(ctx, runID, process.StatusSucceeded, strings.Join(lines, "; "), at.Add(time.Second)); err != nil {
		s.t.Fatalf("close seeded gc run: %v", err)
	}
	return map[string]any{
		"kind":   gc.Kind,
		"runId":  runID,
		"stepId": gc.StepArtifactsPlan,
	}
}

func (s *providerStates) aRunningGcRun() map[string]any {
	s.drain()
	ctx := context.Background()
	steps := s.env.Gc.Steps()
	at := time.Now().UTC().Add(-60 * time.Second)
	runID, err := s.env.Store.Open(ctx, gc.Kind, process.TriggerManual, false, steps, at)
	if err != nil {
		s.t.Fatalf("open running gc run: %v", err)
	}
	s.mu.Lock()
	s.seededRunning = append(s.seededRunning, runID)
	s.mu.Unlock()

	for i := 0; i <= runningRunFinishedSteps; i++ {
		step := steps[i]
		if err := s.env.Store.StepRunning(ctx, runID, step.ID, at); err != nil {
			s.t.Fatalf("step running %s: %v", step.ID, err)
		}
		at = at.Add(time.Second)
		if i == runningRunFinishedSteps {
			break
		}
		seeded := seededGcSteps[step.ID]
		call := peer.Call{Method: seeded.method, URL: s.env.Peers.URL(step.Target, seeded.path)}
		status := 200
		resp := seeded.response
		sum := seeded.summary
		res := process.StepResult{
			Status:  process.StatusSucceeded,
			Call:    &call,
			Answer:  &peer.Answer{HTTPStatus: &status, Body: &resp},
			Summary: &sum,
		}
		if err := s.env.Store.StepFinished(ctx, runID, step.ID, res, at); err != nil {
			s.t.Fatalf("step finished %s: %v", step.ID, err)
		}
	}
	return map[string]any{
		"kind":  gc.Kind,
		"runId": runID,
	}
}

func (s *providerStates) noActiveGcRun() map[string]any {
	s.drain()
	p := s.env.Peers
	p.Reset()
	p.Answer(gc.TargetsPath, testkit.OkAnswer(seededTargets))
	p.Answer(gc.TargetDoorPath("t-1", gc.DoorDiskUsage), testkit.OkAnswer(seededDiskUsageReport))
	p.Answer("/artifacts/api/store/summary", testkit.OkAnswer(`{"diskTotalBytes":10,"ociUnionBytes":8,"docsBytes":1,"sbomBytes":1}`))
	p.Answer("/deployments/api/pins", testkit.OkAnswer(`{"pins":[{"applicationName":"qits-ci","shas":["abc"]}]}`))
	p.Answer("/maintenance/api/pins", testkit.OkAnswer(`{"repositories":[{"name":"qits-ci-service"}],"pins":[{"ecosystem":"maven","name":"eu.wohlben.qits:qits-blobstore","version":"1","repository":"qits-ci-service"}]}`))
	p.Answer("/workspaces/api/pins", testkit.OkAnswer(`{"pins":[{"image":"qits/workspace","version":"0","launches":"workspace"}]}`))
	p.Answer("/projects/api/pins", testkit.OkAnswer(`{"pins":[{"image":"qits/project-agent","version":"0","launches":"agent"}]}`))
	p.Answer("/system/api/pins", testkit.OkAnswer(`{"pins":[{"image":"qits/qits-system-runner-go","version":"0","targets":[{"name":"localhost","reason":"PINNED"}]}]}`))
	p.Answer("/system/api/pins/images-in-use", testkit.OkAnswer(`{"pins":[],"targets":[]}`))
	p.Answer("/nodes/api/pins/images", testkit.OkAnswer(`{"pins":[]}`))
	p.Answer("/artifacts/api/gc/plan", testkit.OkAnswer(`{"summary":{"executable":true}}`))
	p.Answer("/artifacts/api/gc/sweep", testkit.OkAnswer(`{"sweep":{"blobsUnlinked":0}}`))
	p.Answer(gc.TargetDoorPath("t-1", gc.DoorGcImages), testkit.OkAnswer(seededImagesReport))
	p.Answer(gc.TargetDoorPath("t-1", gc.DoorGcVolumes), testkit.OkAnswer(seededVolumesReport))
	p.Answer(gc.TargetDoorPath("t-1", gc.DoorGcBuildCache), testkit.OkAnswer(seededBuildCacheReport))
	p.Answer("/githost/api/repository-records", testkit.OkAnswer(`{"repositories":[{"id":"r-1","projectSlug":"qits","name":"qits-ci","mainBranch":"main"}]}`))
	p.Answer("/workspaces/api/gc/branches", testkit.OkAnswer(`{"dryRun":false,"repositoriesExamined":1,"branchesExamined":4,"removed":[{"repositoryId":"r-1","repositoryName":"qits-ci","branch":"old-work"}],"errors":[]}`))
	p.Answer(gc.StaleBranchesPath, testkit.OkAnswer(seededStaleBranches))
	p.Answer("/githost/api/gc/tags", testkit.OkAnswer(`{"dryRun":false,"repositories":1,"examined":1,"deleted":[{"repository":"qits-ci","tag":"old","host":true,"twin":true}],"kept":{"newest":0,"pinnedVersion":1,"gitlink":0,"inFlight":0,"young":0},"errors":[]}`))
	p.Answer("/deployments/api/claims/idp-clients", testkit.OkAnswer(`{"claims":[{"clientId":"dev-qits-ci","applicationName":"qits-ci","environmentName":"dev","createdAt":"2026-09-01T10:00:00Z"}]}`))
	p.Answer("/idp/api/gc/service-clients", testkit.OkAnswer(`{"dryRun":false,"removed":[],"kept":[{"clientId":"dev-qits-ci","reason":"claimed"}],"keptCounts":{"claimed":1,"grace":0,"caller":0}}`))
	p.Answer("/maintenance/api/pins/images", testkit.OkAnswer(`[{"name":"node","version":"24-alpine"}]`))
	p.Answer("/artifacts/api/mirror/gc/sweep", testkit.OkAnswer(`{"dryRun":false,"pins":{"supplied":true,"images":1},"types":[],"blobs":{"unlinked":0,"reclaimedBytes":0}}`))
	p.Answer("/toggles/api/retirement/runs?dryRun=true", testkit.OkAnswer(`{"dryRun":true,"used":[],"filed":[],"kept":[],"dropped":[],"failed":[]}`))
	p.Answer("/toggles/api/retirement/runs", testkit.OkAnswer(`{"dryRun":false,"used":[],"filed":[],"kept":[],"dropped":[],"failed":[]}`))
	return map[string]any{"kind": gc.Kind}
}

func (s *providerStates) aRepositoryTheCleanupCanPlan() map[string]any {
	s.drain()
	p := s.env.Peers
	p.Reset()
	p.Answer("/deployments/api/pins", testkit.OkAnswer(`{"pins":[{"applicationName":"qits-ci","shas":["abc"]}]}`))
	p.Answer("/maintenance/api/pins", testkit.OkAnswer(`{"repositories":[{"name":"qits-ci-service"}],"pins":[]}`))
	p.Answer("/workspaces/api/pins", testkit.OkAnswer(`{"pins":[]}`))
	p.Answer("/projects/api/pins", testkit.OkAnswer(`{"pins":[]}`))
	p.Answer("/system/api/pins", testkit.OkAnswer(`{"pins":[]}`))
	p.Answer("/system/api/pins/images-in-use", testkit.OkAnswer(`{"pins":[],"targets":[]}`))
	p.Answer("/nodes/api/pins/images", testkit.OkAnswer(`{"pins":[]}`))
	p.Answer("/artifacts/api/gc/repositories", testkit.OkAnswer(artifactsCleanupPlanJSON))
	return map[string]any{"repository": "daemons"}
}

func (s *providerStates) aFinishedScanRun() map[string]any {
	s.drain()
	ctx := context.Background()
	if err := s.env.Store.ForgetRuns(ctx, scan.Kind); err != nil {
		s.t.Fatalf("forget scan runs: %v", err)
	}
	seeded := map[string]seededStep{
		scan.InternalRequest: {"POST", scan.ScansPath, `{"id":"` + seededInternalScan + `"}`, "queued scan " + seededInternalScan},
		scan.InternalFollow:  {"GET", scan.ScansPath + "/" + seededInternalScan, scanAnswer(seededInternalScan, "INTERNAL"), "INTERNAL scan SUCCEEDED"},
		scan.ExternalRequest: {"POST", scan.ScansPath, `{"id":"` + seededExternalScan + `"}`, "queued scan " + seededExternalScan},
		scan.ExternalFollow:  {"GET", scan.ScansPath + "/" + seededExternalScan, scanAnswer(seededExternalScan, "EXTERNAL"), "EXTERNAL scan SUCCEEDED"},
	}
	bodies := map[string]string{
		scan.InternalRequest: `{"scope":"INTERNAL"}`,
		scan.ExternalRequest: `{"scope":"EXTERNAL"}`,
	}
	runID := s.seedFinishedRun(s.env.Scan, seeded, bodies, seededScanStart)
	return map[string]any{
		"kind":   scan.Kind,
		"runId":  runID,
		"stepId": scan.InternalFollow,
	}
}

func (s *providerStates) aFinishedSbomCheckRun() map[string]any {
	s.drain()
	ctx := context.Background()
	if err := s.env.Store.ForgetRuns(ctx, sbomcheck.Kind); err != nil {
		s.t.Fatalf("forget sbom-check runs: %v", err)
	}
	seeded := map[string]seededStep{
		sbomcheck.Check: {"POST", sbomcheck.RunsPath, seededSbomReport, "1 version without a usable SBOM, 1 ticket open, 0 warnings"},
	}
	runID := s.seedFinishedRun(s.env.SbomCheck, seeded, map[string]string{}, seededSbomCheckStart)
	return map[string]any{
		"kind":   sbomcheck.Kind,
		"runId":  runID,
		"stepId": sbomcheck.Check,
	}
}

func (s *providerStates) noActiveScanRun() map[string]any {
	s.drain()
	p := s.env.Peers
	p.Reset()
	p.Answer(scan.ScansPath, testkit.StatusAnswer(202, `{"id":"`+seededInternalScan+`"}`))
	p.Answer(scan.ScansPath+"/"+seededInternalScan, testkit.OkAnswer(scanAnswer(seededInternalScan, "INTERNAL")))
	return map[string]any{"kind": scan.Kind}
}

func (s *providerStates) noActiveSbomCheckRun() map[string]any {
	s.drain()
	p := s.env.Peers
	p.Reset()
	p.Answer(sbomcheck.RunsPath, testkit.StatusAnswer(202, seededSbomReport))
	return map[string]any{"kind": sbomcheck.Kind}
}

func (s *providerStates) seedFinishedRun(
	proc process.TechnicalProcess,
	seeded map[string]seededStep,
	bodies map[string]string,
	start time.Time,
) string {
	ctx := context.Background()
	steps := proc.Steps()
	runID, err := s.env.Store.Open(ctx, proc.Kind(), process.TriggerScheduled, false, steps, start)
	if err != nil {
		s.t.Fatalf("open seeded %s run: %v", proc.Kind(), err)
	}
	var lines []string
	at := start
	for _, step := range steps {
		one := seeded[step.ID]
		if err := s.env.Store.StepRunning(ctx, runID, step.ID, at); err != nil {
			s.t.Fatalf("step running %s: %v", step.ID, err)
		}
		at = at.Add(time.Second)
		var body *string
		if b, ok := bodies[step.ID]; ok {
			bc := b
			body = &bc
		}
		call := peer.Call{Method: one.method, URL: s.env.Peers.URL(step.Target, one.path), Body: body}
		status := 200
		if one.method == "POST" {
			status = 202
		}
		resp := one.response
		sum := one.summary
		res := process.StepResult{
			Status:  process.StatusSucceeded,
			Call:    &call,
			Answer:  &peer.Answer{HTTPStatus: &status, Body: &resp},
			Summary: &sum,
		}
		lines = append(lines, step.ID+" "+string(res.Status)+" ("+*res.Summary+")")
		if err := s.env.Store.StepFinished(ctx, runID, step.ID, res, at); err != nil {
			s.t.Fatalf("step finished %s: %v", step.ID, err)
		}
	}
	if err := s.env.Store.Close(ctx, runID, process.StatusSucceeded, strings.Join(lines, "; "), at.Add(time.Second)); err != nil {
		s.t.Fatalf("close seeded %s run: %v", proc.Kind(), err)
	}
	return runID
}

func scanAnswer(id, scope string) string {
	return `{"id":"` + id + `","scope":"` + scope + `","repository":null,"trigger":"MANUAL","status":"SUCCEEDED","startedAt":"2026-10-01T00:30:01Z","finishedAt":"2026-10-01T00:31:00Z","message":null}`
}
