package gc_test

import (
	"context"
	"encoding/json"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/peer"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/gc"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/testkit"
)

// Ported from GcProcessTest: the gc process against faked peers — the twenty-six steps, the bodies
// they send, the summaries they read back, and what a broken pin read does. The Java class drove a
// whole run through RunExecutor and a database; here runGc walks the steps with the executor's own
// rules (a failure cascades through DependsOn and names its origin; a policy skip does not), so the
// assertions are about gc's steps and nothing else.

const (
	pDeploymentPins = "/deployments/api/pins"
	pDependencyPins = "/maintenance/api/pins"
	pWorkspacePins  = "/workspaces/api/pins"
	pProjectPins    = "/projects/api/pins"
	pRunnerPins     = "/system/api/pins"
	pImagesInUse    = "/system/api/pins/images-in-use"
	pAgentImages    = "/nodes/api/pins/images"
	pPlan           = "/artifacts/api/gc/plan"
	pSweep          = "/artifacts/api/gc/sweep"
	pBuildCache     = "/system/api/targets/t-1/docker/gc/build-cache"
	pDiskUsage      = "/system/api/targets/t-1/docker/disk-usage"
	pBranches       = "/workspaces/api/gc/branches"
	pClaims         = "/deployments/api/claims/idp-clients"
	pServiceClients = "/idp/api/gc/service-clients"
	pDryRetirement  = gc.TogglesRetirementPath + "?dryRun=true"

	imagePins    = `[{"name":"hub/library/postgres","version":"18.4"},{"name":"node","version":"24-alpine"}]`
	notComplete  = `{"message":"the pin set is not complete yet; the next read answers once it is"}`
	retirementOK = `{"dryRun":false,"at":"2026-11-26T03:00:00Z","used":["new-release-page"],
	  "filed":[{"slug":"toggles-smoke","ticket":"qits-2799","unusedSince":"2026-11-26T15:06:51Z"}],
	  "kept":[{"slug":"new-release-page","reason":"USED","ticket":null}],"dropped":[],"failed":[]}`
	claimsDoc = `[{"clientId":"dev-qits-ci","applicationName":"qits-ci","environmentName":"dev","createdAt":"2026-09-01T10:00:00Z"},
	  {"clientId":"dev-qits-orchestrator","applicationName":"qits-orchestrator","environmentName":"dev","createdAt":"2026-09-02T10:00:00Z"}]`
)

// deleters is every path a deleting step calls. A run with an unread pin source calls none of them —
// except the mirror sweep, whose fail-safe is the mirror's own.
var deleters = []string{pPlan, pSweep, pBuildCache, pBranches, gc.StaleBranchesPath, gc.TagsSweepPath, pServiceClients}

// registrySteps are the steps the images in use (qits-5448) and those of the agents (qits-5791) guard besides.
var registrySteps = []string{gc.StepArtifactsPlan, gc.StepArtifactsSweep}

// deleterSteps are the steps every other pin source guards.
var deleterSteps = []string{
	gc.StepArtifactsPlan, gc.StepArtifactsSweep,
	gc.StepContainersBuildCache, gc.StepBranchesSweep, gc.StepBranchesStale, gc.StepTagsSweep, gc.StepIdpServiceClients,
}

// healthyPeers scripts every peer of a gc run as healthy, with one connected qits-system target.
func healthyPeers() *testkit.FakePeers {
	p := testkit.NewFakePeers()
	ok := func(path, body string) { p.Answer(path, testkit.OkAnswer(body)) }
	ok(gc.TargetsPath, `[{"id":"t-1","name":"localhost","connected":true,"hostCleanup":"NODE"}]`)
	ok(pDiskUsage, `{"types":[{"Type":"Images","Size":"43.5GB","Reclaimable":"19.3GB (44%)"},{"Type":"Build Cache","Size":"35.1GB","Reclaimable":"35.1GB"}]}`)
	ok(gc.StorePath, `{"diskTotalBytes":51200000000,"ociUnionBytes":50700000000,"docsBytes":164200000,"sbomBytes":112600000}`)
	ok(pDependencyPins, `{"generatedAt":"2026-09-04T20:00:00Z",
	  "repositories":[{"name":"qits-githost-service","status":"OK"},{"name":"qits-workspace-daemon","status":"OK"}],
	  "pins":[{"ecosystem":"maven","name":"eu.wohlben.qits:qits-blobstore","version":"2026.903.85122"},
	          {"ecosystem":"npm","name":"@qits/ui-components","version":"2026.902.204627"},
	          {"ecosystem":"docker","name":"qits/workspace-base","version":"2026.902.143920"}]}`)
	ok(pImagesInUse, `{"generatedAt":"2026-12-27T00:31:39Z",
	  "pins":[{"image":"qits/workspace","version":"2026.1226.181428","targets":["localhost","laptop"]},
	          {"image":"qits/qits-network-access-goservice","version":"2026.1222.185546","targets":["localhost"]}],
	  "digests":[{"image":"qits/build-images/release-tools","digest":"sha256:c72a09fad6e69c2220e61bb2c087722adfc090110961c6a47712221aaf702cce","targets":["localhost"]}],
	  "targets":[{"name":"laptop","reading":"LAST_KNOWN","readAt":"2026-12-26T21:00:00Z","unnamed":0},
	             {"name":"localhost","reading":"NOW","readAt":"2026-12-27T00:31:39Z","unnamed":2},
	             {"name":"old-box","reading":"NEVER","unnamed":0}]}`)
	p.AnswerNodes(testkit.ANode("localhost",
		testkit.NodeImage("registry.qits.example.org/qits/workspace", "2026.1226.181428", nodeDigest("1")),
		testkit.NodeImage("registry.qits.example.org/qits/qits-network-access-goservice", "2026.1222.185546", nodeDigest("2")),
		testkit.NodeImage("registry.qits.example.org/qits/build-images/release-tools", "", "sha256:c72a09fad6e69c2220e61bb2c087722adfc090110961c6a47712221aaf702cce")),
		testkit.ANode("laptop", testkit.NodeImage("registry.qits.example.org/qits/qits-system-runner-go", "2026.1222.203357", nodeDigest("3"))))
	ok(pAgentImages, `{"generatedAt":"2026-12-28T21:58:30Z","pins":[
	  {"image":"busybox","version":"1.37","targets":[{"name":"laptop","reason":"PINNED"}]},
	  {"image":"qits/qits-mirror-node-go","version":"2026.1228.125425","targets":[{"name":"laptop","reason":"PINNED"},{"name":"laptop","reason":"RUNNING"}]},
	  {"image":"qits/tool","version":"sha256:0fad6e69c2220e61bb2c087722adfc090110961c6a47712221aaf702ccec72a0","targets":[{"name":"ws-proof","reason":"RUNNING"}]}]}`)
	ok(pWorkspacePins, `{"generatedAt":"2026-09-05T06:00:00Z",
	  "pins":[{"image":"qits/workspace","version":"2026.903.120000","launches":"workspace"},
	          {"image":"qits/workspace-editor","version":"2026.904.100239","launches":"editor"}]}`)
	ok(pProjectPins, `{"generatedAt":"2026-09-05T06:00:00Z",
	  "pins":[{"image":"qits/project-agent","version":"2026.903.090000","launches":"agent"},
	          {"image":"qits/workspace","version":"2026.903.120000","launches":"refinement"}]}`)
	ok(pRunnerPins, `{"generatedAt":"2026-12-22T22:00:00Z","pins":[
	  {"image":"qits/qits-system-runner-go","version":"2026.1222.203357","targets":[{"name":"qits-laptop","reason":"PINNED"}]},
	  {"image":"qits/qits-system-runner","version":"2026.1222.221317","targets":[],"service":true}]}`)
	ok(pDeploymentPins, `{"pins":[{"applicationName":"qits-ci","shas":["aaa111","bbb222"]},{"applicationName":"qits-gateway","shas":["ccc333"]}]}`)
	ok(pPlan, `{"summary":{"executable":true,"identitiesCondemned":128,"blobsSweepable":91,"reclaimableBytes":19300000000,"reclaimable":"19.3 GB","types":[]},"executable":true,
	  "types":[{"type":"oci-images","error":null,"dead":[],"kept":[{"repository":"qits","identity":"qits-system-runner:2026.1222.221317","rule":"newest of its image"}]},{"type":"ci-baselines","deadCount":51,"keptCount":2}]}`)
	ok(gc.BaselinePinsPath, baselineAnswer)
	ok(pSweep, `{"dryRun":false,"aborted":null,"sweep":{"blobsUnlinked":91,"bytesReclaimed":17800000000,"withheldByGraceWindow":4},
	  "types":[{"type":"ci-baselines","deletedCount":40,"keptCount":2,"withheldCount":3,"remainingCount":8}]}`)
	ok(pBuildCache, `{"dryRun":false,"host":{"reclaimedBytes":12600000000},"builders":[{"container":"buildx_buildkit_x0","reclaimedBytes":3100000000}]}`)
	ok(gc.RepositoryRecordsPath, `{"repositories":[{"id":"r-1","projectSlug":"qits","name":"qits-ci","mainBranch":"main","declared":true},
	  {"id":"r-2","projectSlug":"qits","name":"qits-docs","mainBranch":"main","declared":true}]}`)
	ok(pBranches, `{"dryRun":false,"repositoriesExamined":2,"branchesExamined":9,"removed":[{"repositoryId":"r-1","branch":"old-work"}],"errors":[]}`)
	ok(gc.StaleBranchesPath, staleReport(7, 7, 9, `{"reason":"ITEM_OPEN","count":8}`, "", false))
	ok(gc.TagsSweepPath, `{"dryRun":false,"repositories":2,"examined":31,
	  "deleted":[{"repository":"qits-ci","tag":"2026.814.090000","host":true,"twin":true}],
	  "kept":{"newest":2,"pinnedVersion":2,"gitlink":1,"inFlight":0,"young":3},"errors":[]}`)
	ok(pClaims, `{"claims":`+claimsDoc+`}`)
	ok(pServiceClients, `{"dryRun":false,"removed":[{"clientId":"dev-qits-retired","reason":"unclaimed"}],
	  "kept":[{"clientId":"dev-qits-ci","reason":"claimed"},{"clientId":"dev-qits-orchestrator","reason":"caller"}],
	  "keptCounts":{"claimed":1,"grace":0,"caller":1}}`)
	ok(gc.MirrorImagePinsPath, imagePins)
	ok(gc.TogglesRetirementPath, retirementOK)
	ok(pDryRetirement, strings.Replace(retirementOK, `"dryRun":false`, `"dryRun":true`, 1))
	ok(gc.MirrorSweepPath, `{"dryRun":false,"pins":{"supplied":true,"images":2},
	  "types":[{"type":"npm-proxy","condemned":3,"deleted":3,"kept":40,"pinned":0,"errors":[],"failure":null},
	           {"type":"oci-mirror","condemned":2,"deleted":2,"kept":5,"pinned":4,"errors":[],"failure":null}],
	  "blobs":{"reclaimable":7,"reclaimableBytes":2400000000,"unlinked":7,"reclaimedBytes":2400000000}}`)
	return p
}

// truncating answers one path as a peer whose answer outgrew the parse limit.
type truncating struct {
	*testkit.FakePeers
	path string
}

func (t truncating) Get(ctx context.Context, target, path string) peer.Exchange {
	ex := t.FakePeers.Get(ctx, target, path)
	if path == t.path {
		ex.Answer.Truncated = true
		ex.Answer.RawJSON = nil
	}
	return ex
}

type gcRun struct {
	order   []string
	steps   map[string]process.StepResult
	failed  bool
	waits   []time.Duration
	process *gc.Process
}

func (r gcRun) step(t *testing.T, id string) process.StepResult {
	t.Helper()
	res, ok := r.steps[id]
	if !ok {
		t.Fatalf("no step %q in the run", id)
	}
	return res
}

func (r gcRun) status(id string) process.RunStatus { return r.steps[id].Status }

// runGc runs every gc step in declaration order with internal/run.Executor's rules and the shipped
// configuration, with no wait between 503 retries (as the Java suite's config did).
func runGc(t *testing.T, peers peer.Client, dryRun bool) gcRun {
	t.Helper()
	return runGcWith(t, bothLists(), peers, dryRun)
}

func runGcWith(t *testing.T, cfg config.GcConfig, peers peer.Client, dryRun bool) gcRun {
	t.Helper()
	cfg.PinsRetryDelay = 0
	proc := gc.New(cfg)
	proc.StaleBranchesOnlyReport = false // the step's own tests have both
	run := gcRun{steps: map[string]process.StepResult{}, process: proc}
	proc.Sleeper = func(_ context.Context, d time.Duration) error {
		run.waits = append(run.waits, d)
		return nil
	}
	rc := process.NewRunContext("run-1", dryRun, peers)
	origin := map[string]string{}
	for _, step := range proc.Steps() {
		blocker := ""
		for _, dep := range step.DependsOn {
			if o, ok := origin[dep]; ok {
				blocker = o
				break
			}
		}
		var res process.StepResult
		if blocker != "" {
			res = process.SkippedByFailure(blocker)
		} else {
			res = step.Body(context.Background(), rc)
		}
		if res.Status == process.StatusFailed {
			run.failed = true
			origin[step.ID] = step.ID
			rc.RecordFailure(step.ID, res.Error)
		} else if res.Skip == process.SkipFailure {
			origin[step.ID] = blocker
		}
		if res.Answer != nil {
			rc.Record(step.ID, res.Answer.RawJSON, res.Answer.Body)
		}
		run.order = append(run.order, step.ID)
		run.steps[step.ID] = res
	}
	return run
}

func str(s *string) string {
	if s == nil {
		return "<nil>"
	}
	return *s
}

func sentBody(t *testing.T, peers *testkit.FakePeers, path string) map[string]json.RawMessage {
	t.Helper()
	call, ok := peers.LastCall(path)
	if !ok || call.Body == nil {
		t.Fatalf("%s was not called with a body", path)
	}
	var doc map[string]json.RawMessage
	if err := json.Unmarshal([]byte(*call.Body), &doc); err != nil {
		t.Fatalf("%s body is not a JSON object: %v: %s", path, err, *call.Body)
	}
	return doc
}

func jsonEqual(t *testing.T, got []byte, want string) {
	t.Helper()
	var g, w any
	if err := json.Unmarshal(got, &g); err != nil {
		t.Fatalf("got is not JSON: %s", got)
	}
	if err := json.Unmarshal([]byte(want), &w); err != nil {
		t.Fatalf("want is not JSON: %s", want)
	}
	if !reflect.DeepEqual(g, w) {
		t.Errorf("JSON differs\n got  %s\n want %s", got, want)
	}
}

func assertNoDeleterWasCalled(t *testing.T, peers *testkit.FakePeers) {
	t.Helper()
	for _, path := range deleters {
		if n := peers.CallsTo(path); n != 0 {
			t.Errorf("%s was called %d times with a pin source unread", path, n)
		}
	}
}

func assertEveryDeleterRanOnce(t *testing.T, peers *testkit.FakePeers) {
	t.Helper()
	for _, path := range deleters {
		want := 1
		if path == pPlan {
			want = 2 // pins.comparison plans too
		}
		if n := peers.CallsTo(path); n != want {
			t.Errorf("%s was called %d times, want %d", path, n, want)
		}
	}
}

// assertEveryOtherStepSucceeded checks every step outside except succeeded.
func assertEveryOtherStepSucceeded(t *testing.T, run gcRun, except ...string) {
	t.Helper()
	for _, id := range run.order {
		if slices.Contains(except, id) {
			continue
		}
		if run.status(id) != process.StatusSucceeded {
			t.Errorf("%s = %s (%s), want SUCCEEDED", id, run.status(id), str(run.steps[id].Error))
		}
	}
}

func host(summary string) string { return "1 of 1 target answered — localhost (NODE): " + summary }

func TestJavaGcHealthyPlatformRunsEveryStepAndSummarisesEach(t *testing.T) {
	peers := healthyPeers()
	run := runGc(t, peers, false)

	if run.failed {
		t.Fatal("a healthy platform's run failed")
	}
	wantOrder := []string{
		"usage.before", "artifacts.usage.before", "pins.deployments", "pins.dependencies", "pins.workspaces",
		"pins.projects", "pins.runner-images", "pins.images-in-use", "pins.agent-images", "pins.node-images", "pins.comparison", "pins.baselines", "pins.mirror-images", "artifacts.plan", "artifacts.sweep",
		"containers.build-cache", "repos.catalogue", "branches.sweep", "branches.stale", "tags.sweep",
		"claims.idp-clients", "idp.service-clients", "mirror.sweep", "artifacts.usage.after", "usage.after",
		"toggles.retirement",
	}
	if !slices.Equal(run.order, wantOrder) {
		t.Fatalf("steps = %v", run.order)
	}
	assertEveryOtherStepSucceeded(t, run)

	// The summaries are readings of the answer, never a second computation of it.
	store := "store 51.2 GB (oci 50.7 GB, docs 164.2 MB, sboms 112.6 MB)"
	wantSummary := map[string]string{
		"usage.before":           host("images 43.5GB (19.3GB reclaimable), build cache 35.1GB (35.1GB reclaimable)"),
		"usage.after":            host("images 43.5GB (19.3GB reclaimable), build cache 35.1GB (35.1GB reclaimable)"),
		"artifacts.usage.before": store,
		"artifacts.usage.after":  store,
		"pins.deployments":       "2 applications pinned",
		"pins.dependencies":      "3 manifest pins across 2 repositories",
		"pins.workspaces":        "2 launch images — what a workspace/editor start would pull today",
		"pins.projects":          "2 launch images — what an agent/refinement start would pull today",
		"pins.runner-images":     "2 runner images (1 target)",
		"pins.images-in-use": "2 images in use on 3 targets, 1 by digest; laptop is not connected: its list of 2026-12-26T21:00:00Z;" +
			" old-box never gave a list; 2 more without a tag or a digest on their target",
		"pins.agent-images": "2 images of the agents of 2 nodes, 1 by digest; not of this registry: busybox",
		"pins.node-images":  "5 images by tag and 5 by digest on 2 nodes",
		"pins.comparison": "4 images in both lists, 1 only of qits-system, 6 only of the nodes; only qits-system: qits/qits-system-runner:2026.1222.221317" +
			" — kept all the same: newest of its image; targets that are no node: old-box",
		"artifacts.plan":         "128 identities, 19.3 GB reclaimable, executable=true; test baselines: 51 dead, 2 kept",
		"pins.baselines":         "2 test baselines pinned by 7 refs (branches and kept tags)",
		"artifacts.sweep":        "91 blobs unlinked, 17.8 GB reclaimed; test baselines: 40 deleted, 2 kept, 3 dead but too young, 8 left for the next run",
		"containers.build-cache": host("host 12.6 GB reclaimed, 1 builder 3.1 GB reclaimed"),
		"repos.catalogue":        "2 repositories in the catalogue",
		"branches.sweep":         "removed 1 of 9 branches across 2 repositories",
		"branches.stale":         "removed 1 of 9 branches across 31 repositories; removed: " + named(7) + "; kept 8: 8 of an unfinished item",
		"tags.sweep":             "1 tags decommissioned across 2 repositories (1 host, 1 twin); kept: newest 2, pinnedVersion 2, gitlink 1, inFlight 0, young 3; 0 errors",
		"claims.idp-clients":     "2 service-client claims across 2 applications",
		"idp.service-clients":    "removed 1 service client (dev-qits-retired); kept 2 (claimed 1, grace 0, caller 1)",
		"pins.mirror-images":     "2 image pins — what qits-mirror keeps its mirrored tags by",
		"mirror.sweep":           "deleted 5 cached entries, kept 45 (4 pinned) across 2 cache types; 7 blobs unlinked, 2.4 GB reclaimed; tags judged by 2 image pins; 0 errors",
		"toggles.retirement":     "filed 1 removal ticket (toggles-smoke qits-2799); kept 1; dropped 0; 1 toggle used by a deployed pact; 0 failed",
	}
	for id, want := range wantSummary {
		if got := str(run.step(t, id).Summary); got != want {
			t.Errorf("%s summary\n got  %q\n want %q", id, got, want)
		}
	}

	// Every call addressed at its own shipped target — one FakePeers serves all of them, so only the
	// url says which service was actually asked.
	wantCall := map[string]string{
		"pins.deployments":       "GET http://dev-qits-deployments:8080/deployments/api/pins",
		"pins.dependencies":      "GET http://dev-qits-maintenance:8080/maintenance/api/pins",
		"pins.workspaces":        "GET http://dev-qits-workspaces-goservice:8080/workspaces/api/pins",
		"pins.projects":          "GET http://dev-qits-projects:8080/projects/api/pins",
		"pins.runner-images":     "GET http://dev-qits-system:8080/system/api/pins",
		"pins.images-in-use":     "GET http://dev-qits-system:8080/system/api/pins/images-in-use",
		"pins.agent-images":      "GET http://nodes-control:8080/nodes/api/pins/images",
		"pins.node-images":       "GET http://nodes-control:8080/nodes/api/nodes/{node}/images",
		"pins.comparison":        "POST http://dev-qits-artifacts:8080/artifacts/api/gc/plan",
		"artifacts.usage.before": "GET http://dev-qits-artifacts:8080/artifacts/api/store/summary",
		"pins.baselines":         "POST http://dev-qits-githost-goservice:8080/githost/api/gc/baseline-pins",
		"branches.stale":         "POST " + staleURL,
		"tags.sweep":             "POST http://dev-qits-githost-goservice:8080/githost/api/gc/tags",
		"claims.idp-clients":     "GET http://dev-qits-deployments:8080/deployments/api/claims/idp-clients",
		"idp.service-clients":    "POST http://dev-qits-idp:8080/idp/api/gc/service-clients",
		"pins.mirror-images":     "GET http://dev-qits-maintenance:8080/maintenance/api/pins/images",
		"mirror.sweep":           "POST http://dev-qits-artifacts:8080/artifacts/api/mirror/gc/sweep",
		"toggles.retirement":     "POST http://dev-qits-toggles:8080/toggles/api/retirement/runs",
		"repos.catalogue":        "GET http://dev-qits-githost-goservice:8080/githost/api/repository-records",
		"usage.after":            "GET http://dev-qits-system:8080/system/api/targets/{id}/docker/disk-usage",
	}
	for id, want := range wantCall {
		c := run.step(t, id).Call
		if c == nil || c.Method+" "+c.URL != want {
			t.Errorf("%s call = %+v, want %s", id, c, want)
		}
	}
	wantTarget := map[string]string{
		"pins.mirror-images": peer.TargetMaintenance,
		"mirror.sweep":       peer.TargetArtifacts,
		"toggles.retirement": peer.TargetToggles,
		"repos.catalogue":    peer.TargetGithost,
	}
	for id, want := range wantTarget {
		if got := gcStep(t, run.process, id).Target; got != want {
			t.Errorf("%s target = %s, want %s", id, got, want)
		}
	}
	if a := run.step(t, "usage.after").Answer; a == nil || a.HTTPStatus == nil || *a.HTTPStatus != 200 {
		t.Errorf("usage.after status = %+v", a)
	}
	// The answer is stored whole, which is what an investigation reads.
	if a := run.step(t, "containers.build-cache").Answer; a == nil || !strings.Contains(str(a.Body), "buildx_buildkit_x0") {
		t.Errorf("containers.build-cache body = %+v", a)
	}
	if c := run.step(t, "toggles.retirement").Call; c.Body != nil {
		t.Errorf("the retirement run is posted without a body: %q", *c.Body)
	}
}

func TestJavaGcRetirementRunIsLastHasNoEdgeAndNothingWaitsOnIt(t *testing.T) {
	steps := gc.New(bothLists()).Steps()
	if last := steps[len(steps)-1]; last.ID != gc.StepTogglesRetirement || len(last.DependsOn) != 0 {
		t.Fatalf("last step = %s depending on %v", last.ID, last.DependsOn)
	}
	for _, s := range steps {
		if slices.Contains(s.DependsOn, gc.StepTogglesRetirement) {
			t.Errorf("%s waits on the retirement run", s.ID)
		}
	}
}

func TestJavaGcDryRunAsksForADryRetirementRun(t *testing.T) {
	peers := healthyPeers()
	run := runGc(t, peers, true)

	res := run.step(t, gc.StepTogglesRetirement)
	if res.Status != process.StatusSucceeded || res.Call.URL != "http://dev-qits-toggles:8080/toggles/api/retirement/runs?dryRun=true" {
		t.Fatalf("retirement = %s %+v", res.Status, res.Call)
	}
	if peers.CallsTo(pDryRetirement) != 1 || peers.CallsTo(gc.TogglesRetirementPath) != 0 {
		t.Fatal("a dry gc run asks for a dry retirement run, and never a real one")
	}
	if !strings.HasPrefix(str(res.Summary), "would file 1 removal ticket (toggles-smoke qits-2799)") {
		t.Errorf("summary = %q", str(res.Summary))
	}
}

func TestJavaGcAFailedRetirementRunStopsNoStore(t *testing.T) {
	cases := []struct {
		name    string
		answer  testkit.ScriptedAnswer
		wantErr string
	}{
		// 502: qits-toggles could not read the deployed pacts, so it filed nothing.
		{"fails closed", testkit.StatusAnswer(502, `{"error":"qits-maintenance did not answer the deployed pacts"}`),
			"http://dev-qits-toggles:8080/toggles/api/retirement/runs answered 502"},
		{"unreachable", testkit.ScriptedAnswer{Error: "qits-toggles: no route"}, "qits-toggles: no route"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			peers := healthyPeers()
			peers.Answer(gc.TogglesRetirementPath, tc.answer)
			run := runGc(t, peers, false)

			if !run.failed {
				t.Fatal("the failure is reported")
			}
			res := run.step(t, gc.StepTogglesRetirement)
			if res.Status != process.StatusFailed || str(res.Error) != tc.wantErr {
				t.Fatalf("retirement = %s %q", res.Status, str(res.Error))
			}
			assertEveryDeleterRanOnce(t, peers)
			if peers.CallsTo(gc.MirrorSweepPath) != 1 {
				t.Error("the mirror sweep did not run")
			}
			assertEveryOtherStepSucceeded(t, run, gc.StepTogglesRetirement)
		})
	}
}

func TestJavaGcMirrorSweepIsHandedTheImagePinsVerbatimAndNeitherStepHasAnEdge(t *testing.T) {
	for _, dryRun := range []bool{false, true} {
		peers := healthyPeers()
		run := runGc(t, peers, dryRun)

		if run.status(gc.StepMirrorSweep) != process.StatusSucceeded {
			t.Fatalf("dryRun=%t: mirror.sweep = %s", dryRun, run.status(gc.StepMirrorSweep))
		}
		call, _ := peers.LastCall(gc.MirrorSweepPath)
		flag := "false"
		if dryRun {
			flag = "true"
		}
		jsonEqual(t, []byte(str(call.Body)), `{"pins":{"images":`+imagePins+`},"dryRun":`+flag+`}`)
		if !dryRun {
			// The tag sweep carries the five sources and nothing else, the plan the baselines and the images of the nodes too.
			for path, want := range map[string]int{pPlan: 7, gc.TagsSweepPath: 5} {
				if pins := sentPins(t, peers, path); len(pins) != want {
					t.Errorf("%s pins carry %d members, want %d", path, len(pins), want)
				}
			}
		}
	}
	for _, s := range gc.New(bothLists()).Steps() {
		if (s.ID == gc.StepPinsMirrorImages || s.ID == gc.StepMirrorSweep) && len(s.DependsOn) != 0 {
			t.Errorf("%s depends on %v", s.ID, s.DependsOn)
		}
		if slices.Contains(s.DependsOn, gc.StepPinsMirrorImages) || slices.Contains(s.DependsOn, gc.StepMirrorSweep) {
			t.Errorf("%s depends on a mirror step: %v", s.ID, s.DependsOn)
		}
	}
}

func TestJavaGcAnUnreadImagePinSetStillSweepsTheMirrorWithoutPins(t *testing.T) {
	const pinsURL = "http://dev-qits-maintenance:8080/maintenance/api/pins/images"
	cases := []struct {
		name         string
		answers      []testkit.ScriptedAnswer
		wantCalls    int
		wantReadErr  string // contained in the read's error
		wantSumStart string
	}{
		{"503 every time", []testkit.ScriptedAnswer{testkit.StatusAnswer(503, notComplete)}, 6,
			pinsURL + " answered 503 (6 attempts, 0s apart)",
			"sent without image pins (pins.mirror-images failed: " + pinsURL + " answered 503 (6 attempts, 0s apart)); "},
		{"500 at once", []testkit.ScriptedAnswer{testkit.StatusAnswer(500, `{"message":"boom"}`)}, 1,
			pinsURL + " answered 500", "sent without image pins (pins.mirror-images failed: "},
		// qits-mirror answers 400 to an empty image list: to it, that reads as "nothing is pinned".
		{"empty pin set", []testkit.ScriptedAnswer{testkit.OkAnswer(`[]`)}, 1,
			"answered no image pins", "sent without image pins (pins.mirror-images failed: "},
		{"not an array", []testkit.ScriptedAnswer{testkit.OkAnswer(`{"pins":[]}`)}, 1,
			"an empty or non-array image pin set is not a pin set", "sent without image pins (pins.mirror-images failed: "},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			peers := healthyPeers()
			peers.AnswerSequence(gc.MirrorImagePinsPath, tc.answers...)
			run := runGc(t, peers, false)

			if !run.failed {
				t.Fatal("the failed read fails the run, like any failed step")
			}
			if n := peers.CallsTo(gc.MirrorImagePinsPath); n != tc.wantCalls {
				t.Errorf("image pins asked %d times, want %d", n, tc.wantCalls)
			}
			read := run.step(t, gc.StepPinsMirrorImages)
			if read.Status != process.StatusFailed || !strings.Contains(str(read.Error), tc.wantReadErr) {
				t.Fatalf("pins.mirror-images = %s %q", read.Status, str(read.Error))
			}
			// The sweep still ran, WITHOUT pins — never the failed answer as if it were a pin set.
			call, _ := peers.LastCall(gc.MirrorSweepPath)
			if str(call.Body) != `{"dryRun":false}` {
				t.Errorf("mirror sweep body = %s", str(call.Body))
			}
			sweep := run.step(t, gc.StepMirrorSweep)
			if sweep.Status != process.StatusSucceeded || !strings.HasPrefix(str(sweep.Summary), tc.wantSumStart) {
				t.Errorf("mirror.sweep = %s %q", sweep.Status, str(sweep.Summary))
			}
			assertEveryDeleterRanOnce(t, peers)
			assertEveryOtherStepSucceeded(t, run, gc.StepPinsMirrorImages, gc.StepMirrorSweep)
		})
	}
}

func TestJavaGcAnImagePinReadThatHealsAfterA503IsForwardedLikeAnyOther(t *testing.T) {
	peers := healthyPeers()
	peers.AnswerSequence(gc.MirrorImagePinsPath, testkit.StatusAnswer(503, notComplete), testkit.OkAnswer(imagePins))
	run := runGc(t, peers, false)

	if run.failed {
		t.Fatal("a healed read is a successful run")
	}
	if s := str(run.step(t, gc.StepPinsMirrorImages).Summary); !strings.HasSuffix(s, "(after 2 attempts)") {
		t.Errorf("summary = %q", s)
	}
	call, _ := peers.LastCall(gc.MirrorSweepPath)
	jsonEqual(t, []byte(str(call.Body)), `{"pins":{"images":`+imagePins+`},"dryRun":false}`)
}

func TestJavaGcAMirrorThatFailsStopsNoOtherStore(t *testing.T) {
	cases := []struct {
		name      string
		pins      *testkit.ScriptedAnswer
		sweep     testkit.ScriptedAnswer
		wantError string
	}{
		{"refused", nil, testkit.StatusAnswer(409, `{"message":"a sweep is running"}`),
			"http://dev-qits-artifacts:8080/artifacts/api/mirror/gc/sweep answered 409"},
		{"unreachable with unread pins says both", &testkit.ScriptedAnswer{Error: "qits-maintenance: no route"},
			testkit.ScriptedAnswer{Error: "qits-mirror: no route"},
			"qits-mirror: no route; sent without image pins (pins.mirror-images failed: qits-maintenance: no route)"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			peers := healthyPeers()
			if tc.pins != nil {
				peers.Answer(gc.MirrorImagePinsPath, *tc.pins)
			}
			peers.Answer(gc.MirrorSweepPath, tc.sweep)
			run := runGc(t, peers, false)

			sweep := run.step(t, gc.StepMirrorSweep)
			if !run.failed || sweep.Status != process.StatusFailed || str(sweep.Error) != tc.wantError {
				t.Fatalf("mirror.sweep = %s %q", sweep.Status, str(sweep.Error))
			}
			if tc.pins == nil && run.status(gc.StepPinsMirrorImages) != process.StatusSucceeded {
				t.Error("the image pin read succeeded")
			}
			assertEveryDeleterRanOnce(t, peers)
			assertEveryOtherStepSucceeded(t, run, gc.StepPinsMirrorImages, gc.StepMirrorSweep)
		})
	}
}

func TestJavaGcAFailedPinReadStillSweepsTheMirror(t *testing.T) {
	peers := healthyPeers()
	peers.Answer(pDeploymentPins, testkit.ScriptedAnswer{Error: "qits-deployments: no route"})
	run := runGc(t, peers, false)

	assertNoDeleterWasCalled(t, peers)
	if run.status(gc.StepMirrorSweep) != process.StatusSucceeded || peers.CallsTo(gc.MirrorSweepPath) != 1 {
		t.Fatal("the pin sources guard the other stores, not the mirror's tags")
	}
}

func TestJavaGcServiceClientSweepDependsOnTheClaimsAndEveryPinAndEmbedsTheClaimsVerbatim(t *testing.T) {
	peers := healthyPeers()
	run := runGc(t, peers, false)

	want := []string{"claims.idp-clients", "pins.deployments", "pins.dependencies", "pins.workspaces", "pins.projects", "pins.runner-images"}
	if got := gcStep(t, run.process, gc.StepIdpServiceClients).DependsOn; !slices.Equal(got, want) {
		t.Errorf("depends on %v", got)
	}
	body := sentBody(t, peers, pServiceClients)
	if string(body["dryRun"]) != "false" || len(body) != 2 {
		t.Errorf("the body is dryRun and claims, nothing else: %v", body)
	}
	// The deployer's claims array, unchanged — every field of every row.
	jsonEqual(t, body["claims"], claimsDoc)
}

func TestJavaGcAClaimSetNobodyCanUseSendsNothingToQitsIdp(t *testing.T) {
	cases := []struct {
		name       string
		answer     testkit.ScriptedAnswer
		wantClaims process.RunStatus
		wantSweep  process.RunStatus
		wantError  string
	}{
		{"unreachable claims read skips the sweep", testkit.ScriptedAnswer{Error: "qits-deployments: no route"},
			process.StatusFailed, process.StatusSkipped, "skipped: claims.idp-clients failed"},
		// The read SUCCEEDED, so the edge lets the sweep run — and the body is what refuses: to
		// qits-idp an empty claim set means nothing is claimed.
		{"no claims is refused", testkit.OkAnswer(`{"claims":[]}`),
			process.StatusSucceeded, process.StatusFailed, "answered no claims"},
		{"no claims array is refused", testkit.OkAnswer(`{"message":"not the claims document"}`),
			process.StatusSucceeded, process.StatusFailed, "answered no claims"},
		{"claims that are not an array are refused", testkit.OkAnswer(`{"claims":{"a":1}}`),
			process.StatusSucceeded, process.StatusFailed, "answered no claims"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			peers := healthyPeers()
			peers.Answer(pClaims, tc.answer)
			run := runGc(t, peers, false)

			if !run.failed {
				t.Fatal("the run is FAILED")
			}
			if got := run.status(gc.StepClaimsIdpClients); got != tc.wantClaims {
				t.Errorf("claims.idp-clients = %s", got)
			}
			sweep := run.step(t, gc.StepIdpServiceClients)
			if sweep.Status != tc.wantSweep || !strings.Contains(str(sweep.Error), tc.wantError) || sweep.Call != nil {
				t.Errorf("idp.service-clients = %s %q call=%+v", sweep.Status, str(sweep.Error), sweep.Call)
			}
			if peers.CallsTo(pServiceClients) != 0 {
				t.Error("no service client may be swept against claims nobody could use")
			}
			// Nothing else waits on the claims.
			for _, id := range []string{gc.StepTagsSweep, gc.StepUsageAfter, gc.StepArtifactsUsageAfter} {
				if run.status(id) != process.StatusSucceeded {
					t.Errorf("%s = %s", id, run.status(id))
				}
			}
		})
	}
	if s := gc.IdpClientClaims(json.RawMessage(`{"claims":[]}`)); s != "0 service-client claims across 0 applications" {
		t.Errorf("empty claims summary = %q", s)
	}
}

func TestJavaGcTagsSweepDependsOnEveryPinAndTheCatalogueAndEmbedsThePinsVerbatim(t *testing.T) {
	peers := healthyPeers()
	run := runGc(t, peers, false)

	want := []string{"pins.deployments", "pins.dependencies", "pins.workspaces", "pins.projects", "pins.runner-images", "repos.catalogue"}
	if got := gcStep(t, run.process, gc.StepTagsSweep).DependsOn; !slices.Equal(got, want) {
		t.Errorf("depends on %v", got)
	}
	body := sentBody(t, peers, gc.TagsSweepPath)
	if string(body["dryRun"]) != "false" {
		t.Errorf("dryRun = %s", body["dryRun"])
	}
	// The same pins artifacts.plan sends, verbatim, without the baselines and the images in use.
	for member, raw := range sentPins(t, peers, gc.TagsSweepPath) {
		if member == "runnerImages" {
			continue
		}
		jsonEqual(t, raw, string(sentPins(t, peers, pPlan)[member]))
	}
	assertPinMembers(t, body["pins"])
}

// assertPinMembers checks a pins object carries the five sources' answers verbatim, and no
// retired member (ciDaemon, configuredImages).
func assertPinMembers(t *testing.T, raw json.RawMessage) {
	t.Helper()
	var pins struct {
		Deployments struct {
			Pins []struct{ ApplicationName string } `json:"pins"`
		} `json:"deployments"`
		Dependencies struct {
			Pins         []struct{ Name string } `json:"pins"`
			Repositories []struct{ Name string } `json:"repositories"`
		} `json:"dependencies"`
		WorkspaceLaunches struct {
			Pins []struct{ Version string } `json:"pins"`
		} `json:"workspaceLaunches"`
		ProjectLaunches struct {
			Pins []struct{ Launches string } `json:"pins"`
		} `json:"projectLaunches"`
	}
	var members map[string]json.RawMessage
	if json.Unmarshal(raw, &pins) != nil || json.Unmarshal(raw, &members) != nil {
		t.Fatalf("pins are no object: %s", raw)
	}
	if len(members) != 5 || members["runnerImages"] == nil || members["ciDaemon"] != nil || members["configuredImages"] != nil {
		t.Errorf("pin members = %v", slices.Sorted(maps.Keys(members)))
	}
	if pins.Deployments.Pins[0].ApplicationName != "qits-ci" ||
		pins.Dependencies.Pins[0].Name != "eu.wohlben.qits:qits-blobstore" ||
		pins.Dependencies.Repositories[1].Name != "qits-workspace-daemon" ||
		pins.WorkspaceLaunches.Pins[0].Version != "2026.903.120000" ||
		pins.ProjectLaunches.Pins[1].Launches != "refinement" {
		t.Errorf("pins are not the sources' answers: %s", raw)
	}
}

func TestJavaGcPinsGoToArtifactsVerbatimUnderTheFourNamesItReads(t *testing.T) {
	peers := healthyPeers()
	runGc(t, peers, false)

	pins := sentPins(t, peers, pPlan)
	delete(pins, "baselines")
	delete(pins, "nodeImages")
	five, _ := json.Marshal(pins)
	assertPinMembers(t, five)
	if peers.CallsTo("/ci/api/daemon") != 0 {
		t.Error("the retired qits-ci is never dialled")
	}
	// The sweep is handed the same document, not a re-read of the peers.
	planCall, _ := peers.LastCall(pPlan)
	sweepCall, _ := peers.LastCall(pSweep)
	if str(planCall.Body) != str(sweepCall.Body) {
		t.Errorf("sweep body differs from plan body:\n%s\n%s", str(sweepCall.Body), str(planCall.Body))
	}
}

func TestJavaGcABrokenReadSkipsTheTagsSweep(t *testing.T) {
	cases := []struct {
		name       string
		path       string
		answer     testkit.ScriptedAnswer
		origin     string
		wantOrigin string
	}{
		{"deployment pins", pDeploymentPins, testkit.ScriptedAnswer{Error: "qits-deployments: no route"}, gc.StepPinsDeployments, "qits-deployments: no route"},
		{"catalogue down", gc.RepositoryRecordsPath, testkit.ScriptedAnswer{Error: "qits-githost: no route"}, gc.StepReposCatalogue, "qits-githost: no route"},
		{"catalogue refused", gc.RepositoryRecordsPath, testkit.StatusAnswer(403, `{"error":"forbidden"}`), gc.StepReposCatalogue,
			"http://dev-qits-githost-goservice:8080/githost/api/repository-records answered 403"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			peers := healthyPeers()
			peers.Answer(tc.path, tc.answer)
			run := runGc(t, peers, false)

			if !run.failed || str(run.step(t, tc.origin).Error) != tc.wantOrigin {
				t.Fatalf("%s = %s %q", tc.origin, run.status(tc.origin), str(run.step(t, tc.origin).Error))
			}
			for _, id := range []string{gc.StepTagsSweep, gc.StepBranchesSweep} {
				res := run.step(t, id)
				if res.Status != process.StatusSkipped || str(res.Error) != "skipped: "+tc.origin+" failed" {
					t.Errorf("%s = %s %q", id, res.Status, str(res.Error))
				}
			}
			if peers.CallsTo(gc.TagsSweepPath) != 0 || peers.CallsTo(pBranches) != 0 {
				t.Error("no tag or branch may be swept without its reads")
			}
			if tc.origin == gc.StepReposCatalogue && run.status(gc.StepContainersBuildCache) != process.StatusSucceeded {
				t.Error("nothing else waits on the catalogue")
			}
		})
	}
}

func TestJavaGcTheCatalogueIsTheGithostsRowsAndTheBranchSweepGetsProjectAndName(t *testing.T) {
	cases := []struct {
		name        string
		catalogue   string
		wantSummary string
		wantRepos   string
		wantLeftOut string
	}{
		// A row that cannot be named, or has no main branch to compare with, is not swept: its id is not sent instead.
		{"rows", `{"repositories":[
		  {"id":"r-1","projectSlug":"qits","name":"qits-ci","mainBranch":"trunk","declared":true,"shortSlug":"qcis","archived":false},
		  {"id":"r-2","projectSlug":"other","name":"qits-ci","mainBranch":"main","declared":true},
		  {"id":"r-3","projectSlug":"qits","name":null,"mainBranch":"main","declared":false},
		  {"id":"r-4","projectSlug":null,"name":"no-project","mainBranch":"main"},
		  {"id":"r-5","projectSlug":"qits","name":" ","mainBranch":"main"},
		  {"id":"r-6","projectSlug":"qits","name":"no-main-branch","mainBranch":null}]}`,
			"6 repositories in the catalogue",
			`[{"projectSlug":"qits","name":"qits-ci"},{"projectSlug":"other","name":"qits-ci"}]`,
			"; 4 not swept: no project, name or main branch in the catalogue"},
		{"empty", `{"repositories":[]}`, "0 repositories in the catalogue", `[]`, ""},
		// A 200 the step cannot read is an empty iteration set: the branch sweep deletes nothing.
		{"malformed", `not json`, "0 repositories in the catalogue", `[]`, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			peers := healthyPeers()
			peers.Answer(gc.RepositoryRecordsPath, testkit.OkAnswer(tc.catalogue))
			run := runGc(t, peers, false)

			cat := run.step(t, gc.StepReposCatalogue)
			if cat.Status != process.StatusSucceeded || str(cat.Summary) != tc.wantSummary {
				t.Fatalf("repos.catalogue = %s %q", cat.Status, str(cat.Summary))
			}
			if peers.CallsTo(gc.RepositoryRecordsPath) != 1 || peers.CallsTo("/projects/api/repositories") != 0 {
				t.Error("the githost is asked once, and qits-projects not at all")
			}
			jsonEqual(t, sentBody(t, peers, pBranches)["repositories"], tc.wantRepos)
			sweep := run.step(t, gc.StepBranchesSweep)
			if s := str(sweep.Summary); sweep.Status != process.StatusSucceeded || !strings.HasSuffix(s, tc.wantLeftOut) ||
				tc.wantLeftOut == "" && strings.Contains(s, "not swept") {
				t.Errorf("branches.sweep = %s %q", sweep.Status, s)
			}
			if run.status(gc.StepTagsSweep) != process.StatusSucceeded {
				t.Errorf("tags.sweep = %s", run.status(gc.StepTagsSweep))
			}
		})
	}
}

func TestJavaGcAnUnreadPinSourceStopsEveryDeleter(t *testing.T) {
	cases := []struct {
		name      string
		path      string
		answer    testkit.ScriptedAnswer
		truncate  bool
		origin    string
		wantErr   string
		wantCalls int
	}{
		// 200 with a body that is not JSON is a failed read, not an absent member.
		{"answered something unreadable", pProjectPins, testkit.StatusAnswer(200, `{"pins":[…truncated`), false,
			gc.StepPinsProjects, "not JSON", 1},
		// A cut-off pin answer is a FAILED read, never "0 manifest pins".
		{"truncated", pDependencyPins, testkit.OkAnswer(`{"generatedAt":"2026-10-10T20:55:56Z","repositories":[`), true,
			gc.StepPinsDependencies, "parse limit", 1},
		{"effective launch pins unreachable", pWorkspacePins, testkit.ScriptedAnswer{Error: "qits-workspaces: no route"}, false,
			gc.StepPinsWorkspaces, "no route", 1},
		{"runner image pins unreachable", pRunnerPins, testkit.ScriptedAnswer{Error: "qits-system: no route"}, false,
			gc.StepPinsRunnerImages, "no route", 1},
		{"runner image pins not found", pRunnerPins, testkit.StatusAnswer(404, `{"message":"not found"}`), false,
			gc.StepPinsRunnerImages, "answered 404", 1},
		{"runner image pins unreadable", pRunnerPins, testkit.StatusAnswer(200, `{"pins":[`), false,
			gc.StepPinsRunnerImages, "not JSON", 1},
		{"runner image pins 503 every time", pRunnerPins, testkit.StatusAnswer(503, notComplete), false,
			gc.StepPinsRunnerImages, "503 (6 attempts", 6},
		{"deployment pins unreachable, not asked again", pDeploymentPins, testkit.ScriptedAnswer{Error: "qits-deployments: no route"}, false,
			gc.StepPinsDeployments, "no route", 1},
		{"dependency pins unreachable", pDependencyPins, testkit.ScriptedAnswer{Error: "qits-maintenance: no route"}, false,
			gc.StepPinsDependencies, "no route", 1},
		{"503 every time", pDependencyPins, testkit.StatusAnswer(503, notComplete), false,
			gc.StepPinsDependencies, "/maintenance/api/pins answered 503 (6 attempts, 0s apart)", 6},
		// A 500 is an answer about the peer, not about a moment: no second ask.
		{"500 at once", pDependencyPins, testkit.StatusAnswer(500, `{"message":"boom"}`), false,
			gc.StepPinsDependencies, "/maintenance/api/pins answered 500", 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fake := healthyPeers()
			fake.Answer(tc.path, tc.answer)
			var peers peer.Client = fake
			if tc.truncate {
				peers = truncating{FakePeers: fake, path: tc.path}
			}
			run := runGc(t, peers, false)

			if !run.failed {
				t.Fatal("a broken pin read fails the run")
			}
			pin := run.step(t, tc.origin)
			if pin.Status != process.StatusFailed || !strings.Contains(str(pin.Error), tc.wantErr) {
				t.Fatalf("%s = %s %q", tc.origin, pin.Status, str(pin.Error))
			}
			if n := fake.CallsTo(tc.path); n != tc.wantCalls {
				t.Errorf("%s asked %d times, want %d", tc.path, n, tc.wantCalls)
			}
			if tc.wantCalls > 1 && len(run.waits) != tc.wantCalls-1 {
				t.Errorf("waited %d times between %d asks", len(run.waits), tc.wantCalls)
			}
			for _, id := range deleterSteps {
				res := run.step(t, id)
				if res.Status != process.StatusSkipped || str(res.Error) != "skipped: "+tc.origin+" failed" {
					t.Errorf("%s = %s %q", id, res.Status, str(res.Error))
				}
			}
			assertNoDeleterWasCalled(t, fake)
			// The reads still run: the other pins, the catalogue, the claims and the opening measurements.
			for _, id := range []string{gc.StepUsageBefore, gc.StepArtifactsUsageBefore, gc.StepReposCatalogue, gc.StepClaimsIdpClients, gc.StepPinsMirrorImages, gc.StepMirrorSweep, gc.StepTogglesRetirement} {
				if run.status(id) != process.StatusSucceeded {
					t.Errorf("%s = %s", id, run.status(id))
				}
			}
			for _, src := range gc.PinSources {
				if src.StepID != tc.origin && run.status(src.StepID) != process.StatusSucceeded {
					t.Errorf("%s = %s", src.StepID, run.status(src.StepID))
				}
			}
			// The closing measurements cascade: the steps they follow were skipped BY A FAILURE.
			for _, id := range []string{gc.StepUsageAfter, gc.StepArtifactsUsageAfter} {
				if res := run.step(t, id); res.Status != process.StatusSkipped || str(res.Error) != "skipped: "+tc.origin+" failed" {
					t.Errorf("%s = %s %q", id, res.Status, str(res.Error))
				}
			}
		})
	}
}

// qits-5448, qits-5791: without the images in use, or those of the agents, nothing in the registry is deleted, and everything else runs as
// ever: the hosts, the branches, the git tags and the service clients do not need these lists. The run is
// FAILED, so that it is seen.
func TestGcWithoutTheImagesInUseOrThoseOfTheAgentsOnlyTheRegistryIsLeftAlone(t *testing.T) {
	healthy := healthyPeers()
	runGc(t, healthy, false)

	for _, tc := range []struct {
		name    string
		path    string
		step    string
		answer  testkit.ScriptedAnswer
		wantErr string
		asks    int
	}{
		{"a target that does not say what it uses", pImagesInUse, gc.StepPinsImagesInUse, testkit.StatusAnswer(503, `{"code":"IMAGES_IN_USE_UNREADABLE"}`), "503 (6 attempts", 6},
		{"a qits-system from before the list", pImagesInUse, gc.StepPinsImagesInUse, testkit.StatusAnswer(404, `{"message":"not found"}`), "answered 404", 1},
		{"no pins", pImagesInUse, gc.StepPinsImagesInUse, testkit.OkAnswer(`{"targets":[]}`), "without a 'pins' array", 1},
		{"a pin without a version", pImagesInUse, gc.StepPinsImagesInUse, testkit.OkAnswer(`{"pins":[{"image":"qits/workspace"}]}`), "without an image or a version", 1},
		{"a digest that is none", pImagesInUse, gc.StepPinsImagesInUse, testkit.OkAnswer(`{"pins":[],"digests":[{"image":"qits/workspace","digest":"sha256:short"}]}`), "without a name or a sha256 digest", 1},
		{"no answer of nodes-control", pAgentImages, gc.StepPinsAgentImages, testkit.ScriptedAnswer{Error: "nodes-control: no route"}, "no route", 1},
		{"nodes-control is not ready", pAgentImages, gc.StepPinsAgentImages, testkit.StatusAnswer(503, `{"code":"unavailable"}`), "503 (6 attempts", 6},
		{"nodes-control refuses", pAgentImages, gc.StepPinsAgentImages, testkit.StatusAnswer(403, ``), "answered 403", 1},
		{"a nodes-control from before the list", pAgentImages, gc.StepPinsAgentImages, testkit.StatusAnswer(404, `{}`), "answered 404", 1},
		{"no pins of the agents", pAgentImages, gc.StepPinsAgentImages, testkit.OkAnswer(`{"pins":null}`), "without a 'pins' array", 1},
		{"an agent's image without a version", pAgentImages, gc.StepPinsAgentImages, testkit.OkAnswer(`{"pins":[{"image":"qits/tool","version":""}]}`), "without an image or a version", 1},
		{"an agent's image without a name", pAgentImages, gc.StepPinsAgentImages, testkit.OkAnswer(`{"pins":[{"image":"","version":"1"}]}`), "without an image or a version", 1},
		{"an agent's image whose name is none", pAgentImages, gc.StepPinsAgentImages, testkit.OkAnswer(`{"pins":[{"image":"qits//tool","version":"1"}]}`), "no name of an image", 1},
		{"an agent's image whose digest is none", pAgentImages, gc.StepPinsAgentImages, testkit.OkAnswer(`{"pins":[{"image":"qits/tool","version":"sha256:short"}]}`), "neither a tag nor a sha256 digest", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			peers := healthyPeers()
			peers.Answer(tc.path, tc.answer)
			run := runGc(t, peers, false)

			if !run.failed {
				t.Error("the run is not FAILED")
			}
			asks := tc.asks
			if tc.path == pAgentImages { // pins.node-images reads them too, after the lists
				asks *= 2
			}
			pin := run.step(t, tc.step)
			if pin.Status != process.StatusFailed || !strings.Contains(str(pin.Error), tc.wantErr) || peers.CallsTo(tc.path) != asks {
				t.Errorf("%s = %s %q after %d asks", tc.step, pin.Status, str(pin.Error), peers.CallsTo(tc.path))
			}
			skipped := append(slices.Clone(registrySteps), gc.StepPinsComparison, gc.StepArtifactsUsageAfter, gc.StepUsageAfter)
			for _, s := range run.process.Steps() {
				res := run.step(t, s.ID)
				switch {
				case s.ID == tc.step:
				case s.ID == gc.StepPinsNodeImages && tc.path == pAgentImages:
					if res.Status != process.StatusFailed || !strings.Contains(str(res.Error), tc.wantErr[:3]) {
						t.Errorf("%s = %s %q", s.ID, res.Status, str(res.Error))
					}
				case slices.Contains(skipped, s.ID):
					if res.Status != process.StatusSkipped || str(res.Error) != "skipped: "+tc.step+" failed" {
						t.Errorf("%s = %s %q", s.ID, res.Status, str(res.Error))
					}
				case res.Status != process.StatusSucceeded:
					t.Errorf("%s = %s %q", s.ID, res.Status, str(res.Error))
				}
			}
			// What the other steps send is what they send in a healthy run: nothing keeps less.
			for _, path := range deleters {
				if path == pPlan || path == pSweep {
					if peers.CallsTo(path) != 0 {
						t.Errorf("%s was called", path)
					}
					continue
				}
				jsonEqual(t, []byte(str(mustCall(t, peers, path).Body)), str(mustCall(t, healthy, path).Body))
			}
			if sentPins(t, peers, gc.BaselinePinsPath)["runnerImages"] == nil {
				t.Error("the git host was sent no runner images")
			}
		})
	}
}

func TestJavaGcEveryStepThatDeletesDependsOnEveryPinSource(t *testing.T) {
	reads := []string{
		"usage.before", "artifacts.usage.before", "pins.deployments", "pins.dependencies", "pins.workspaces",
		"pins.projects", "pins.runner-images", "pins.images-in-use", "pins.agent-images", "pins.node-images", "pins.comparison", "pins.baselines", "repos.catalogue", "claims.idp-clients", "pins.mirror-images", "artifacts.usage.after",
		"usage.after", "toggles.retirement",
		// mirror.sweep deletes without a pin edge on purpose: its fail-safe is the mirror's own.
		"mirror.sweep",
	}
	pins := []string{"pins.deployments", "pins.dependencies", "pins.workspaces", "pins.projects", "pins.runner-images"}
	var checked []string
	for _, s := range gc.New(bothLists()).Steps() {
		if slices.Contains(reads, s.ID) {
			continue
		}
		checked = append(checked, s.ID)
		for _, p := range pins {
			if !slices.Contains(s.DependsOn, p) {
				t.Errorf("%s deletes without the %s edge: %v", s.ID, p, s.DependsOn)
			}
		}
		for _, p := range []string{gc.StepPinsImagesInUse, gc.StepPinsAgentImages, gc.StepPinsNodeImages} {
			if got := slices.Contains(s.DependsOn, p); got != slices.Contains(registrySteps, s.ID) {
				t.Errorf("%s waits on %s: %v", s.ID, p, got)
			}
		}
	}
	if !slices.Equal(checked, deleterSteps) {
		t.Errorf("deleters = %v, want %v", checked, deleterSteps)
	}
}

func TestGcThePlanAndTheSweepCarryTheSameRunnerImagePinsReadOnce(t *testing.T) {
	peers := healthyPeers()
	runGc(t, peers, false)

	if n := peers.CallsTo(pRunnerPins); n != 1 {
		t.Errorf("qits-system was asked %d times", n)
	}
	sent := func(path string) string {
		var pins map[string]json.RawMessage
		_ = json.Unmarshal(sentBody(t, peers, path)["pins"], &pins)
		return string(pins["runnerImages"])
	}
	plan, sweep := sent(pPlan), sent(pSweep)
	if plan != sweep || !strings.Contains(plan, "2026.1222.203357") || !strings.Contains(plan, "2026.1222.221317") {
		t.Errorf("runnerImages: plan %s, sweep %s", plan, sweep)
	}
}

// qits-5448, qits-5791: qits-artifacts gets the images in use and those of the agents within the runner
// images, by tag and by digest, and none of another registry: it would refuse all pins for that one. The
// git host reads no runner images and gets those of qits-system alone.
func TestGcTheImagesInUseGoWithTheRunnerImagesToTheRegistryOnly(t *testing.T) {
	peers := healthyPeers()
	runGc(t, peers, false)
	if n := peers.CallsTo(pImagesInUse); n != 1 {
		t.Errorf("the images in use were read %d times", n)
	}
	if n := peers.CallsTo(pAgentImages); n != 2 {
		t.Errorf("the images of the agents were read %d times", n)
	}
	for _, path := range []string{gc.TagsSweepPath, gc.BaselinePinsPath} {
		if raw := string(sentPins(t, peers, path)["runnerImages"]); !strings.Contains(raw, "2026.1222.203357") ||
			strings.Contains(raw, "2026.1226.181428") || strings.Contains(raw, "2026.1228.125425") || strings.Contains(raw, "digests") {
			t.Errorf("%s was sent the runner images %s", path, raw)
		}
	}
	for _, path := range []string{pPlan, pSweep} {
		var images struct{ Digests json.RawMessage }
		if err := json.Unmarshal(sentPins(t, peers, path)["runnerImages"], &images); err != nil {
			t.Fatal(err)
		}
		jsonEqual(t, images.Digests,
			`[{"image":"qits/build-images/release-tools","digest":"sha256:c72a09fad6e69c2220e61bb2c087722adfc090110961c6a47712221aaf702cce","targets":["localhost"]},
			  {"image":"qits/tool","digest":"sha256:0fad6e69c2220e61bb2c087722adfc090110961c6a47712221aaf702ccec72a0"}]`)
		call, ok := peers.LastCall(path)
		if !ok || call.Body == nil {
			t.Fatalf("%s was not called", path)
		}
		body := *call.Body
		for _, want := range []string{"2026.1226.181428", "2026.1222.185546", "2026.1222.203357", `{"image":"qits/qits-mirror-node-go","version":"2026.1228.125425"}`} {
			if !strings.Contains(body, want) {
				t.Errorf("%s was sent no %s", path, want)
			}
		}
		if strings.Contains(body, "busybox") {
			t.Errorf("%s was sent an image of another registry", path)
		}
		if strings.Contains(body, "old-box") {
			t.Errorf("%s was sent the targets of the list", path)
		}
	}
}

// qits-5496: the agent of a node removes its images. The gc sends the runners' own builders the images in
// use (qits-5447), and asks no target to remove images or volumes.
func TestGcAsksTheTargetsOnlyToCleanTheirOwnBuilders(t *testing.T) {
	for _, dryRun := range []bool{false, true} {
		peers := healthyPeers()
		runGc(t, peers, dryRun)

		flag := "false"
		if dryRun {
			flag = "true"
		}
		jsonEqual(t, []byte(str(mustCall(t, peers, pBuildCache).Body)),
			`{"dryRun":`+flag+`,"keepImages":["hub/library/postgres:18.4","node:24-alpine","qits/workspace-base:2026.902.143920"]}`)
		for _, door := range []string{"gc/images", "gc/volumes"} {
			if n := peers.CallsTo(gc.TargetDoorPath("t-1", door)); n != 0 {
				t.Errorf("dryRun=%t: %s was called %d times", dryRun, door, n)
			}
		}
	}
}

func mustCall(t *testing.T, peers *testkit.FakePeers, path string) peer.Call {
	t.Helper()
	c, ok := peers.LastCall(path)
	if !ok {
		t.Fatalf("%s was not called", path)
	}
	return c
}

func TestJavaGcADryRunCallsEveryPeerWithItsOwnFlagAndSkipsTheSweepThatDeletes(t *testing.T) {
	peers := healthyPeers()
	run := runGc(t, peers, true)

	// A skipped step does not fail a run.
	if run.failed {
		t.Fatal("a dry run with every peer healthy succeeds")
	}
	sweep := run.step(t, gc.StepArtifactsSweep)
	if sweep.Status != process.StatusSkipped || str(sweep.Error) != "dry run" || sweep.Call != nil || sweep.Skip != process.SkipPolicy {
		t.Fatalf("artifacts.sweep = %+v", sweep)
	}
	if peers.CallsTo(pSweep) != 0 {
		t.Fatal("a dry run must not call the sweep")
	}
	for _, path := range []string{pBuildCache, pBranches, gc.StaleBranchesPath, gc.TagsSweepPath, pServiceClients, gc.MirrorSweepPath} {
		if got := string(sentBody(t, peers, path)["dryRun"]); got != "true" {
			t.Errorf("%s dryRun = %s", path, got)
		}
	}
	branches := sentBody(t, peers, pBranches)
	jsonEqual(t, branches["repositories"], `[{"projectSlug":"qits","name":"qits-ci"},{"projectSlug":"qits","name":"qits-docs"}]`)
	jsonEqual(t, branches["keepPrefixes"], `["environment/","release/"]`)
	// A policy skip does not cascade: the measurements behind the withheld step still run.
	assertEveryOtherStepSucceeded(t, run, gc.StepArtifactsSweep)
	if peers.CallsTo(gc.TogglesRetirementPath) != 0 {
		t.Error("a dry gc run never asks for a real retirement run")
	}
}

func TestJavaGcAPinReadThatAnswers503IsAskedAgainAndTheRunDeletesOnceItHeals(t *testing.T) {
	peers := healthyPeers()
	peers.AnswerSequence(pDependencyPins, testkit.StatusAnswer(503, notComplete), testkit.OkAnswer(`{"repositories":[],"pins":[]}`))
	run := runGc(t, peers, false)

	if run.failed || peers.CallsTo(pDependencyPins) != 2 {
		t.Fatalf("failed=%t asks=%d", run.failed, peers.CallsTo(pDependencyPins))
	}
	pin := run.step(t, gc.StepPinsDependencies)
	if *pin.Answer.HTTPStatus != 200 || !strings.HasSuffix(str(pin.Summary), "(after 2 attempts)") {
		t.Errorf("the row is the last read's: %d %q", *pin.Answer.HTTPStatus, str(pin.Summary))
	}
	assertEveryDeleterRanOnce(t, peers)
}

func TestJavaGcAPeerThatRefusesTheCallIsAFailedStepNamingTheStatus(t *testing.T) {
	peers := healthyPeers()
	peers.Answer(pPlan, testkit.StatusAnswer(401, `{"message":"unauthorized"}`))
	run := runGc(t, peers, false)

	plan := run.step(t, gc.StepArtifactsPlan)
	if !run.failed || plan.Status != process.StatusFailed || *plan.Answer.HTTPStatus != 401 || !strings.HasSuffix(str(plan.Error), "answered 401") {
		t.Fatalf("artifacts.plan = %s %q", plan.Status, str(plan.Error))
	}
	// The refusal's body is kept, because it usually says which audience was expected.
	if !strings.Contains(str(plan.Answer.Body), "unauthorized") {
		t.Error("the refusal's body is kept")
	}
	if res := run.step(t, gc.StepArtifactsSweep); res.Status != process.StatusSkipped || str(res.Error) != "skipped: artifacts.plan failed" {
		t.Errorf("artifacts.sweep = %s %q", res.Status, str(res.Error))
	}
}

func TestJavaGcAnArtifactsSweepThatReportsItsOwnFailureIsAFailedStep(t *testing.T) {
	const figures = `"sweep":{"blobsUnlinked":91,"bytesReclaimed":17800000000}`
	cases := []struct {
		name        string
		answer      string
		wantStatus  process.RunStatus
		wantErrEnd  string
		wantSummary string
	}{
		{"aborted",
			`{"aborted":"the run was aborted before anything was deleted: pins unread","types":[{"type":"docs","error":"the run was aborted"}],"sweep":{"blobsUnlinked":0,"bytesReclaimed":0}}`,
			process.StatusFailed, pSweep + " answered 200 and reported: aborted: the run was aborted before anything was deleted: pins unread", ""},
		{"a type refused",
			`{"aborted":null,"types":[{"type":"docs","error":null},{"type":"ci-screenshots","error":"IllegalStateException: stub"}],` + figures + `}`,
			process.StatusFailed, "and reported: 1 type refused (ci-screenshots)", "91 blobs unlinked, 17.8 GB reclaimed; 1 type refused (ci-screenshots)"},
		{"repaired a broken item",
			`{"aborted":null,"types":[{"type":"maven-packages","error":null}],` + figures + `,"warnings":[{"type":"maven-packages","repository":"maven","identity":"g:a:1","problem":"its pom could not be read","action":"kept"}]}`,
			process.StatusFailed, "and reported: 1 warning: maven-packages g:a:1", ""},
		{"clean",
			`{"aborted":null,"types":[{"type":"docs","error":null}],` + figures + `,"warnings":[]}`,
			process.StatusSucceeded, "", "91 blobs unlinked, 17.8 GB reclaimed"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			peers := healthyPeers()
			peers.Answer(pSweep, testkit.OkAnswer(tc.answer))
			run := runGc(t, peers, false)

			sweep := run.step(t, gc.StepArtifactsSweep)
			if sweep.Status != tc.wantStatus || run.failed != (tc.wantStatus == process.StatusFailed) {
				t.Fatalf("artifacts.sweep = %s (run failed=%t)", sweep.Status, run.failed)
			}
			if tc.wantErrEnd != "" && !strings.HasSuffix(str(sweep.Error), tc.wantErrEnd) {
				t.Errorf("error = %q", str(sweep.Error))
			}
			if tc.wantSummary != "" && str(sweep.Summary) != tc.wantSummary {
				t.Errorf("summary = %q", str(sweep.Summary))
			}
		})
	}
}

func TestJavaGcThePlansWarningsFailOnlyADryRehearsal(t *testing.T) {
	const withWarning = `{"summary":{"executable":true,"identitiesCondemned":128,"reclaimable":"19.3 GB"},"warnings":[{"type":"go-modules","identity":"m@v1.0.0"}]}`
	for _, dryRun := range []bool{true, false} {
		peers := healthyPeers()
		peers.Answer(pPlan, testkit.OkAnswer(withWarning))
		run := runGc(t, peers, dryRun)

		plan := run.step(t, gc.StepArtifactsPlan)
		if dryRun {
			if plan.Status != process.StatusFailed || !strings.HasSuffix(str(plan.Error), "and reported: 1 warning: go-modules m@v1.0.0") {
				t.Errorf("dry plan = %s %q", plan.Status, str(plan.Error))
			}
			if peers.CallsTo(pSweep) != 0 {
				t.Error("a dry run never sweeps")
			}
			continue
		}
		// A real run does not fail the plan on its warnings, so the sweep still repairs.
		if plan.Status != process.StatusSucceeded ||
			str(plan.Summary) != "128 identities, 19.3 GB reclaimable, executable=true; 1 warning: go-modules m@v1.0.0" {
			t.Errorf("real plan = %s %q", plan.Status, str(plan.Summary))
		}
		if peers.CallsTo(pSweep) != 1 {
			t.Error("the sweep still runs")
		}
	}
}

func TestJavaGcProcessDescriptor(t *testing.T) {
	proc := gc.New(bothLists())
	if proc.Kind() != "gc" || proc.Name() != "Garbage collection" || !proc.DryRunnable() || !proc.AgentStartable() ||
		!strings.Contains(proc.Description(), "qits-toggles") {
		t.Errorf("descriptor = %s %q %t %t", proc.Kind(), proc.Name(), proc.DryRunnable(), proc.AgentStartable())
	}
}
