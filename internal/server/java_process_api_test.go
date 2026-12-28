package server_test

// Ports of ProcessApiTest (the REST boundary: shapes, status codes and refusals) and of the
// surface claims of PackagedSurfaceIT and OpenApiSchemaExportTest.

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-orchestrator-goservice/docs"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/gc"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/sbomcheck"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/scan"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/run"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/testkit"
)

const api = "/orchestrator/api"

// scriptHappyGc answers every peer a gc run asks, the way ProcessApiTest's @BeforeEach does.
func scriptHappyGc(env *testkit.Env) {
	p := env.Peers
	p.Answer("/system/api/targets", testkit.OkAnswer(`[{"id":"t-1","name":"localhost","connected":true,"hostCleanup":"NODE"}]`))
	p.Answer("/system/api/targets/t-1/docker/disk-usage", testkit.OkAnswer(`{"types":[{"Type":"Images","TotalCount":"3","Active":"1","Size":"2.1GB","Reclaimable":"1.4GB (66%)"}]}`))
	p.Answer("/system/api/targets/t-1/docker/gc/images", testkit.OkAnswer(`{"dryRun":true,"removed":[],"kept":[],"failed":[]}`))
	p.Answer("/system/api/targets/t-1/docker/gc/volumes", testkit.OkAnswer(`{"dryRun":true,"removed":[],"kept":[],"failed":[]}`))
	p.Answer("/system/api/targets/t-1/docker/gc/build-cache", testkit.OkAnswer(`{"host":{"reclaimedBytes":0},"builders":[]}`))
	p.Answer("/artifacts/api/store/summary", testkit.OkAnswer(`{"diskTotalBytes":10,"ociUnionBytes":8,"docsBytes":1,"sbomBytes":1}`))
	p.Answer("/deployments/api/pins", testkit.OkAnswer(`{"pins":[{"applicationName":"qits-ci","shas":["abc"]}]}`))
	p.Answer("/maintenance/api/pins", testkit.OkAnswer(`{"repositories":[{"name":"qits-ci-service"}],"pins":[]}`))
	p.Answer("/workspaces/api/pins", testkit.OkAnswer(`{"pins":[{"image":"qits/workspace","version":"0","launches":"workspace"}]}`))
	p.Answer("/projects/api/pins", testkit.OkAnswer(`{"pins":[{"image":"qits/project-agent","version":"0","launches":"agent"}]}`))
	p.Answer("/system/api/pins", testkit.OkAnswer(`{"pins":[]}`))
	p.Answer("/system/api/pins/images-in-use", testkit.OkAnswer(`{"pins":[],"targets":[]}`))
	p.Answer("/nodes/api/pins/images", testkit.OkAnswer(`{"pins":[]}`))
	p.Answer("/artifacts/api/gc/plan", testkit.OkAnswer(`{"summary":{"executable":true}}`))
	p.Answer("/artifacts/api/gc/sweep", testkit.OkAnswer(`{"sweep":{"blobsUnlinked":0}}`))
	p.Answer("/githost/api/repository-records", testkit.OkAnswer(`{"repositories":[{"id":"r-1","projectSlug":"qits","name":"qits-ci","mainBranch":"main"}]}`))
	p.Answer("/workspaces/api/gc/branches", testkit.OkAnswer(`{"dryRun":false,"repositoriesExamined":1,"branchesExamined":4,"removed":[{"repositoryId":"r-1","repositoryName":"qits-ci","branch":"old-work"}],"errors":[]}`))
	p.Answer("/projects/api/work/stale-branches/sweep", testkit.OkAnswer(`{"dryRun":true,"repositoriesExamined":1,"branchesExamined":4,"removed":[{"project":"qits","repository":"qits-ci","branch":"ticket/qits-7","item":"qits-7","commit":"0000000000000000000000000000000000000007","lastCommitAt":"2026-01-01T00:00:00Z","keptRef":"refs/qits/given-up/ticket/qits-7/0000000000000000000000000000000000000007"}],"kept":[{"reason":"YOUNG","count":3}],"errors":[],"more":false}`))
	p.Answer("/githost/api/gc/baseline-pins", testkit.OkAnswer(`{"generatedAt":"2026-12-26T12:00:00Z","refs":1,"blobs":["`+strings.Repeat("0", 64)+`"]}`))
	p.Answer("/githost/api/gc/tags", testkit.OkAnswer(`{"dryRun":false,"repositories":1,"examined":1,"deleted":[{"repository":"qits-ci","tag":"old","host":true,"twin":true}],"kept":{"newest":0,"pinnedVersion":1,"gitlink":0,"inFlight":0,"young":0},"errors":[]}`))
	p.Answer("/deployments/api/claims/idp-clients", testkit.OkAnswer(`{"claims":[{"clientId":"dev-qits-ci","applicationName":"qits-ci","environmentName":"dev","createdAt":"2026-09-01T10:00:00Z"}]}`))
	p.Answer("/idp/api/gc/service-clients", testkit.OkAnswer(`{"dryRun":false,"removed":[],"kept":[{"clientId":"dev-qits-ci","reason":"claimed"}],"keptCounts":{"claimed":1,"grace":0,"caller":0}}`))
	p.Answer("/maintenance/api/pins/images", testkit.OkAnswer(`[{"name":"node","version":"24-alpine"}]`))
	p.Answer("/artifacts/api/mirror/gc/sweep", testkit.OkAnswer(`{"dryRun":false,"pins":{"supplied":true,"images":1},"types":[],"blobs":{"unlinked":0,"reclaimedBytes":0}}`))
	p.Answer("/toggles/api/retirement/runs?dryRun=true", testkit.OkAnswer(`{"dryRun":true,"used":[],"filed":[],"kept":[],"dropped":[],"failed":[]}`))
	p.Answer("/toggles/api/retirement/runs", testkit.OkAnswer(`{"dryRun":false,"used":[],"filed":[],"kept":[],"dropped":[],"failed":[]}`))
}

// getJSON reads url as tok into out and returns the status.
func getJSON(t *testing.T, url, tok string, out any) int {
	t.Helper()
	resp := doReq(t, http.MethodGet, url, tok, "")
	defer resp.Body.Close()
	if out != nil && resp.StatusCode < 300 {
		if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
			t.Fatalf("decode %s: %v", url, err)
		}
	}
	return resp.StatusCode
}

func body(t *testing.T, resp *http.Response) string {
	t.Helper()
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func message(t *testing.T, resp *http.Response) string {
	t.Helper()
	defer resp.Body.Close()
	var m struct{ Message string }
	_ = json.NewDecoder(resp.Body).Decode(&m)
	return m.Message
}

// startKind starts a run of kind and returns its id.
func startKind(t *testing.T, env *testkit.Env, tok, kind string, dryRun bool) string {
	t.Helper()
	body := `{"dryRun":false}`
	if dryRun {
		body = `{"dryRun":true}`
	}
	resp := doReq(t, http.MethodPost, env.URL+api+"/processes/"+kind+"/runs", tok, body)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("start %s = %d", kind, resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); ct != "application/json" {
		t.Fatalf("start %s content type = %q", kind, ct)
	}
	var started struct{ ID string }
	if err := json.NewDecoder(resp.Body).Decode(&started); err != nil || started.ID == "" {
		t.Fatalf("start %s: no id (%v)", kind, err)
	}
	return started.ID
}

// awaitClosed polls the run the way the client does, until it is no longer RUNNING.
func awaitClosed(t *testing.T, env *testkit.Env, tok, id string) run.RunDetailDto {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		var detail run.RunDetailDto
		if code := getJSON(t, env.URL+api+"/runs/"+id, tok, &detail); code != http.StatusOK {
			t.Fatalf("read run %s = %d", id, code)
		}
		if detail.Status != string(process.StatusRunning) {
			return detail
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("run %s never finished", id)
	return run.RunDetailDto{}
}

func stepByID(steps []run.RunStepDto, id string) run.RunStepDto {
	for _, s := range steps {
		if s.ID == id {
			return s
		}
	}
	return run.RunStepDto{}
}

func TestJavaProcessApi(t *testing.T) {
	env := testkit.Start(t)
	admin := env.Idp.Mint(t, "operator", "qits:admin")

	t.Run("theProcessListingIsTheDefinitionTheClientDrawsTheGraphFrom", func(t *testing.T) {
		var list []run.ProcessDto
		if code := getJSON(t, env.URL+api+"/processes", admin, &list); code != http.StatusOK {
			t.Fatalf("status %d", code)
		}
		kinds := []string{}
		byKind := map[string]run.ProcessDto{}
		for _, p := range list {
			kinds = append(kinds, p.Kind)
			byKind[p.Kind] = p
		}
		if !slices.Equal(kinds, []string{"gc", "sbom-check", "scan"}) {
			t.Fatalf("kinds = %v", kinds)
		}
		g := byKind["gc"]
		if g.Name != "Garbage collection" || g.Description == "" || !g.DryRunnable {
			t.Fatalf("gc = %+v", g)
		}
		want := env.Gc.Steps()
		if len(g.Steps) != len(want) {
			t.Fatalf("gc steps = %d, want %d", len(g.Steps), len(want))
		}
		for i, s := range want {
			got := g.Steps[i]
			if got.ID != s.ID || got.Target != s.Target || !slices.Equal(got.DependsOn, s.DependsOn) {
				t.Fatalf("gc step %d = %+v, want %s/%s/%v", i, got, s.ID, s.Target, s.DependsOn)
			}
			if got.DependsOn == nil {
				t.Fatalf("gc step %s: dependsOn must be [] not null", got.ID)
			}
		}
		plan := byKind["gc"].Steps[slices.IndexFunc(g.Steps, func(s run.StepDto) bool { return s.ID == gc.StepArtifactsPlan })]
		for _, pin := range []string{gc.StepPinsDeployments, gc.StepPinsDependencies, gc.StepPinsWorkspaces, gc.StepPinsProjects, gc.StepPinsRunnerImages, gc.StepPinsImagesInUse, gc.StepPinsAgentImages} {
			if !slices.Contains(plan.DependsOn, pin) {
				t.Fatalf("artifacts.plan does not wait on %s: %v", pin, plan.DependsOn)
			}
		}
	})

	t.Run("theListingCarriesTheScanAndSbomCheckProcessesAndWhichKindMayRunDry", func(t *testing.T) {
		var list []run.ProcessDto
		getJSON(t, env.URL+api+"/processes", admin, &list)
		for _, p := range list {
			switch p.Kind {
			case scan.Kind:
				ids := []string{}
				for _, s := range p.Steps {
					ids = append(ids, s.ID)
					if s.Target != "maintenance" {
						t.Fatalf("scan step %s target %s", s.ID, s.Target)
					}
				}
				if p.Name != "Manifest scan" || p.DryRunnable ||
					!slices.Equal(ids, []string{"internal.request", "internal.follow", "external.request", "external.follow"}) ||
					!slices.Equal(p.Steps[1].DependsOn, []string{"internal.request"}) ||
					len(p.Steps[2].DependsOn) != 0 ||
					!slices.Equal(p.Steps[3].DependsOn, []string{"external.request"}) {
					t.Fatalf("scan = %+v", p)
				}
			case sbomcheck.Kind:
				if p.Name != "SBOM check" || p.DryRunnable || len(p.Steps) != 1 || p.Steps[0].ID != "check" || p.Steps[0].Target != "maintenance" {
					t.Fatalf("sbom-check = %+v", p)
				}
			}
		}
	})

	t.Run("aDryRunOfAProcessWithoutOneIsRefusedWithA400AndStartsNothing", func(t *testing.T) {
		for _, kind := range []string{scan.Kind, sbomcheck.Kind} {
			resp := doReq(t, http.MethodPost, env.URL+api+"/processes/"+kind+"/runs", admin, `{"dryRun":true}`)
			ct := resp.Header.Get("Content-Type")
			if msg := message(t, resp); resp.StatusCode != http.StatusBadRequest || ct != "application/json" ||
				!strings.Contains(msg, "the "+kind+" process has no dry run") {
				t.Fatalf("%s: %d %s %q", kind, resp.StatusCode, ct, msg)
			}
			var runs []run.RunSummaryDto
			getJSON(t, env.URL+api+"/processes/"+kind+"/runs", admin, &runs)
			if len(runs) != 0 {
				t.Fatalf("%s: a refused dry run was recorded: %+v", kind, runs)
			}
		}
	})

	t.Run("aScanRunRequestsAndFollowsBothScans", func(t *testing.T) {
		env.Reset(t)
		const scanID = "00000000-0000-4000-8000-0000000000a1"
		env.Peers.Answer(scan.ScansPath, testkit.StatusAnswer(202, `{"id":"`+scanID+`"}`))
		env.Peers.Answer(scan.ScansPath+"/"+scanID, testkit.OkAnswer(`{"id":"`+scanID+`","scope":"INTERNAL","status":"SUCCEEDED","message":null}`))
		detail := awaitClosed(t, env, admin, startKind(t, env, admin, scan.Kind, false))
		if detail.Status != "SUCCEEDED" || detail.Kind != "scan" || detail.DryRun {
			t.Fatalf("run = %+v", detail)
		}
		for _, s := range detail.Steps {
			if s.Status != "SUCCEEDED" {
				t.Fatalf("step %s = %s", s.ID, s.Status)
			}
		}
		s0, s1, s2 := detail.Steps[0], detail.Steps[1], detail.Steps[2]
		if s0.Request.Method != "POST" || *s0.Request.Body != `{"scope":"INTERNAL"}` || *s0.HTTPStatus != 202 ||
			s1.Request.Method != "GET" || *s1.Summary != "INTERNAL scan SUCCEEDED" ||
			*s2.Request.Body != `{"scope":"EXTERNAL"}` {
			t.Fatalf("steps = %+v %+v %+v", s0, s1, s2)
		}
	})

	t.Run("anSbomCheckRunPostsTheCheckAndSummarisesTheReport", func(t *testing.T) {
		env.Reset(t)
		env.Peers.Answer(sbomcheck.RunsPath, testkit.StatusAnswer(202, `{"ranAt":"2026-11-24T02:15:00Z","filed":true,"entries":[],"warnings":[],"tickets":[]}`))
		detail := awaitClosed(t, env, admin, startKind(t, env, admin, sbomcheck.Kind, false))
		s := detail.Steps[0]
		if detail.Status != "SUCCEEDED" || detail.Kind != "sbom-check" || s.ID != "check" || s.Request.Method != "POST" ||
			s.Request.Body != nil || *s.Summary != "0 versions without a usable SBOM, 0 tickets open, 0 warnings" {
			t.Fatalf("run = %+v step = %+v", detail, s)
		}
	})

	t.Run("aRunIsAcceptedWithItsIdAndTheListingShowsItAfterwards", func(t *testing.T) {
		env.Reset(t)
		scriptHappyGc(env)
		id := startKind(t, env, admin, gc.Kind, false)
		if detail := awaitClosed(t, env, admin, id); detail.Status != "SUCCEEDED" {
			for _, s := range detail.Steps {
				if s.Status != "SUCCEEDED" {
					t.Logf("step %s %s %v", s.ID, s.Status, deref(s.Error))
				}
			}
			t.Fatalf("gc run = %s", detail.Status)
		}
		var runs []run.RunSummaryDto
		getJSON(t, env.URL+api+"/processes/gc/runs?limit=5", admin, &runs)
		i := slices.IndexFunc(runs, func(r run.RunSummaryDto) bool { return r.ID == id })
		if i < 0 {
			t.Fatalf("run %s not listed: %+v", id, runs)
		}
		r := runs[i]
		if r.Kind != "gc" || r.Trigger != "manual" || r.DryRun || r.Status != "SUCCEEDED" || r.FinishedAt == nil ||
			r.Summary == nil || !strings.Contains(*r.Summary, "usage.before SUCCEEDED") {
			t.Fatalf("listed = %+v", r)
		}
	})

	t.Run("theRunDetailCarriesEveryStepWithItsRequestAndTheAnswerItGot", func(t *testing.T) {
		env.Reset(t)
		scriptHappyGc(env)
		id := startKind(t, env, admin, gc.Kind, true)
		detail := awaitClosed(t, env, admin, id)
		if detail.Status != "SUCCEEDED" || detail.ID != id || detail.Kind != "gc" || !detail.DryRun || len(detail.Steps) != len(env.Gc.Steps()) {
			t.Fatalf("detail = %+v", detail)
		}
		first := detail.Steps[0]
		if first.ID != gc.StepUsageBefore || first.Status != "SUCCEEDED" || first.Request == nil ||
			first.Request.Method != "GET" || first.Request.Body != nil || first.Response == nil || first.Error != nil || first.Summary == nil {
			t.Fatalf("usage.before = %+v", first)
		}
		sweep := stepByID(detail.Steps, gc.StepArtifactsSweep)
		if sweep.Status != "SKIPPED" || deref(sweep.Error) != "dry run" || sweep.Request != nil {
			t.Fatalf("artifacts.sweep on a dry run = %+v", sweep)
		}
		branches := stepByID(detail.Steps, gc.StepBranchesSweep)
		if branches.Status != "SUCCEEDED" || branches.Request.Method != "POST" ||
			!strings.Contains(deref(branches.Request.Body), `"dryRun":true`) ||
			!strings.Contains(deref(branches.Summary), "removed 1 of 4 branches") {
			t.Fatalf("branches.sweep on a dry run = %+v", branches)
		}
		toggles := stepByID(detail.Steps, gc.StepTogglesRetirement)
		if toggles.Status != "SUCCEEDED" || toggles.Request.URL != "http://dev-qits-toggles:8080/toggles/api/retirement/runs?dryRun=true" {
			t.Fatalf("toggles.retirement on a dry run = %+v", toggles)
		}
	})

	t.Run("aBodylessReadKeepsTheRequestLineAndTheSizesAndDropsTheBodies", func(t *testing.T) {
		env.Reset(t)
		scriptHappyGc(env)
		id := startKind(t, env, admin, gc.Kind, true)
		full := awaitClosed(t, env, admin, id)
		var explicit, bare run.RunDetailDto
		getJSON(t, env.URL+api+"/runs/"+id+"?bodies=true", admin, &explicit)
		getJSON(t, env.URL+api+"/runs/"+id+"?bodies=false", admin, &bare)
		fullJSON, _ := json.Marshal(full.Steps)
		explicitJSON, _ := json.Marshal(explicit.Steps)
		if string(fullJSON) != string(explicitJSON) {
			t.Fatal("bodies=true is not the default spelled out")
		}
		fb := stepByID(full.Steps, gc.StepBranchesSweep)
		if fb.ResponseBytes == nil || int(*fb.ResponseBytes) != len(deref(fb.Response)) {
			t.Fatalf("responseBytes is not the stored text's size: %+v", fb)
		}
		if bare.ID != id || bare.Status != "SUCCEEDED" || len(bare.Steps) != len(full.Steps) {
			t.Fatalf("bare = %+v", bare)
		}
		for _, s := range bare.Steps {
			if s.Response != nil || (s.Request != nil && s.Request.Body != nil) {
				t.Fatalf("bodies=false kept a body on %s", s.ID)
			}
		}
		bb := stepByID(bare.Steps, gc.StepBranchesSweep)
		if bb.Request == nil || bb.Request.Method != "POST" ||
			bb.Request.URL != "http://dev-qits-workspaces-goservice:8080/workspaces/api/gc/branches" ||
			bb.ResponseBytes == nil || *bb.ResponseBytes != *fb.ResponseBytes || *bb.HTTPStatus != 200 ||
			!strings.Contains(deref(bb.Summary), "removed 1 of 4 branches") {
			t.Fatalf("branches.sweep without bodies = %+v", bb)
		}
		if s := stepByID(bare.Steps, gc.StepArtifactsSweep); s.Request != nil || s.ResponseBytes != nil {
			t.Fatalf("a step never made stored a size: %+v", s)
		}
		// An unparseable bodies flag is the default.
		var odd run.RunDetailDto
		getJSON(t, env.URL+api+"/runs/"+id+"?bodies=maybe", admin, &odd)
		if stepByID(odd.Steps, gc.StepBranchesSweep).Response == nil {
			t.Fatal("bodies=maybe dropped the bodies")
		}
	})

	t.Run("theStepDoorServesOneStepWholeAsTheRunReadDoes", func(t *testing.T) {
		env.Reset(t)
		scriptHappyGc(env)
		id := startKind(t, env, admin, gc.Kind, true)
		detail := awaitClosed(t, env, admin, id)
		var step run.RunStepDto
		if code := getJSON(t, env.URL+api+"/runs/"+id+"/steps/"+gc.StepBranchesSweep, admin, &step); code != http.StatusOK {
			t.Fatalf("step door = %d", code)
		}
		a, _ := json.Marshal(stepByID(detail.Steps, gc.StepBranchesSweep))
		b, _ := json.Marshal(step)
		if string(a) != string(b) || step.Response == nil || step.ResponseBytes == nil {
			t.Fatalf("step door %s != run read %s", b, a)
		}
		// The run read with ?step= answers the same bytes, whatever bodies says.
		door := body(t, doReq(t, http.MethodGet, env.URL+api+"/runs/"+id+"/steps/"+gc.StepBranchesSweep, admin, ""))
		for _, query := range []string{"?step=", "?bodies=false&step="} {
			resp := doReq(t, http.MethodGet, env.URL+api+"/runs/"+id+query+gc.StepBranchesSweep, admin, "")
			if got := body(t, resp); resp.StatusCode != http.StatusOK || got != door {
				t.Fatalf("%s: %d %s, want %s", query, resp.StatusCode, got, door)
			}
		}
	})

	t.Run("theStepDoorIs404ForAnUnknownRunAndForAStepTheRunDoesNotHold", func(t *testing.T) {
		env.Reset(t)
		id, err := env.Store.Open(context.Background(), gc.Kind, process.TriggerManual, true, env.Gc.Steps(), time.Now().UTC())
		if err != nil {
			t.Fatal(err)
		}
		cases := []struct{ path, want string }{
			{"/runs/00000000-0000-4000-8000-000000000123/steps/artifacts.plan", "no run"},
			{"/runs/not-a-uuid/steps/artifacts.plan", "no run 'not-a-uuid'"},
			{"/runs/" + id + "/steps/no.such-step", "has no step 'no.such-step'"},
			{"/runs/00000000-0000-4000-8000-000000000123?step=artifacts.plan", "no run"},
			{"/runs/" + id + "?step=no.such-step", "has no step 'no.such-step'"},
			{"/runs/" + id + "?step=", "has no step ''"},
		}
		for _, tc := range cases {
			resp := doReq(t, http.MethodGet, env.URL+api+tc.path, admin, "")
			if msg := message(t, resp); resp.StatusCode != http.StatusNotFound || !strings.Contains(msg, tc.want) {
				t.Errorf("%s: %d %q", tc.path, resp.StatusCode, msg)
			}
		}
		dropRuns(t, env)
	})

	t.Run("aSecondRunIsRefusedWithA409WhileOneIsActive", func(t *testing.T) {
		env.Reset(t)
		active, err := env.Store.Open(context.Background(), gc.Kind, process.TriggerManual, false, env.Gc.Steps(), time.Now().UTC())
		if err != nil {
			t.Fatal(err)
		}
		resp := doReq(t, http.MethodPost, env.URL+api+"/processes/gc/runs", admin, `{"dryRun":false}`)
		if msg := message(t, resp); resp.StatusCode != http.StatusConflict || !strings.Contains(msg, "already active") || !strings.Contains(msg, active) {
			t.Errorf("second run: %d %q", resp.StatusCode, msg)
		}
		dropRuns(t, env)
	})

	t.Run("anUnknownKindIs404OnEveryRouteThatTakesOne", func(t *testing.T) {
		resp := doReq(t, http.MethodGet, env.URL+api+"/processes/no-such/runs", admin, "")
		if msg := message(t, resp); resp.StatusCode != http.StatusNotFound || !strings.Contains(msg, "no technical process") {
			t.Fatalf("list: %d %q", resp.StatusCode, msg)
		}
		resp = doReq(t, http.MethodPost, env.URL+api+"/processes/no-such/runs", admin, `{"dryRun":true}`)
		if msg := message(t, resp); resp.StatusCode != http.StatusNotFound || !strings.Contains(msg, "no technical process") {
			t.Fatalf("start: %d %q", resp.StatusCode, msg)
		}
	})

	t.Run("anUnknownRunIs404AndSoIsAnIdThatIsNotAUuid", func(t *testing.T) {
		resp := doReq(t, http.MethodGet, env.URL+api+"/runs/00000000-0000-4000-8000-000000000321", admin, "")
		if msg := message(t, resp); resp.StatusCode != http.StatusNotFound || !strings.Contains(msg, "no run") {
			t.Fatalf("unknown: %d %q", resp.StatusCode, msg)
		}
		resp = doReq(t, http.MethodGet, env.URL+api+"/runs/not-a-uuid", admin, "")
		resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("not a uuid: %d", resp.StatusCode)
		}
	})

	t.Run("aRunRecordedBeforeTheConfigurationEntrySweepWasRemovedStillReadsBack", func(t *testing.T) {
		env.Reset(t)
		ctx := context.Background()
		const runID = "0c4b1b7e-3a52-4e0a-9f6e-6d2f8f3b9a10"
		at := time.Date(2026, 10, 1, 3, 0, 0, 0, time.UTC)
		if _, err := env.Pool.Exec(ctx, `INSERT INTO op_run (id, kind, trigger, dry_run, status, started_at, finished_at, summary)
			VALUES ($1, 'gc', 'SCHEDULED', false, 'SUCCEEDED', $2, $3, 'configuration.entries ok')`, runID, at, at.Add(time.Minute)); err != nil {
			t.Fatal(err)
		}
		if _, err := env.Pool.Exec(ctx, `INSERT INTO op_step (id, run_id, seq, step_id, name, target, depends_on, status, started_at, finished_at,
			http_status, request_method, request_url, summary)
			VALUES ('7a1b2c3d-0000-4000-8000-000000000001', $1, 14, 'configuration.entries', 'Retired configuration entries', 'configuration',
			'pins.deployments,pins.ci,pins.dependencies,pins.workspaces,pins.projects', 'SUCCEEDED', $2, $3, 200, 'POST',
			'http://dev-qits-configuration:8080/configuration/api/gc/entries', 'removed 0 of 0 entries')`, runID, at, at.Add(time.Second)); err != nil {
			t.Fatal(err)
		}
		var detail run.RunDetailDto
		if code := getJSON(t, env.URL+api+"/runs/"+runID, admin, &detail); code != http.StatusOK {
			t.Fatalf("status %d", code)
		}
		if len(detail.Steps) != 1 {
			t.Fatalf("steps = %+v", detail.Steps)
		}
		s := detail.Steps[0]
		if s.ID != "configuration.entries" || s.Target != "configuration" || len(s.DependsOn) != 5 || s.Status != "SUCCEEDED" ||
			deref(s.Summary) != "removed 0 of 0 entries" {
			t.Fatalf("retired step = %+v", s)
		}
	})
}

// TestJavaPackagedSurface ports the surface claims of PackagedSurfaceIT that hold without a
// packaged artifact: the routes live under the segment, a mistyped path is a bare 404, and the
// probes and the API document are where the deployment and the clients look for them.
func TestJavaPackagedSurface(t *testing.T) {
	env := testkit.Start(t)
	admin := env.Idp.Mint(t, "operator", "qits:admin")
	cases := []struct {
		name, path, token string
		want              int
	}{
		{"the machine routes are under the segment", "/orchestrator/api/processes", admin, 200},
		{"there is no unprefixed form", "/api/processes", admin, 404},
		{"a mistyped machine path", "/orchestrator/api/nope", admin, 404},
		{"a mistyped non-application path", "/orchestrator/q/nope", "", 404},
		{"the bare segment", "/orchestrator", "", 404},
		{"the old client address", "/orchestrator/", "", 404},
		{"readiness", "/orchestrator/q/health/ready", "", 200},
		{"started", "/orchestrator/q/health/started", "", 200},
		{"the api document", "/orchestrator/q/openapi", "", 200},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp := doReq(t, http.MethodGet, env.URL+tc.path, tc.token, "")
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode != tc.want {
				t.Fatalf("GET %s = %d, want %d", tc.path, resp.StatusCode, tc.want)
			}
			if tc.want == 404 && strings.Contains(string(body), `"steps"`) {
				t.Fatalf("a mistyped path answered with data: %s", body)
			}
		})
	}
	var health struct{ Status string }
	if code := getJSON(t, env.URL+"/orchestrator/q/health/ready", "", &health); code != 200 || health.Status != "UP" {
		t.Fatalf("readiness = %d %q", code, health.Status)
	}
}

// TestJavaOpenApiSchemaExport ports OpenApiSchemaExportTest: the served document is the checked-in
// docs/openapi.yml.
func TestJavaOpenApiSchemaExport(t *testing.T) {
	env := testkit.Start(t)
	resp := doReq(t, http.MethodGet, env.URL+"/orchestrator/q/openapi", "", "")
	served, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d", resp.StatusCode)
	}
	onDisk, err := os.ReadFile("../../docs/openapi.yml")
	if err != nil {
		t.Fatal(err)
	}
	if string(onDisk) != string(docs.OpenAPI) {
		t.Fatal("the embedded document is not docs/openapi.yml")
	}
	for _, op := range []string{"/orchestrator/api/processes", "/orchestrator/api/runs/{id}", "/orchestrator/api/artifacts/repositories"} {
		if !strings.Contains(string(served), op) {
			t.Fatalf("served document lacks %s", op)
		}
	}
}

// TestStoreFailureIsA500WithoutDetail maps a store error on every read door to a bare 500.
func TestStoreFailureIsA500WithoutDetail(t *testing.T) {
	env := testkit.Start(t)
	admin := env.Idp.Mint(t, "operator", "qits:admin")
	env.Pool.Close()
	for _, path := range []string{
		"/processes/gc/runs",
		"/runs/00000000-0000-4000-8000-000000000001",
		"/runs/00000000-0000-4000-8000-000000000001/steps/usage.before",
	} {
		resp := doReq(t, http.MethodGet, env.URL+api+path, admin, "")
		if msg := message(t, resp); resp.StatusCode != http.StatusInternalServerError || msg != "internal server error" {
			t.Fatalf("%s: %d %q", path, resp.StatusCode, msg)
		}
	}
	resp := doReq(t, http.MethodPost, env.URL+api+"/processes/gc/runs", admin, `{"dryRun":true}`)
	if msg := message(t, resp); resp.StatusCode != http.StatusInternalServerError || msg != "internal server error" {
		t.Fatalf("start: %d %q", resp.StatusCode, msg)
	}
}

// dropRuns removes the RUNNING rows a test opened by hand, which no executor will ever close.
func dropRuns(t *testing.T, env *testkit.Env) {
	t.Helper()
	if _, err := env.Pool.Exec(context.Background(), "TRUNCATE TABLE op_step, op_run"); err != nil {
		t.Fatal(err)
	}
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}
