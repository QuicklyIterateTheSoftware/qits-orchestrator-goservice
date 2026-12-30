package server_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/gc"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/run"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/testkit"
	"qits.wohlben.eu/qits-orchestrator-goservice/migrations"
)

func TestMain(m *testing.M) { testkit.Main(m) }

func doReq(t *testing.T, method, url, token, body string) *http.Response {
	t.Helper()
	var rBody *bytes.Buffer
	if body != "" {
		rBody = bytes.NewBufferString(body)
	} else {
		rBody = bytes.NewBuffer(nil)
	}
	req, err := http.NewRequest(method, url, rBody)
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func TestStartRolesAndValidation(t *testing.T) {
	env := testkit.Start(t)
	agentTok := env.Idp.Mint(t, "agent-1", "qits:agent")
	adminTok := env.Idp.Mint(t, "admin-1", "qits:admin")

	// Agent may not start scan (403)
	resp := doReq(t, http.MethodPost, env.URL+"/orchestrator/api/processes/scan/runs", agentTok, `{"dryRun":false}`)
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("agent start scan status = %d, want 403", resp.StatusCode)
	}

	// Admin dryRun on scan is 400
	resp = doReq(t, http.MethodPost, env.URL+"/orchestrator/api/processes/scan/runs", adminTok, `{"dryRun":true}`)
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("dryRun scan status = %d, want 400", resp.StatusCode)
	}

	// Unknown process is 404
	resp = doReq(t, http.MethodPost, env.URL+"/orchestrator/api/processes/nope/runs", adminTok, `{"dryRun":false}`)
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("unknown process status = %d, want 404", resp.StatusCode)
	}

	// Bad UUID on GET /runs/{id} is 404
	resp = doReq(t, http.MethodGet, env.URL+"/orchestrator/api/runs/not-a-uuid", adminTok, "")
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("bad uuid status = %d, want 404", resp.StatusCode)
	}
}

func TestGcFailClosedAndPolicySkipAndBodiesToggle(t *testing.T) {
	env := testkit.Start(t)
	adminTok := env.Idp.Mint(t, "admin-1", "qits:admin")

	// Fail pins.deployments -> every deleter skipped with origin "pins.deployments"
	env.Peers.Answer("/system/api/targets", testkit.OkAnswer(`[{"id":"t-1","name":"localhost","connected":true,"hostCleanup":"NODE"}]`))
	env.Peers.Answer("/system/api/targets/t-1/docker/disk-usage", testkit.OkAnswer(`{"types":[{"Type":"Images","TotalCount":"3","Active":"1","Size":"2.1GB","Reclaimable":"1.4GB (66%)"}]}`))
	env.Peers.Answer("/artifacts/api/store/summary", testkit.OkAnswer(`{"diskTotalBytes":10,"ociUnionBytes":8,"docsBytes":1,"sbomBytes":1}`))
	env.Peers.Answer("/deployments/api/pins", testkit.StatusAnswer(500, `{"message":"boom"}`))
	env.Peers.Answer("/maintenance/api/pins", testkit.OkAnswer(`{"repositories":[],"pins":[]}`))
	env.Peers.Answer("/workspaces/api/pins", testkit.OkAnswer(`{"pins":[]}`))
	env.Peers.Answer("/projects/api/pins", testkit.OkAnswer(`{"pins":[]}`))
	env.Peers.Answer("/system/api/pins", testkit.OkAnswer(`{"pins":[]}`))
	env.Peers.Answer("/system/api/pins/images-in-use", testkit.OkAnswer(`{"pins":[],"targets":[]}`))
	env.Peers.AnswerNodes(testkit.ANode("laptop"))
	env.Peers.Answer("/nodes/api/pins/images", testkit.OkAnswer(`{"pins":[]}`))
	env.Peers.Answer("/maintenance/api/pins/images", testkit.OkAnswer(`[{"name":"alpine","version":"3"}]`))
	env.Peers.Answer("/githost/api/repository-records", testkit.OkAnswer(`{"repositories":[]}`))
	env.Peers.Answer("/deployments/api/claims/idp-clients", testkit.OkAnswer(`{"claims":[]}`))
	env.Peers.Answer("/artifacts/api/mirror/gc/sweep", testkit.OkAnswer(`{"dryRun":false,"pins":{"supplied":true,"images":1},"types":[],"blobs":{"unlinked":0,"reclaimedBytes":0}}`))
	env.Peers.Answer("/toggles/api/retirement/runs", testkit.OkAnswer(`{"dryRun":false,"used":[],"filed":[],"kept":[],"dropped":[],"failed":[]}`))

	resp := doReq(t, http.MethodPost, env.URL+"/orchestrator/api/processes/gc/runs", adminTok, `{"dryRun":false}`)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("start gc status = %d", resp.StatusCode)
	}
	var started struct {
		ID string `json:"id"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&started); err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()

	env.AwaitNoActiveRun(t)

	// bodies=false drops response text but keeps responseBytes
	resp = doReq(t, http.MethodGet, env.URL+"/orchestrator/api/runs/"+started.ID+"?bodies=false", adminTok, "")
	var detail run.RunDetailDto
	if err := json.NewDecoder(resp.Body).Decode(&detail); err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if detail.Status != string(process.StatusFailed) {
		t.Fatalf("expected FAILED run, got %s", detail.Status)
	}
	byID := map[string]run.RunStepDto{}
	for _, s := range detail.Steps {
		byID[s.ID] = s
	}
	if byID[gc.StepArtifactsSweep].Status != string(process.StatusSkipped) ||
		byID[gc.StepArtifactsSweep].Error == nil ||
		*byID[gc.StepArtifactsSweep].Error != "skipped: pins.deployments failed" {
		t.Fatalf("expected artifacts.sweep skipped with origin pins.deployments, got %+v", byID[gc.StepArtifactsSweep])
	}
	if byID[gc.StepUsageBefore].Response != nil || byID[gc.StepUsageBefore].ResponseBytes == nil || *byID[gc.StepUsageBefore].ResponseBytes == 0 {
		t.Fatalf("expected bodies=false to omit response but keep responseBytes: %+v", byID[gc.StepUsageBefore])
	}

	// Single step endpoint returns full body
	resp = doReq(t, http.MethodGet, env.URL+"/orchestrator/api/runs/"+started.ID+"/steps/usage.before", adminTok, "")
	var stepDto run.RunStepDto
	if err := json.NewDecoder(resp.Body).Decode(&stepDto); err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if stepDto.Response == nil || *stepDto.Response == "" {
		t.Fatalf("expected step body, got nil")
	}
}

func TestArtifactsCleanupBadGatewayOnPeerAuthRefusal(t *testing.T) {
	env := testkit.Start(t)
	adminTok := env.Idp.Mint(t, "admin-1", "qits:admin")
	env.Peers.Answer("/deployments/api/pins", testkit.OkAnswer(`{"pins":[]}`))
	env.Peers.Answer("/maintenance/api/pins", testkit.OkAnswer(`{"repositories":[],"pins":[]}`))
	env.Peers.Answer("/workspaces/api/pins", testkit.OkAnswer(`{"pins":[]}`))
	env.Peers.Answer("/projects/api/pins", testkit.OkAnswer(`{"pins":[]}`))
	env.Peers.Answer("/system/api/pins", testkit.OkAnswer(`{"pins":[]}`))
	env.Peers.Answer("/system/api/pins/images-in-use", testkit.OkAnswer(`{"pins":[],"targets":[]}`))
	env.Peers.AnswerNodes(testkit.ANode("laptop"))
	env.Peers.Answer("/nodes/api/pins/images", testkit.OkAnswer(`{"pins":[]}`))
	env.Peers.Answer("/artifacts/api/gc/repositories", testkit.StatusAnswer(401, `{"message":"unauthorized"}`))

	resp := doReq(t, http.MethodGet, env.URL+"/orchestrator/api/artifacts/repositories", adminTok, "")
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadGateway {
		t.Fatalf("expected 502 on peer 401, got %d", resp.StatusCode)
	}
}

func TestStaleRunAbandonmentAndAdoptV1Idempotency(t *testing.T) {
	env := testkit.Start(t)
	ctx := context.Background()

	// Seed a stale RUNNING run 4 hours old (past PT3H abandon-after)
	staleTime := time.Now().UTC().Add(-4 * time.Hour)
	staleID, err := env.Store.Open(ctx, gc.Kind, process.TriggerManual, true, env.Gc.Steps(), staleTime)
	if err != nil {
		t.Fatal(err)
	}
	// Opening a new run abandons the stale one instead of returning 409
	freshID, err := env.Store.Open(ctx, gc.Kind, process.TriggerManual, true, env.Gc.Steps(), time.Now().UTC())
	if err != nil {
		t.Fatalf("expected stale run to be abandoned, got: %v", err)
	}
	if freshID == staleID {
		t.Fatalf("expected new run id")
	}
	staleRow, err := env.Store.GetRun(ctx, staleID)
	if err != nil || staleRow == nil || staleRow.Status != string(process.StatusFailed) || staleRow.FinishedAt != nil {
		t.Fatalf("unexpected stale row after abandon: %+v, err=%v", staleRow, err)
	}

	// Verify AdoptV1 + Apply is idempotent on an already-migrated schema
	if _, err := migrations.Apply(ctx, env.Pool); err != nil {
		t.Fatalf("re-applying migrations failed: %v", err)
	}
}

func TestServerNotFoundBadRequestHealthOpenAPIAndPassThroughErrors(t *testing.T) {
	env := testkit.Start(t)
	adminTok := env.Idp.Mint(t, "admin-1", "qits:admin")

	// Health & OpenAPI endpoints respond 200 without auth.
	for _, path := range []string{"/orchestrator/q/health/live", "/orchestrator/q/health/ready", "/orchestrator/q/openapi"} {
		resp := doReq(t, http.MethodGet, env.URL+path, "", "")
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s = %d, want 200", path, resp.StatusCode)
		}
	}

	// Unknown kind on listProcessRuns -> 404.
	resp := doReq(t, http.MethodGet, env.URL+"/orchestrator/api/processes/unknown/runs", adminTok, "")
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("unknown kind listProcessRuns = %d, want 404", resp.StatusCode)
	}

	// Non-existent UUID on getProcessRun and getProcessRunStep -> 404.
	missingID := "00000000-0000-4000-8000-000000000099"
	resp = doReq(t, http.MethodGet, env.URL+"/orchestrator/api/runs/"+missingID, adminTok, "")
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("missing run = %d, want 404", resp.StatusCode)
	}
	resp = doReq(t, http.MethodGet, env.URL+"/orchestrator/api/runs/"+missingID+"/steps/usage.before", adminTok, "")
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("missing run step = %d, want 404", resp.StatusCode)
	}

	// Existing run with unknown step -> 404.
	runID, err := env.Store.Open(context.Background(), gc.Kind, process.TriggerManual, true, env.Gc.Steps(), time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	resp = doReq(t, http.MethodGet, env.URL+"/orchestrator/api/runs/"+runID+"/steps/no.such.step", adminTok, "")
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("unknown step on existing run = %d, want 404", resp.StatusCode)
	}

	// Limit clamping on listProcessRuns (limit=0 and limit=9999).
	for _, q := range []string{"?limit=0", "?limit=9999", "?limit=notanint"} {
		resp = doReq(t, http.MethodGet, env.URL+"/orchestrator/api/processes/gc/runs"+q, adminTok, "")
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("listProcessRuns%s = %d, want 200", q, resp.StatusCode)
		}
	}

	// Malformed JSON body on startProcessRun -> 400.
	resp = doReq(t, http.MethodPost, env.URL+"/orchestrator/api/processes/gc/runs", adminTok, `{bad-json`)
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("malformed json start = %d, want 400", resp.StatusCode)
	}

	// Pin source failure on /artifacts/repositories -> 502.
	env.Peers.Answer("/deployments/api/pins", testkit.StatusAnswer(503, `{"message":"unavailable"}`))
	resp = doReq(t, http.MethodGet, env.URL+"/orchestrator/api/artifacts/repositories", adminTok, "")
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadGateway {
		t.Fatalf("pin source failure on /artifacts/repositories = %d, want 502", resp.StatusCode)
	}
}
