package gc_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/peer"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/gc"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/testkit"
)

const (
	threeTargets = `[` +
		`{"id":"t-edge","name":"edge","connected":false,"hostCleanup":"OWN"},` +
		`{"id":"t-lab","name":"lab","connected":true,"hostCleanup":"OWN"},` +
		`{"id":"t-local","name":"localhost","connected":true,"hostCleanup":"NODE"}]`
	labImages   = `{"dryRun":false,"examined":3,"bytesReclaimed":187000000,"removed":[{"id":"sha256:1","tags":[],"sizeBytes":187000000,"reason":"DANGLING"}],"kept":[{"id":"sha256:2","reason":"IN_USE"},{"id":"sha256:3","reason":"OUT_OF_SCOPE"}],"failed":[],"scope":"OWN","targetId":"t-lab"}`
	localImages = `{"dryRun":false,"examined":4,"bytesReclaimed":2000,"removed":[{"id":"sha256:4","sizeBytes":2000,"reason":"UNPINNED"}],"kept":[{"id":"sha256:5","reason":"PINNED"},{"id":"sha256:6","reason":"PINNED"},{"id":"sha256:7","reason":"YOUNG"}],"failed":[],"scope":"NODE","targetId":"t-local"}`
	diskUsage   = `{"types":[{"Type":"Images","TotalCount":"3","Active":"1","Size":"2.1GB","Reclaimable":"1.4GB (66%)"},{"Type":"Containers","TotalCount":"1","Active":"1","Size":"12kB","Reclaimable":"0B (0%)"},{"Type":"Local Volumes","TotalCount":"1","Active":"1","Size":"48MB","Reclaimable":"0B (0%)"},{"Type":"Build Cache","TotalCount":"0","Active":"0","Size":"0B","Reclaimable":"0B"}]}`
)

func gcStep(t *testing.T, proc *gc.Process, id string) process.StepDefinition {
	t.Helper()
	for _, s := range proc.Steps() {
		if s.ID == id {
			return s
		}
	}
	t.Fatalf("no gc step %q", id)
	return process.StepDefinition{}
}

func deploymentPins(rc *process.RunContext) {
	raw := json.RawMessage(`{"pins":[{"applicationName":"qits-ci","shas":["2026.1001.120000","2026.930.1"]},{"applicationName":"qits-idp","shas":["2026.1002.1"]}]}`)
	s := string(raw)
	rc.Record(gc.StepPinsDeployments, raw, &s)
}

func hostAnswer(t *testing.T, res process.StepResult) gc.HostAnswer {
	t.Helper()
	if res.Answer == nil {
		t.Fatalf("no answer recorded: %+v", res)
	}
	var doc gc.HostAnswer
	if err := json.Unmarshal(res.Answer.RawJSON, &doc); err != nil {
		t.Fatalf("answer is no HostAnswer: %v", err)
	}
	return doc
}

func TestHostStepsTargetQitsSystem(t *testing.T) {
	proc := gc.New(config.ShippedDefaults("").Gc)
	for _, id := range []string{gc.StepUsageBefore, gc.StepContainersImages, gc.StepContainersVolumes, gc.StepContainersBuildCache, gc.StepUsageAfter} {
		if got := gcStep(t, proc, id).Target; got != peer.TargetSystem {
			t.Errorf("%s targets %q, want %q", id, got, peer.TargetSystem)
		}
	}
}

func TestImagesAsksEveryConnectedTargetWithTheSamePins(t *testing.T) {
	peers := testkit.NewFakePeers()
	peers.Answer(gc.TargetsPath, testkit.OkAnswer(threeTargets))
	peers.Answer("/system/api/targets/t-lab/docker/gc/images", testkit.OkAnswer(labImages))
	peers.Answer("/system/api/targets/t-local/docker/gc/images", testkit.OkAnswer(localImages))
	proc := gc.New(config.ShippedDefaults("").Gc)
	rc := process.NewRunContext("run-1", false, peers)
	deploymentPins(rc)

	res := gcStep(t, proc, gc.StepContainersImages).Body(context.Background(), rc)
	if res.Status != process.StatusSucceeded {
		t.Fatalf("status = %s, err = %v", res.Status, res.Error)
	}
	if peers.CallsTo("/system/api/targets/t-edge/docker/gc/images") != 0 {
		t.Fatal("a disconnected target must not be asked")
	}
	want := `{"dryRun":false,"minAge":"PT6H","keep":["qits/qits-ci:2026.1001.120000","qits/qits-ci:2026.930.1","qits/qits-idp:2026.1002.1"],"keepPrefixes":["qits/build-images/","qits/graalvmce-musl-builder"]}`
	for _, id := range []string{"t-lab", "t-local"} {
		call, ok := peers.LastCall("/system/api/targets/" + id + "/docker/gc/images")
		if !ok || call.Method != "POST" || call.Body == nil {
			t.Fatalf("%s was not asked: %+v", id, call)
		}
		if *call.Body != want {
			t.Errorf("%s body = %s\nwant %s", id, *call.Body, want)
		}
	}
	if res.Call == nil || res.Call.URL != "http://dev-qits-system:8080/system/api/targets/{id}/docker/gc/images" || res.Call.Body == nil || *res.Call.Body != want {
		t.Fatalf("recorded call = %+v", res.Call)
	}
	if res.Answer.HTTPStatus == nil || *res.Answer.HTTPStatus != 200 {
		t.Fatalf("recorded status = %v", res.Answer.HTTPStatus)
	}

	doc := hostAnswer(t, res)
	if len(doc.Targets) != 3 {
		t.Fatalf("targets = %+v", doc.Targets)
	}
	statuses := []string{doc.Targets[0].Status, doc.Targets[1].Status, doc.Targets[2].Status}
	if strings.Join(statuses, ",") != "DISCONNECTED,ANSWERED,ANSWERED" {
		t.Fatalf("statuses = %v", statuses)
	}
	if doc.Targets[1].Name != "lab" || doc.Targets[1].ID != "t-lab" || len(doc.Targets[1].Report) == 0 {
		t.Fatalf("lab outcome = %+v", doc.Targets[1])
	}

	wantSummary := "2 of 3 targets answered — " +
		"edge (OWN): disconnected, not asked; " +
		"lab (OWN): 1 images removed (DANGLING 1), 187.0 MB reclaimed, 2 kept (IN_USE 1, OUT_OF_SCOPE 1); " +
		"localhost (NODE): 1 images removed (UNPINNED 1), 2.0 kB reclaimed, 3 kept (PINNED 2, YOUNG 1)"
	if res.Summary == nil || *res.Summary != wantSummary {
		t.Fatalf("summary = %v\nwant      %s", deref(res.Summary), wantSummary)
	}
}

func TestOneOfflineOrFailingTargetDoesNotFailTheStep(t *testing.T) {
	peers := testkit.NewFakePeers()
	peers.Answer(gc.TargetsPath, testkit.OkAnswer(threeTargets))
	// lab went offline between the list and the call: 409 TARGET_OFFLINE.
	peers.Answer("/system/api/targets/t-lab/docker/gc/volumes", testkit.StatusAnswer(409, `{"code":"TARGET_OFFLINE","message":"the runner on lab is not connected"}`))
	peers.Answer("/system/api/targets/t-local/docker/gc/volumes", testkit.OkAnswer(`{"dryRun":true,"examined":5,"removedByReason":{"ANONYMOUS":2},"keptByReason":{"IN_USE":3},"removed":[{},{}],"kept":[{},{},{}],"failed":[],"scope":"NODE","targetId":"t-local"}`))
	proc := gc.New(config.ShippedDefaults("").Gc)
	rc := process.NewRunContext("run-1", true, peers)

	res := gcStep(t, proc, gc.StepContainersVolumes).Body(context.Background(), rc)
	if res.Status != process.StatusSucceeded {
		t.Fatalf("status = %s, err = %v", res.Status, deref(res.Error))
	}
	call, _ := peers.LastCall("/system/api/targets/t-local/docker/gc/volumes")
	if call.Body == nil || *call.Body != `{"dryRun":true,"minAge":"PT24H"}` {
		t.Fatalf("volumes body = %v", call.Body)
	}
	doc := hostAnswer(t, res)
	lab := doc.Targets[1]
	if lab.Status != gc.HostFailed || lab.HTTPStatus == nil || *lab.HTTPStatus != 409 || lab.Error == nil {
		t.Fatalf("lab outcome = %+v", lab)
	}
	wantSummary := "1 of 3 targets answered — " +
		"edge (OWN): disconnected, not asked; " +
		"lab (OWN): failed — answered 409: TARGET_OFFLINE the runner on lab is not connected; " +
		"localhost (NODE): 2 volumes removed (ANONYMOUS 2), 3 kept (IN_USE 3) of 5 examined"
	if res.Summary == nil || *res.Summary != wantSummary {
		t.Fatalf("summary = %v\nwant      %s", deref(res.Summary), wantSummary)
	}
}

func TestEveryTargetFailedFailsTheStep(t *testing.T) {
	peers := testkit.NewFakePeers()
	peers.Answer(gc.TargetsPath, testkit.OkAnswer(threeTargets))
	peers.Answer("/system/api/targets/t-lab/docker/gc/build-cache", testkit.StatusAnswer(502, `{"code":"DOCKER_FAILED","message":"docker builder prune: exit 1"}`))
	peers.Answer("/system/api/targets/t-local/docker/gc/build-cache", testkit.ScriptedAnswer{Error: "http://dev-qits-system:8080/system/api/targets/t-local/docker/gc/build-cache could not be called: timeout"})
	proc := gc.New(config.ShippedDefaults("").Gc)
	rc := process.NewRunContext("run-1", false, peers)

	res := gcStep(t, proc, gc.StepContainersBuildCache).Body(context.Background(), rc)
	if res.Status != process.StatusFailed {
		t.Fatalf("status = %s", res.Status)
	}
	call, _ := peers.LastCall("/system/api/targets/t-lab/docker/gc/build-cache")
	if call.Body == nil || *call.Body != `{"dryRun":false,"keepStorageBytes":10737418240,"builderKeepStorageBytes":1073741824}` {
		t.Fatalf("build-cache body = %v", call.Body)
	}
	if res.Error == nil || !strings.HasPrefix(*res.Error, "no target answered: 0 of 3 targets answered") ||
		!strings.Contains(*res.Error, "lab (OWN): failed — answered 502: DOCKER_FAILED docker builder prune: exit 1") ||
		!strings.Contains(*res.Error, "localhost (NODE): failed — http://dev-qits-system:8080/system/api/targets/t-local/docker/gc/build-cache could not be called: timeout") {
		t.Fatalf("error = %v", deref(res.Error))
	}
	if res.Answer == nil || res.Answer.HTTPStatus != nil || len(hostAnswer(t, res).Targets) != 3 {
		t.Fatalf("a failed fan-out still records every target and no status: %+v", res.Answer)
	}
}

func TestNoConnectedTargetOrNoListFailsTheStep(t *testing.T) {
	proc := gc.New(config.ShippedDefaults("").Gc)

	none := testkit.NewFakePeers()
	none.Answer(gc.TargetsPath, testkit.OkAnswer(`[{"id":"t-edge","name":"edge","connected":false,"hostCleanup":"OWN"}]`))
	res := gcStep(t, proc, gc.StepUsageBefore).Body(context.Background(), process.NewRunContext("run-1", false, none))
	if res.Status != process.StatusFailed || res.Error == nil || *res.Error != "no target answered: no target connected of 1 — edge (OWN): disconnected, not asked" {
		t.Fatalf("no connected target: %s %v", res.Status, deref(res.Error))
	}

	empty := testkit.NewFakePeers()
	empty.Answer(gc.TargetsPath, testkit.OkAnswer(`[]`))
	res = gcStep(t, proc, gc.StepUsageAfter).Body(context.Background(), process.NewRunContext("run-1", false, empty))
	if res.Status != process.StatusFailed || res.Error == nil || *res.Error != "no target answered: no target is declared" {
		t.Fatalf("no target: %s %v", res.Status, deref(res.Error))
	}

	down := testkit.NewFakePeers()
	down.Answer(gc.TargetsPath, testkit.StatusAnswer(403, `{"message":"forbidden"}`))
	res = gcStep(t, proc, gc.StepUsageBefore).Body(context.Background(), process.NewRunContext("run-1", false, down))
	if res.Status != process.StatusFailed || res.Error == nil ||
		*res.Error != "the target list could not be read: http://dev-qits-system:8080/system/api/targets answered 403" {
		t.Fatalf("list refused: %s %v", res.Status, deref(res.Error))
	}
	if res.Call == nil || res.Call.URL != "http://dev-qits-system:8080/system/api/targets" {
		t.Fatalf("a failed list records the list call: %+v", res.Call)
	}

	junk := testkit.NewFakePeers()
	junk.Answer(gc.TargetsPath, testkit.OkAnswer(`{"targets":[]}`))
	res = gcStep(t, proc, gc.StepUsageBefore).Body(context.Background(), process.NewRunContext("run-1", false, junk))
	if res.Status != process.StatusFailed || res.Error == nil || !strings.HasSuffix(*res.Error, "answered 200 with no target list") {
		t.Fatalf("no list: %s %v", res.Status, deref(res.Error))
	}
}

func TestDiskUsageAsksEveryConnectedTarget(t *testing.T) {
	peers := testkit.NewFakePeers()
	peers.Answer(gc.TargetsPath, testkit.OkAnswer(threeTargets))
	peers.Answer("/system/api/targets/t-lab/docker/disk-usage", testkit.OkAnswer(diskUsage))
	peers.Answer("/system/api/targets/t-local/docker/disk-usage", testkit.OkAnswer(`not json`))
	proc := gc.New(config.ShippedDefaults("").Gc)

	res := gcStep(t, proc, gc.StepUsageBefore).Body(context.Background(), process.NewRunContext("run-1", false, peers))
	if res.Status != process.StatusSucceeded {
		t.Fatalf("status = %s, err = %v", res.Status, deref(res.Error))
	}
	if res.Call == nil || res.Call.Method != "GET" || res.Call.Body != nil {
		t.Fatalf("recorded call = %+v", res.Call)
	}
	wantSummary := "1 of 3 targets answered — " +
		"edge (OWN): disconnected, not asked; " +
		"lab (OWN): images 2.1GB (1.4GB reclaimable), containers 12kB, volumes 48MB, build cache 0B; " +
		"localhost (NODE): failed — answered 200 with no JSON report"
	if res.Summary == nil || *res.Summary != wantSummary {
		t.Fatalf("summary = %v\nwant      %s", deref(res.Summary), wantSummary)
	}
}

func TestHostSummaryEdgeCases(t *testing.T) {
	if s := gc.DiskUsage(json.RawMessage(`{"types":[]}`)); s != "no usage figures in the answer" {
		t.Errorf("empty df = %q", s)
	}
	if s := gc.DiskUsage(nil); s != "no usage figures in the answer" {
		t.Errorf("nil df = %q", s)
	}
	// A nameless target is named by its id; a summarizer that panics does not take the step down.
	out := gc.HostSummary([]gc.HostOutcome{{ID: "t-1", Status: gc.HostAnswered, Report: json.RawMessage(`{}`)}},
		func(json.RawMessage) string { panic("boom") })
	if out != "1 of 1 target answered — t-1: answered; the report could not be read: boom" {
		t.Errorf("summary = %q", out)
	}
}

func deref(s *string) string {
	if s == nil {
		return "<nil>"
	}
	return *s
}

func TestHostRefusalsAndUnreadableListsAreNamed(t *testing.T) {
	proc := gc.New(config.ShippedDefaults("").Gc)

	down := testkit.NewFakePeers()
	down.Answer(gc.TargetsPath, testkit.ScriptedAnswer{Error: "qits-system: no route"})
	res := gcStep(t, proc, gc.StepUsageBefore).Body(context.Background(), process.NewRunContext("run-1", false, down))
	if res.Status != process.StatusFailed || deref(res.Error) != "the target list could not be read: qits-system: no route" {
		t.Fatalf("unreachable list: %s %v", res.Status, deref(res.Error))
	}

	peers := testkit.NewFakePeers()
	peers.Answer(gc.TargetsPath, testkit.OkAnswer(`[
	  {"id":"t-a","name":"a","connected":true},{"id":"t-b","name":"b","connected":true},
	  {"id":"t-c","name":"c","connected":true},{"id":"t-d","name":"d","connected":true},
	  {"id":"t-e","name":"e","connected":true}]`))
	peers.Answer(gc.TargetDoorPath("t-a", gc.DoorGcVolumes), testkit.StatusAnswer(409, `{"code":"TARGET_OFFLINE"}`))
	peers.Answer(gc.TargetDoorPath("t-b", gc.DoorGcVolumes), testkit.StatusAnswer(500, `{"message":"boom"}`))
	peers.Answer(gc.TargetDoorPath("t-c", gc.DoorGcVolumes), testkit.StatusAnswer(500, `{}`))
	peers.Answer(gc.TargetDoorPath("t-d", gc.DoorGcVolumes), testkit.StatusAnswer(502, `[1]`))
	peers.Answer(gc.TargetDoorPath("t-e", gc.DoorGcVolumes), testkit.OkAnswer(`[]`))
	res = gcStep(t, proc, gc.StepContainersVolumes).Body(context.Background(), process.NewRunContext("run-1", false, peers))
	want := "1 of 5 targets answered — a: failed — answered 409: TARGET_OFFLINE; b: failed — answered 500: boom; " +
		"c: failed — answered 500; d: failed — answered 502; e: no volume figures in the answer"
	if res.Status != process.StatusSucceeded || deref(res.Summary) != want {
		t.Fatalf("summary = %s %v\nwant %s", res.Status, deref(res.Summary), want)
	}

	if got := gc.HostSummary([]gc.HostOutcome{{ID: "t-x", Status: gc.HostFailed}, {ID: "t-y", Status: gc.HostAnswered}}, nil); got != "1 of 2 targets answered — t-x: failed; t-y: answered" {
		t.Errorf("HostSummary = %q", got)
	}
}

// qits-4367: a deployment-triggered run never asks a target for docker system df; a scheduled or
// manual run still does, in both usage steps.
func TestDeploymentTriggeredRunSkipsBothUsageStepsWithoutCallingAnyTarget(t *testing.T) {
	peers := testkit.NewFakePeers()
	peers.Answer(gc.TargetsPath, testkit.OkAnswer(threeTargets))
	peers.Answer("/system/api/targets/t-lab/docker/disk-usage", testkit.OkAnswer(`[]`))
	peers.Answer("/system/api/targets/t-local/docker/disk-usage", testkit.OkAnswer(`[]`))
	proc := gc.New(config.ShippedDefaults("").Gc)

	for _, id := range []string{gc.StepUsageBefore, gc.StepUsageAfter} {
		rc := process.NewRunContext("run-1", false, peers)
		rc.Trigger = process.TriggerEvent
		res := gcStep(t, proc, id).Body(context.Background(), rc)
		if res.Status != process.StatusSkipped || res.Skip != process.SkipPolicy || res.Error == nil ||
			*res.Error != "skipped: deployment-triggered run does not size volumes (qits-4367)" {
			t.Fatalf("%s: %s %v skip=%q", id, res.Status, deref(res.Error), res.Skip)
		}
	}
	for _, path := range []string{gc.TargetsPath, "/system/api/targets/t-lab/docker/disk-usage", "/system/api/targets/t-local/docker/disk-usage", "/system/api/targets/t-edge/docker/disk-usage"} {
		if n := peers.CallsTo(path); n != 0 {
			t.Fatalf("%s called %d times by a deployment-triggered run", path, n)
		}
	}
}

func TestScheduledAndManualRunsStillSizeEveryTarget(t *testing.T) {
	for _, trigger := range []process.RunTrigger{process.TriggerScheduled, process.TriggerManual, ""} {
		for _, id := range []string{gc.StepUsageBefore, gc.StepUsageAfter} {
			peers := testkit.NewFakePeers()
			peers.Answer(gc.TargetsPath, testkit.OkAnswer(threeTargets))
			peers.Answer("/system/api/targets/t-lab/docker/disk-usage", testkit.OkAnswer(`[]`))
			peers.Answer("/system/api/targets/t-local/docker/disk-usage", testkit.OkAnswer(`[]`))
			rc := process.NewRunContext("run-1", false, peers)
			rc.Trigger = trigger
			res := gcStep(t, gc.New(config.ShippedDefaults("").Gc), id).Body(context.Background(), rc)
			if res.Status == process.StatusSkipped {
				t.Fatalf("%q %s: skipped", trigger, id)
			}
			if peers.CallsTo("/system/api/targets/t-lab/docker/disk-usage") != 1 || peers.CallsTo("/system/api/targets/t-local/docker/disk-usage") != 1 {
				t.Fatalf("%q %s: disk-usage not asked of every connected target", trigger, id)
			}
		}
	}
}
