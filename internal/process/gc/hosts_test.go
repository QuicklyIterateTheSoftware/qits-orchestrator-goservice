package gc_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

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
	diskUsage = `{"types":[{"Type":"Images","TotalCount":"3","Active":"1","Size":"2.1GB","Reclaimable":"1.4GB (66%)"},{"Type":"Containers","TotalCount":"1","Active":"1","Size":"12kB","Reclaimable":"0B (0%)"},{"Type":"Local Volumes","TotalCount":"1","Active":"1","Size":"48MB","Reclaimable":"0B (0%)"},{"Type":"Build Cache","TotalCount":"0","Active":"0","Size":"0B","Reclaimable":"0B"}]}`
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
	proc := gc.New(bothLists())
	for _, id := range []string{gc.StepUsageBefore, gc.StepUsageAfter} {
		if got := gcStep(t, proc, id).Target; got != peer.TargetSystem {
			t.Errorf("%s targets %q, want %q", id, got, peer.TargetSystem)
		}
	}
}

func TestOneOfflineOrFailingTargetDoesNotFailTheStep(t *testing.T) {
	peers := testkit.NewFakePeers()
	peers.Answer(gc.TargetsPath, testkit.OkAnswer(threeTargets))
	// lab went offline between the list and the call: 409 TARGET_OFFLINE.
	peers.Answer("/system/api/targets/t-lab/docker/disk-usage", testkit.StatusAnswer(409, `{"code":"TARGET_OFFLINE","message":"the runner on lab is not connected"}`))
	peers.Answer("/system/api/targets/t-local/docker/disk-usage", testkit.OkAnswer(diskUsage))
	proc := gc.New(bothLists())
	rc := process.NewRunContext("run-1", true, peers)

	res := gcStep(t, proc, gc.StepUsageBefore).Body(context.Background(), rc)
	if res.Status != process.StatusSucceeded {
		t.Fatalf("status = %s, err = %v", res.Status, deref(res.Error))
	}
	doc := hostAnswer(t, res)
	lab := doc.Targets[1]
	if lab.Status != gc.HostFailed || lab.HTTPStatus == nil || *lab.HTTPStatus != 409 || lab.Error == nil {
		t.Fatalf("lab outcome = %+v", lab)
	}
	wantSummary := "1 of 3 targets answered — " +
		"edge (OWN): disconnected, not asked; " +
		"lab (OWN): failed — answered 409: TARGET_OFFLINE the runner on lab is not connected; " +
		"localhost (NODE): images 2.1GB (1.4GB reclaimable), containers 12kB, volumes 48MB, build cache 0B"
	if res.Summary == nil || *res.Summary != wantSummary {
		t.Fatalf("summary = %v\nwant      %s", deref(res.Summary), wantSummary)
	}
}

func TestEveryTargetFailedFailsTheStep(t *testing.T) {
	peers := testkit.NewFakePeers()
	peers.Answer(gc.TargetsPath, testkit.OkAnswer(threeTargets))
	peers.Answer("/system/api/targets/t-lab/docker/disk-usage", testkit.StatusAnswer(502, `{"code":"DOCKER_FAILED","message":"docker system df: exit 1"}`))
	peers.Answer("/system/api/targets/t-local/docker/disk-usage", testkit.ScriptedAnswer{Error: "http://dev-qits-system:8080/system/api/targets/t-local/docker/disk-usage could not be called: timeout"})
	proc := gc.New(bothLists())
	rc := process.NewRunContext("run-1", false, peers)

	res := gcStep(t, proc, gc.StepUsageBefore).Body(context.Background(), rc)
	if res.Status != process.StatusFailed {
		t.Fatalf("status = %s", res.Status)
	}
	if res.Error == nil || !strings.HasPrefix(*res.Error, "no target answered: 0 of 3 targets answered") ||
		!strings.Contains(*res.Error, "lab (OWN): failed — answered 502: DOCKER_FAILED docker system df: exit 1") ||
		!strings.Contains(*res.Error, "localhost (NODE): failed — http://dev-qits-system:8080/system/api/targets/t-local/docker/disk-usage could not be called: timeout") {
		t.Fatalf("error = %v", deref(res.Error))
	}
	if res.Answer == nil || res.Answer.HTTPStatus != nil || len(hostAnswer(t, res).Targets) != 3 {
		t.Fatalf("a failed fan-out still records every target and no status: %+v", res.Answer)
	}
}

func TestNoConnectedTargetOrNoListFailsTheStep(t *testing.T) {
	proc := gc.New(bothLists())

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
	proc := gc.New(bothLists())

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
	proc := gc.New(bothLists())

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
	peers.Answer(gc.TargetDoorPath("t-a", gc.DoorDiskUsage), testkit.StatusAnswer(409, `{"code":"TARGET_OFFLINE"}`))
	peers.Answer(gc.TargetDoorPath("t-b", gc.DoorDiskUsage), testkit.StatusAnswer(500, `{"message":"boom"}`))
	peers.Answer(gc.TargetDoorPath("t-c", gc.DoorDiskUsage), testkit.StatusAnswer(500, `{}`))
	peers.Answer(gc.TargetDoorPath("t-d", gc.DoorDiskUsage), testkit.StatusAnswer(502, `[1]`))
	peers.Answer(gc.TargetDoorPath("t-e", gc.DoorDiskUsage), testkit.OkAnswer(`[]`))
	res = gcStep(t, proc, gc.StepUsageBefore).Body(context.Background(), process.NewRunContext("run-1", false, peers))
	want := "1 of 5 targets answered — a: failed — answered 409: TARGET_OFFLINE; b: failed — answered 500: boom; " +
		"c: failed — answered 500; d: failed — answered 502; e: no usage figures in the answer"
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
	proc := gc.New(bothLists())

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
			res := gcStep(t, gc.New(bothLists()), id).Body(context.Background(), rc)
			if res.Status == process.StatusSkipped {
				t.Fatalf("%q %s: skipped", trigger, id)
			}
			if peers.CallsTo("/system/api/targets/t-lab/docker/disk-usage") != 1 || peers.CallsTo("/system/api/targets/t-local/docker/disk-usage") != 1 {
				t.Fatalf("%q %s: disk-usage not asked of every connected target", trigger, id)
			}
		}
	}
}
