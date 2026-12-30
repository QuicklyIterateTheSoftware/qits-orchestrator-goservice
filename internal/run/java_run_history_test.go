package run_test

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/peer"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/gc"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/sbomcheck"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/scan"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/run"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/testkit"
)

// Ported from RunHistoryIT: the plan a run will follow, and the account of one that already ran.
// The network-capture half of the story (edges, declared jdbc edge) is userflow tooling and has no Go counterpart.

func TestThePlanIsAFactAboutThisArtifactAndCostsNothingToRead(t *testing.T) {
	cfg := config.ShippedDefaults("")
	// The plan reads only the registry: a nil store proves no row is touched.
	reads := run.NewReads(process.NewRegistry(gc.New(cfg.Gc), scan.New(cfg.Scan), sbomcheck.New(cfg.SbomCheck)), nil)
	plan := reads.Processes()

	var kinds []string
	for _, p := range plan {
		kinds = append(kinds, p.Kind)
	}
	if !reflect.DeepEqual(kinds, []string{"gc", "sbom-check", "scan"}) {
		t.Fatalf("kinds = %v", kinds)
	}
	g := plan[0]
	if g.Name != "Garbage collection" || g.Description == "" || !g.DryRunnable {
		t.Fatalf("gc = %+v", g)
	}
	if len(g.Steps) != 26 || g.Steps[0].ID != "usage.before" {
		t.Fatalf("gc steps = %d, first %q", len(g.Steps), g.Steps[0].ID)
	}
	byID := map[string]run.StepDto{}
	var targets []string
	for _, s := range g.Steps {
		byID[s.ID] = s
		targets = append(targets, s.Target)
		if s.DependsOn == nil {
			t.Errorf("%s dependsOn serialises as null; the contract is a list", s.ID)
		}
	}
	if _, ok := byID["branches.sweep"]; !ok {
		t.Error("no branches.sweep step")
	}
	if !slices.Contains(targets, "workspaces") {
		t.Errorf("no step targets workspaces: %v", targets)
	}

	pins := []string{"pins.deployments", "pins.dependencies", "pins.workspaces", "pins.projects", "pins.runner-images"}
	// The fail-closed edges are a promise made on the wire.
	if got := byID["artifacts.plan"].DependsOn; !reflect.DeepEqual(got, append(slices.Clone(pins), "pins.images-in-use", "pins.agent-images", "pins.node-images")) {
		t.Errorf("artifacts.plan dependsOn = %v", got)
	}
	if got := byID["containers.build-cache"].DependsOn; !reflect.DeepEqual(got, append([]string{"usage.before"}, pins...)) {
		t.Errorf("containers.build-cache dependsOn = %v", got)
	}
	if got := byID["usage.after"].DependsOn; !slices.Contains(got, "artifacts.sweep") {
		t.Errorf("usage.after dependsOn = %v", got)
	}
	if b, _ := json.Marshal(byID["usage.before"]); !strings.Contains(string(b), `"dependsOn":[]`) {
		t.Errorf("usage.before = %s", b)
	}
}

func TestTheAccountOfADeletionIsRowsAndNothingElse(t *testing.T) {
	usage := "/system/api/usage"
	sweep := "/githost/api/branches/sweep"
	h := newHarness(t, newProbe(
		stepOf("usage.before", func(ctx context.Context, rc *process.RunContext) process.StepResult {
			return process.Of(rc.Peers.Get(ctx, peer.TargetSystem, usage), func(peer.Answer) string { return "measured" })
		}),
		stepOf("branches.sweep", func(ctx context.Context, rc *process.RunContext) process.StepResult {
			return process.Of(rc.Peers.Post(ctx, peer.TargetGithost, sweep, str(`{"keepPrefixes":["main"]}`)), func(peer.Answer) string { return "swept" })
		}, "usage.before"),
	))
	h.peers.Answer(usage, testkit.OkAnswer(`{"sizeBytes":42}`))
	h.peers.Answer(sweep, testkit.OkAnswer(`{"branchesExamined":3}`))
	ctx := context.Background()

	// Five runs: dry and real, succeeded and failed.
	var ids []string
	for i, dry := range []bool{false, true, false, true, false} {
		if i == 1 {
			h.peers.Answer(sweep, testkit.StatusAnswer(503, `{"message":"down"}`))
		} else if i == 2 {
			h.peers.Answer(sweep, testkit.OkAnswer(`{"branchesExamined":3}`))
		}
		id := h.start(t, process.TriggerManual, dry)
		h.awaitClosed(t, id)
		ids = append(ids, id)
	}

	history := must(h.reads.Runs(ctx, probeKind, 10))
	if len(history) != 5 {
		t.Fatalf("history = %d runs", len(history))
	}
	var statuses []string
	var dry []bool
	for _, r := range history {
		if r.Trigger != "manual" || r.Kind != probeKind || r.FinishedAt == nil || r.Summary == nil {
			t.Errorf("summary row = %+v", r)
		}
		if r.StartedAt.Location().String() != "UTC" {
			t.Errorf("startedAt not UTC: %v", r.StartedAt)
		}
		statuses = append(statuses, r.Status)
		dry = append(dry, r.DryRun)
	}
	if !slices.Contains(statuses, "SUCCEEDED") || !slices.Contains(statuses, "FAILED") || !slices.Contains(dry, true) || !slices.Contains(dry, false) {
		t.Fatalf("history statuses=%v dry=%v", statuses, dry)
	}
	// Newest first, and the limit holds.
	if history[0].ID != ids[4] || history[4].ID != ids[0] {
		t.Fatalf("history order = %v, started %v", history, ids)
	}
	if two := must(h.reads.Runs(ctx, probeKind, 2)); len(two) != 2 || two[0].ID != ids[4] || two[1].ID != ids[3] {
		t.Fatalf("limit 2 = %+v", two)
	}

	id := ids[4] // a completed real run
	detail := must(h.reads.Run(ctx, id, true))
	if detail.ID != id || detail.Kind != probeKind || detail.Trigger != "manual" || detail.Status != "SUCCEEDED" || detail.FinishedAt == nil || len(detail.Steps) != 2 {
		t.Fatalf("detail = %+v", detail)
	}
	before, swept := detail.Steps[0], detail.Steps[1]
	if before.Target != "system" || before.Request == nil || before.Request.Method != "GET" || !strings.Contains(before.Request.URL, usage) {
		t.Fatalf("usage.before = %+v request %+v", before, before.Request)
	}
	if before.Request.Body != nil {
		t.Errorf("a GET sent a body: %q", *before.Request.Body)
	}
	// The peer's answer as the TEXT it arrived as: a string, not an object.
	if !strings.Contains(deref(before.Response), `"sizeBytes"`) || before.HTTPStatus == nil || *before.HTTPStatus != 200 {
		t.Fatalf("usage.before response = %q status %v", deref(before.Response), before.HTTPStatus)
	}
	if !strings.Contains(deref(swept.Request.Body), "keepPrefixes") || !strings.Contains(deref(swept.Response), "branchesExamined") {
		t.Fatalf("branches.sweep body=%q response=%q", deref(swept.Request.Body), deref(swept.Response))
	}
	if !reflect.DeepEqual(swept.DependsOn, []string{"usage.before"}) || deref(swept.Summary) != "swept" {
		t.Fatalf("branches.sweep = %+v", swept)
	}
	if b, _ := json.Marshal(detail); !strings.Contains(string(b), `"response":"{\"sizeBytes\":42}"`) {
		t.Fatalf("response is not a JSON string: %s", b)
	}

	// Without bodies: request.body and response go, responseBytes stays.
	lean := must(h.reads.Run(ctx, id, false))
	ls := lean.Steps[1]
	if ls.Request == nil || ls.Request.Body != nil || ls.Response != nil || ls.ResponseBytes == nil || int(*ls.ResponseBytes) != len(`{"branchesExamined":3}`) {
		t.Fatalf("lean step = %+v", ls)
	}

	// One step, always with bodies.
	one := must(h.reads.Step(ctx, id, "branches.sweep"))
	if !reflect.DeepEqual(*one, swept) {
		t.Fatalf("step = %+v, want %+v", one, swept)
	}

	// The failed run names the failure on its step.
	failed := must(h.reads.Step(ctx, ids[1], "branches.sweep"))
	if failed.Status != "FAILED" || !strings.Contains(deref(failed.Error), "answered 503") || failed.HTTPStatus == nil || *failed.HTTPStatus != 503 {
		t.Fatalf("failed step = %+v", failed)
	}
}

func TestReadsRefuseWhatDoesNotExist(t *testing.T) {
	h := newHarness(t, newProbe(succeeding("only")))
	ctx := context.Background()
	id := h.start(t, process.TriggerManual, false)
	h.awaitClosed(t, id)
	missing := "01900000-0000-7000-8000-000000000000"

	tests := []struct {
		name string
		call func() error
		want string
	}{
		{"runs of an unknown kind", func() error { _, err := h.reads.Runs(ctx, "nope", 10); return err }, "no technical process of kind 'nope'"},
		{"an unknown run", func() error { _, err := h.reads.Run(ctx, missing, true); return err }, "no run '" + missing + "'"},
		{"a step of an unknown run", func() error { _, err := h.reads.Step(ctx, missing, "only"); return err }, "no run '" + missing + "'"},
		{"an unknown step", func() error { _, err := h.reads.Step(ctx, id, "nope"); return err }, "run '" + id + "' has no step 'nope'"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var de *process.DomainError
			if err := tc.call(); !errors.As(err, &de) || de.Status != 404 || de.Message != tc.want {
				t.Fatalf("err = %v, want 404 %q", err, tc.want)
			}
		})
	}

	// An empty history is an empty list, not null.
	empty := must(h.reads.Runs(ctx, probeKind, 0))
	if empty == nil || len(empty) != 0 {
		t.Fatalf("limit 0 = %#v", empty)
	}
}

func TestReadsPassStoreFailuresThrough(t *testing.T) {
	h := newHarness(t, newProbe(succeeding("only")))
	ctx := context.Background()
	id := h.start(t, process.TriggerManual, false)
	h.awaitClosed(t, id)
	h.exec.Shutdown(5 * time.Second)

	// Without op_step: the run row still reads, its steps do not.
	h.mustExec(t, "ALTER TABLE op_step RENAME TO op_step_gone")
	if _, err := h.reads.Run(ctx, id, true); err == nil {
		t.Error("Run without op_step answered")
	}
	if _, err := h.reads.Step(ctx, id, "only"); err == nil {
		t.Error("Step without op_step answered")
	}

	// Without op_run: nothing reads.
	h.mustExec(t, "ALTER TABLE op_run RENAME TO op_run_gone")
	if _, err := h.reads.Runs(ctx, probeKind, 10); err == nil {
		t.Error("Runs without op_run answered")
	}
	if _, err := h.reads.Run(ctx, id, true); err == nil {
		t.Error("Run without op_run answered")
	}
	if _, err := h.reads.Step(ctx, id, "only"); err == nil {
		t.Error("Step without op_run answered")
	}
}
