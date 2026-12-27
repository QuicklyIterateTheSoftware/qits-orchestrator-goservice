package gc_test

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/peer"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/gc"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/testkit"
)

var baselineA, baselineB = strings.Repeat("a", 64), strings.Repeat("b", 64)

// baselineAnswer is what the git host answers in healthyPeers.
var baselineAnswer = `{"generatedAt":"2026-12-26T12:00:00Z","refs":7,"blobs":["` + baselineA + `","` + baselineB + `"]}`

func sentPins(t *testing.T, peers *testkit.FakePeers, path string) map[string]json.RawMessage {
	t.Helper()
	var pins map[string]json.RawMessage
	if err := json.Unmarshal(sentBody(t, peers, path)["pins"], &pins); err != nil {
		t.Fatal(err)
	}
	return pins
}

func TestTheBaselinePinsAreAskedWithTheTagSweepsPinsAndSentToArtifactsWhole(t *testing.T) {
	peers := healthyPeers()
	run := runGc(t, peers, false)

	jsonEqual(t, sentBody(t, peers, gc.BaselinePinsPath)["pins"], string(sentBody(t, peers, gc.TagsSweepPath)["pins"]))
	if len(sentBody(t, peers, gc.BaselinePinsPath)) != 1 {
		t.Error("the git host is sent more than the pins")
	}
	for _, path := range []string{pPlan, pSweep} {
		if got := string(sentPins(t, peers, path)["baselines"]); got != baselineAnswer {
			t.Errorf("%s baselines = %s", path, got)
		}
	}
	for id, want := range map[string]string{
		gc.StepPinsBaselines:  "2 test baselines pinned by 7 refs (branches and kept tags)",
		gc.StepArtifactsPlan:  "128 identities, 19.3 GB reclaimable, executable=true; test baselines: 51 dead, 2 kept",
		gc.StepArtifactsSweep: "91 blobs unlinked, 17.8 GB reclaimed; test baselines: 40 deleted, 2 kept, 3 dead but too young, 8 left for the next run",
	} {
		if got := str(run.step(t, id).Summary); got != want {
			t.Errorf("%s = %q", id, got)
		}
	}
}

// The audit log gets a count and a digest of the list, never the list.
func TestTheBaselineListIsNotLogged(t *testing.T) {
	peers := healthyPeers()
	run := runGc(t, peers, false)
	short := fmt.Sprintf(`{"generatedAt":"2026-12-26T12:00:00Z","refs":7,"blobs":{"count":2,"digest":"sha256:%x"}}`,
		sha256.Sum256([]byte(baselineA+"\n"+baselineB)))

	asked := run.step(t, gc.StepPinsBaselines)
	jsonEqual(t, []byte(str(asked.Answer.Body)), short)
	pins := string(sentBody(t, peers, gc.TagsSweepPath)["pins"])
	jsonEqual(t, []byte(str(asked.Call.Body)), fmt.Sprintf(`{"pins":{"bytes":%d,"digest":"sha256:%x"}}`, len(pins), sha256.Sum256([]byte(pins))))
	for _, id := range []string{gc.StepArtifactsPlan, gc.StepArtifactsSweep} {
		logged := str(run.step(t, id).Call.Body)
		var doc struct {
			Pins map[string]json.RawMessage `json:"pins"`
		}
		if err := json.Unmarshal([]byte(logged), &doc); err != nil {
			t.Fatalf("%s: %v", id, err)
		}
		jsonEqual(t, doc.Pins["baselines"], short)
		delete(doc.Pins, "baselines")
		if len(doc.Pins) != 5 || strings.Contains(logged, baselineA) {
			t.Errorf("%s logs %s", id, logged)
		}
	}
}

func TestWithoutTheBaselinePinsTheRegistryIsStillCollected(t *testing.T) {
	for name, c := range map[string]struct {
		answer testkit.ScriptedAnswer
		want   string
	}{
		"unreachable":        {testkit.ScriptedAnswer{Error: "qits-githost: no route"}, "qits-githost: no route"},
		"an unreadable tree": {testkit.StatusAnswer(500, `{"generatedAt":"x","refs":1,"blobs":["`+baselineA+`"]}`), "answered 500"},
		"no JSON":            {testkit.OkAnswer(`{"blobs":[`), "not JSON"},
		"no blobs":           {testkit.OkAnswer(`{"generatedAt":"2026-12-26T12:00:00Z","refs":1}`), "answered no list of baselines"},
		"no time":            {testkit.OkAnswer(`{"refs":1,"blobs":[]}`), "answered no list of baselines"},
		"blobs are numbers":  {testkit.OkAnswer(`{"generatedAt":"2026-12-26T12:00:00Z","refs":1,"blobs":[1]}`), "answered no list of baselines"},
	} {
		t.Run(name, func(t *testing.T) {
			peers := healthyPeers()
			peers.Answer(gc.BaselinePinsPath, c.answer)
			run := runGc(t, peers, false)

			step := run.step(t, gc.StepPinsBaselines)
			if !run.failed || step.Status != process.StatusFailed || !strings.Contains(str(step.Error), c.want) {
				t.Fatalf("pins.baselines = %s %q", step.Status, str(step.Error))
			}
			assertEveryOtherStepSucceeded(t, run, gc.StepPinsBaselines)
			assertEveryDeleterRanOnce(t, peers)
			for id, path := range map[string]string{gc.StepArtifactsPlan: pPlan, gc.StepArtifactsSweep: pSweep} {
				if pins := sentPins(t, peers, path); len(pins) != 5 || pins["baselines"] != nil {
					t.Errorf("%s sent %d pins", id, len(pins))
				}
				res := run.step(t, id)
				if !strings.HasPrefix(str(res.Summary), "sent without baseline pins (pins.baselines failed: ") ||
					!strings.Contains(str(res.Summary), c.want) || str(res.Call.Body) != str(lastBody(peers, path)) {
					t.Errorf("%s = %q", id, str(res.Summary))
				}
			}
		})
	}
}

func lastBody(peers *testkit.FakePeers, path string) *string {
	call, _ := peers.LastCall(path)
	return call.Body
}

// An empty list goes on as it is: qits-artifacts knows whether it has baselines.
func TestAnEmptyBaselineListIsSentOn(t *testing.T) {
	peers := healthyPeers()
	peers.Answer(gc.BaselinePinsPath, testkit.OkAnswer(`{"generatedAt":"2026-12-26T12:00:00Z","refs":1,"blobs":[]}`))
	run := runGc(t, peers, true)
	if got := str(run.step(t, gc.StepPinsBaselines).Summary); got != "0 test baselines pinned by 1 ref (branches and kept tags)" {
		t.Errorf("summary %q", got)
	}
	if got := string(sentPins(t, peers, pPlan)["baselines"]); !strings.Contains(got, `"blobs":[]`) {
		t.Errorf("sent %s", got)
	}
}

// A broken pin source stops the question too: a list judged with half the pins names too little.
func TestABrokenPinSourceStopsTheBaselineQuestion(t *testing.T) {
	peers := healthyPeers()
	peers.Answer(pProjectPins, testkit.StatusAnswer(500, `{}`))
	run := runGc(t, peers, false)
	if res := run.step(t, gc.StepPinsBaselines); res.Status != process.StatusSkipped || str(res.Error) != "skipped: pins.projects failed" {
		t.Errorf("pins.baselines = %s %q", res.Status, str(res.Error))
	}
	if peers.CallsTo(gc.BaselinePinsPath) != 0 {
		t.Error("the git host was asked")
	}
}

func TestTheBaselinePinStepDependsOnEveryPinSourceAndNothingWaitsOnIt(t *testing.T) {
	proc := gc.New(config.ShippedDefaults("").Gc)
	step := gcStep(t, proc, gc.StepPinsBaselines)
	if want := []string{"pins.deployments", "pins.dependencies", "pins.workspaces", "pins.projects", "pins.runner-images", "pins.images-in-use"}; !slices.Equal(step.DependsOn, want) || step.Target != peer.TargetGithost {
		t.Errorf("depends on %v, target %s", step.DependsOn, step.Target)
	}
	for _, s := range proc.Steps() {
		if slices.Contains(s.DependsOn, gc.StepPinsBaselines) {
			t.Errorf("%s waits on it", s.ID)
		}
	}
}

func TestTheBaselineSummaries(t *testing.T) {
	for _, c := range []struct{ got, want string }{
		{gc.BaselinePins(json.RawMessage(`{"generatedAt":"x","refs":2,"blobs":["a"]}`)), "1 test baseline pinned by 2 refs (branches and kept tags)"},
		{gc.ArtifactsSweep(json.RawMessage(`{"sweep":{"blobsUnlinked":1,"bytesReclaimed":5},"types":[{"type":"npm-packages"},{"type":"ci-baselines","deletedCount":0,"keptCount":9}]}`)),
			"1 blobs unlinked, 5 B reclaimed; test baselines: 0 deleted, 9 kept"},
		// A refused type has no counts, and neither has an older qits-artifacts.
		{gc.ArtifactsSweep(json.RawMessage(`{"sweep":{"blobsUnlinked":1,"bytesReclaimed":5},"types":[{"type":"ci-baselines","error":"no list"}]}`)),
			"1 blobs unlinked, 5 B reclaimed; 1 type refused (ci-baselines)"},
		{gc.ArtifactsPlan(json.RawMessage(`{"summary":{"identitiesCondemned":1,"reclaimableBytes":5,"executable":true},"types":"?"}`)),
			"1 identities, 5 B reclaimable, executable=true"},
	} {
		if c.got != c.want {
			t.Errorf("%q, want %q", c.got, c.want)
		}
	}
}
