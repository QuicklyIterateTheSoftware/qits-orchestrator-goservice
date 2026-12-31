package gc_test

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/gc"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/testkit"
)

func nodeDigest(one string) string { return "sha256:" + strings.Repeat(one, 64) }

type registryPins struct {
	Pins struct {
		RunnerImages json.RawMessage `json:"runnerImages"`
		NodeImages   *struct {
			GeneratedAt string `json:"generatedAt"`
			Pins        []struct {
				Image   string `json:"image"`
				Version string `json:"version"`
			} `json:"pins"`
			Digests []string `json:"digests"`
		} `json:"nodeImages"`
	} `json:"pins"`
}

func sentTo(t *testing.T, peers *testkit.FakePeers, path string) registryPins {
	t.Helper()
	call, ok := peers.LastCall(path)
	if !ok || call.Body == nil {
		t.Fatalf("%s was not asked", path)
	}
	var out registryPins
	if err := json.Unmarshal([]byte(*call.Body), &out); err != nil {
		t.Fatal(err)
	}
	return out
}

func shipped() config.GcConfig {
	return config.ShippedDefaults("").Gc
}

// qits-6069: nodeImages is built purely from declarative pins.agent-images (GET /nodes/api/pins/images),
// without scraping any node's /images, /cleanup, /nodes, or /pins endpoints.
func TestNodeImagesComeFromDeclarativeAgentPinsAlone(t *testing.T) {
	peers := healthyPeers()
	run := runGcWith(t, shipped(), peers, false)
	if run.failed {
		t.Fatal("healthy run failed")
	}
	for _, scraped := range []string{"/nodes/api/nodes", "/nodes/api/pins", "/nodes/api/nodes/id-of-localhost/images", "/nodes/api/nodes/id-of-localhost/cleanup"} {
		if n := peers.CallsTo(scraped); n != 0 {
			t.Errorf("%s was called %d times; GC must not scrape node Docker state", scraped, n)
		}
	}
	if n := peers.CallsTo(pAgentImages); n != 1 {
		t.Errorf("%s called %d times, want 1", pAgentImages, n)
	}
	sent := sentTo(t, peers, pPlan).Pins.NodeImages
	if sent == nil {
		t.Fatal("no nodeImages sent to artifacts.plan")
	}
	if sent.GeneratedAt != "2026-12-28T21:58:30Z" {
		t.Errorf("generatedAt = %q, want 2026-12-28T21:58:30Z", sent.GeneratedAt)
	}
	var tags []string
	for _, p := range sent.Pins {
		tags = append(tags, p.Image+":"+p.Version)
	}
	if want := []string{"qits/qits-mirror-node-go:2026.1228.125425"}; !slices.Equal(tags, want) {
		t.Errorf("pins = %v, want %v", tags, want)
	}
	if want := []string{"sha256:0fad6e69c2220e61bb2c087722adfc090110961c6a47712221aaf702ccec72a0"}; !slices.Equal(sent.Digests, want) {
		t.Errorf("digests = %v, want %v", sent.Digests, want)
	}
}

// An offline or stale node never halts central registry GC when declarative agent pins succeed (qits-6069).
func TestOfflineNodeDoesNotHaltRegistryGC(t *testing.T) {
	peers := healthyPeers()
	peers.Answer("/nodes/api/nodes", testkit.ScriptedAnswer{Error: "nodes list unavailable"})
	peers.Answer("/nodes/api/nodes/id-of-laptop/images", testkit.StatusAnswer(500, `{}`))
	run := runGcWith(t, shipped(), peers, false)
	if run.failed {
		t.Fatal("offline/unreadable node list halted GC")
	}
	if run.steps[gc.StepArtifactsSweep].Status != process.StatusSucceeded {
		t.Errorf("artifacts.sweep = %s", run.steps[gc.StepArtifactsSweep].Status)
	}
}

// Without pins.agent-images, artifacts.plan and artifacts.sweep are skipped and nodeImages is omitted (fail-closed).
func TestWithoutAgentImagesNothingInTheRegistryIsDeleted(t *testing.T) {
	for name, breakAgents := range map[string]func(*testkit.FakePeers){
		"nodes-control does not answer": func(p *testkit.FakePeers) { p.Answer(pAgentImages, testkit.ScriptedAnswer{Error: "refused"}) },
		"malformed pins":                func(p *testkit.FakePeers) { p.Answer(pAgentImages, testkit.OkAnswer(`{"pins":null}`)) },
	} {
		t.Run(name, func(t *testing.T) {
			peers := healthyPeers()
			breakAgents(peers)
			results := runGcWith(t, shipped(), peers, false).steps
			if results[gc.StepPinsAgentImages].Status != process.StatusFailed || results[gc.StepArtifactsSweep].Skip != process.SkipFailure || peers.CallsTo(pSweep)+peers.CallsTo(pPlan) != 0 {
				t.Errorf("%s, sweep %s, asked %d times", results[gc.StepPinsAgentImages].Status, results[gc.StepArtifactsSweep].Status, peers.CallsTo(pSweep))
			}
			peers.Answer(gc.ArtifactsRepositoriesPath, testkit.OkAnswer(`{}`))
			cleanup := gc.NewArtifactsCleanup(shipped(), peers)
			cleanup.Sleeper = func(context.Context, time.Duration) error { return nil }
			cleanup.Repositories(context.Background())
			if sent := sentTo(t, peers, gc.ArtifactsRepositoriesPath); sent.Pins.RunnerImages != nil || sent.Pins.NodeImages != nil {
				t.Errorf("the listing was sent %+v", sent.Pins)
			}
		})
	}
}

func TestNodesDiskUsageSummary(t *testing.T) {
	raw := json.RawMessage(`[{"target":"laptop","state":"current","ageSeconds":5,"fileSystems":[{"mountPoint":"/","sizeBytes":250000000000,"availableBytes":138000000000}]},{"target":"away","state":"stale","ageSeconds":120,"fileSystems":[{"mountPoint":"/","sizeBytes":100000000000,"availableBytes":50000000000}]}]`)
	got := gc.NodesDiskUsage(raw)
	if !strings.Contains(got, "laptop: / 138.0 GB of 250.0 GB free") || !strings.Contains(got, "away: / 50.0 GB of 100.0 GB free (2m0s ago)") {
		t.Errorf("NodesDiskUsage = %q", got)
	}
}
