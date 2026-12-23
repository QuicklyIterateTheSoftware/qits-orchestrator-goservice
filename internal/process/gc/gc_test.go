package gc_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/peer"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/gc"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/testkit"
)

func TestBytesFormatting(t *testing.T) {
	cases := []struct {
		in   int64
		want string
	}{
		{0, "0 B"},
		{999, "999 B"},
		{1000, "1.0 kB"},
		{1500000, "1.5 MB"},
		{19300000000, "19.3 GB"},
	}
	for _, tc := range cases {
		if got := gc.Bytes(tc.in); got != tc.want {
			t.Errorf("Bytes(%d) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestReadPinRetries503AndAppendsAttemptCount(t *testing.T) {
	peers := testkit.NewFakePeers()
	peers.AnswerSequence("/maintenance/api/pins",
		testkit.StatusAnswer(503, `{"message":"healing"}`),
		testkit.StatusAnswer(503, `{"message":"healing"}`),
		testkit.OkAnswer(`{"repositories":[{"name":"a"}],"pins":[{"name":"x"}]}`),
	)
	slept := 0
	res := gc.ReadPinSource(context.Background(), peers, gc.PinSources[1], 6, 30*time.Second, func(context.Context, time.Duration) error {
		slept++
		return nil
	})
	if res.Status != process.StatusSucceeded {
		t.Fatalf("status = %s, err = %v", res.Status, res.Error)
	}
	if slept != 2 || peers.CallsTo("/maintenance/api/pins") != 3 {
		t.Fatalf("slept=%d calls=%d", slept, peers.CallsTo("/maintenance/api/pins"))
	}
	if res.Summary == nil || !strings.HasSuffix(*res.Summary, "(after 3 attempts)") {
		t.Fatalf("summary = %v", res.Summary)
	}
}

func TestReadPinExhausted503AndInterruptedAndDefaultSleeper(t *testing.T) {
	peers := testkit.NewFakePeers()
	peers.Answer("/maintenance/api/pins", testkit.StatusAnswer(503, `{"message":"still healing"}`))
	res := gc.ReadPinSource(context.Background(), peers, gc.PinSources[1], 3, 30*time.Second, func(context.Context, time.Duration) error {
		return nil
	})
	if res.Status != process.StatusFailed {
		t.Fatalf("expected FAILED, got %s", res.Status)
	}
	if res.Error == nil || !strings.Contains(*res.Error, "answered 503 (3 attempts, 30s apart)") {
		t.Fatalf("unexpected error: %v", res.Error)
	}

	// Whole-second & sub-second delay spelling + interrupted sleep:
	resMin := gc.ReadPinSource(context.Background(), peers, gc.PinSources[1], 2, 2*time.Minute, func(context.Context, time.Duration) error {
		return nil
	})
	if resMin.Error == nil || !strings.Contains(*resMin.Error, "120s apart") {
		t.Fatalf("expected 120s delay spelling, got %v", resMin.Error)
	}
	resMs := gc.ReadPinSource(context.Background(), peers, gc.PinSources[1], 2, 500*time.Millisecond, func(context.Context, time.Duration) error {
		return nil
	})
	if resMs.Error == nil || !strings.Contains(*resMs.Error, "500ms apart") {
		t.Fatalf("expected 500ms delay spelling, got %v", resMs.Error)
	}
	resInter := gc.ReadPinSource(context.Background(), peers, gc.PinSources[1], 3, 500*time.Millisecond, func(context.Context, time.Duration) error {
		return context.Canceled
	})
	if resInter.Status != process.StatusFailed || resInter.Error == nil || !resInter.Interrupted {
		t.Fatalf("expected interrupted retry failure, got %+v", resInter)
	}

	// DefaultSleeper: normal completion & cancelled context.
	if err := gc.DefaultSleeper(context.Background(), time.Millisecond); err != nil {
		t.Fatalf("DefaultSleeper short sleep error: %v", err)
	}
	cctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := gc.DefaultSleeper(cctx, time.Minute); !errors.Is(err, context.Canceled) {
		t.Fatalf("DefaultSleeper cancelled expected context.Canceled, got %v", err)
	}

	// ReadAllPins & PinReading.Answer/Body omit failed pin sources cleanly.
	errPeers := testkit.NewFakePeers()
	errPeers.Answer("/deployments/api/pins", testkit.ScriptedAnswer{Error: "dial tcp refused"})
	errPeers.Answer("/maintenance/api/pins", testkit.OkAnswer(`{"items":[{"type":"maven","identity":"a"}]}`))
	errPeers.Answer("/workspaces/api/pins", testkit.OkAnswer(`{"images":["img:1"]}`))
	errPeers.Answer("/projects/api/pins", testkit.OkAnswer(`{"images":["img:2"]}`))
	reading := gc.ReadAllPins(context.Background(), errPeers, 1, 0, nil)
	if _, ok := reading.Answer(gc.StepPinsDeployments); ok {
		t.Fatal("failed pin source must not return an answer")
	}
	if _, ok := reading.Answer(gc.StepPinsDependencies); !ok {
		t.Fatal("succeeded pin source must return an answer")
	}
	body := reading.Body()
	if strings.Contains(body, `"deployments"`) || !strings.Contains(body, `"dependencies"`) {
		t.Fatalf("unexpected PinReading.Body(): %s", body)
	}
}

func TestArtifactsSweepAndSummariesEdgeCases(t *testing.T) {
	aborted := json.RawMessage(`{"aborted":"pins missing","sweep":{"blobsUnlinked":0,"bytesReclaimed":0}}`)
	if s := gc.ArtifactsSweep(aborted); s != "aborted: pins missing" {
		t.Errorf("aborted summary = %q", s)
	}
	if p := gc.ArtifactsSweepProblems(aborted); p != "aborted: pins missing" {
		t.Errorf("aborted problems = %q", p)
	}

	mixed := json.RawMessage(`{"sweep":{"blobsUnlinked":3,"bytesReclaimed":2000},"types":[{"type":"maven-packages","error":"refused"}],"warnings":[{"type":"oci-images","identity":"app@sha256:1"}]}`)
	if p := gc.ArtifactsSweepProblems(mixed); p != "1 type refused (maven-packages); 1 warning: oci-images app@sha256:1" {
		t.Errorf("mixed problems = %q", p)
	}
	if s := gc.ArtifactsSweep(mixed); !strings.Contains(s, "3 blobs unlinked") || !strings.Contains(s, "1 type refused") {
		t.Errorf("mixed summary = %q", s)
	}

	// Unparseable / empty payloads return their fallback messages cleanly without panicking.
	bad := json.RawMessage(`{not-json`)
	for name, got := range map[string]string{
		"DiskUsage":         gc.DiskUsage(bad),
		"StoreUsage":        gc.StoreUsage(bad),
		"BranchesSweep":     gc.BranchesSweep(bad),
		"ArtifactsPlan":     gc.ArtifactsPlan(bad),
		"ArtifactsSweep":    gc.ArtifactsSweep(bad),
		"Images":            gc.Images(bad),
		"Volumes":           gc.Volumes(bad),
		"BuildCache":        gc.BuildCache(bad),
		"TagsSweep":         gc.TagsSweep(bad),
		"IdpServiceClients": gc.IdpServiceClients(bad),
		"MirrorSweep":       gc.MirrorSweep(bad),
		"TogglesRetirement": gc.TogglesRetirement(bad),
	} {
		if !strings.HasPrefix(got, "no ") {
			t.Errorf("%s(malformed) = %q, expected fallback starting with 'no '", name, got)
		}
	}

	// Non-dry-run & dry-run variants of BranchesSweep, Images, BuildCache, IdpServiceClients, MirrorSweep, TogglesRetirement:
	brNonDry := json.RawMessage(`{"dryRun":false,"repositoriesScanned":5,"branchesInspected":20,"removed":["a","b"],"errors":["repo-x: refused"]}`)
	if s := gc.BranchesSweep(brNonDry); !strings.Contains(s, "removed 2") || !strings.Contains(s, "1 error") {
		t.Errorf("BranchesSweep non-dry = %q", s)
	}
	brDry := json.RawMessage(`{"dryRun":true,"repositoriesScanned":5,"branchesInspected":20,"removed":["a"],"errors":[]}`)
	if s := gc.BranchesSweep(brDry); !strings.Contains(s, "(dry run)") {
		t.Errorf("BranchesSweep dry = %q", s)
	}

	img := json.RawMessage(`{"removed":[{"id":"1"}],"kept":[{"id":"2"},{"id":"3"}],"bytesReclaimed":2000}`)
	if s := gc.Images(img); s != "1 images removed, 2.0 kB reclaimed, 2 kept" {
		t.Errorf("Images = %q", s)
	}
	imgReasons := json.RawMessage(`{"dryRun":false,"removed":[{"reason":"UNPINNED","sizeBytes":1000},{"reason":"DANGLING","sizeBytes":500},{"reason":"UNPINNED","sizeBytes":1}],"kept":[{"reason":"PINNED"},{"reason":"IN_USE"},{"reason":"PINNED"}],"failed":[{"id":"x"}],"bytesReclaimed":1501}`)
	if s := gc.Images(imgReasons); s != "3 images removed (UNPINNED 2, DANGLING 1), 1.5 kB reclaimed, 3 kept (PINNED 2, IN_USE 1), 1 failed" {
		t.Errorf("Images by reason = %q", s)
	}
	imgDry := json.RawMessage(`{"dryRun":true,"removed":[{"reason":"DANGLING","sizeBytes":187000000}],"kept":[],"failed":[],"bytesReclaimed":0}`)
	if s := gc.Images(imgDry); s != "1 images removed (DANGLING 1), 187.0 MB would be reclaimed (dry run), 0 kept" {
		t.Errorf("Images = %q", s)
	}

	bc := json.RawMessage(`{"host":{"reclaimedBytes":1000},"builders":[{"reclaimedBytes":500},{"reclaimedBytes":500}]}`)
	if s := gc.BuildCache(bc); !strings.Contains(s, "2 builders 1.0 kB reclaimed") {
		t.Errorf("BuildCache = %q", s)
	}

	idpDry := json.RawMessage(`{"dryRun":true,"removed":[{"clientId":"c1"}],"kept":[{},{},{}],"keptCounts":{"claimed":1,"grace":1,"caller":1}}`)
	if s := gc.IdpServiceClients(idpDry); !strings.Contains(s, "would remove 1 service client (c1)") {
		t.Errorf("IdpServiceClients dry = %q", s)
	}

	mirrorNonDry := json.RawMessage(`{"dryRun":false,"pins":{"supplied":true,"images":4},"types":[{"type":"oci","deleted":2,"kept":5,"pinned":1,"errors":["e1"],"failure":"oops"}],"blobs":{"unlinked":3,"reclaimedBytes":4000}}`)
	if s := gc.MirrorSweep(mirrorNonDry); !strings.Contains(s, "deleted 2 cached entries") || !strings.Contains(s, "1 error") || !strings.Contains(s, "failed: oci") {
		t.Errorf("MirrorSweep non-dry = %q", s)
	}

	togDry := json.RawMessage(`{"dryRun":true,"used":["u1"],"filed":[{"slug":"f1","ticket":"qits-1"}],"kept":["k1"],"dropped":["d1"],"failed":[]}`)
	if s := gc.TogglesRetirement(togDry); !strings.Contains(s, "would file 1 removal ticket (f1 qits-1)") || !strings.Contains(s, "1 toggle used") {
		t.Errorf("TogglesRetirement dry = %q", s)
	}
}

func TestVolumesPreservesReasonKeyOrder(t *testing.T) {
	raw := json.RawMessage(`{"removed":[],"kept":[],"removedByReason":{"anonymous":4},"keptByReason":{"too-young":3,"unmanaged":120,"live-row":2},"examined":129}`)
	want := "4 volumes removed (anonymous 4), 125 kept (too-young 3, unmanaged 120, live-row 2) of 129 examined"
	if got := gc.Volumes(raw); got != want {
		t.Errorf("Volumes() = %q, want %q", got, want)
	}
}

func TestMirrorSweepFallsBackWithoutImagePinsWhenPinStepFailed(t *testing.T) {
	peers := testkit.NewFakePeers()
	peers.Answer("/artifacts/api/mirror/gc/sweep", testkit.OkAnswer(`{"dryRun":false,"pins":{"supplied":false,"images":0},"types":[],"blobs":{"unlinked":1,"reclaimedBytes":1000}}`))
	proc := gc.New(config.ShippedDefaults("").Gc)
	rc := process.NewRunContext("run-1", false, peers)
	failMsg := "answered 503"
	rc.RecordFailure(gc.StepPinsMirrorImages, &failMsg)

	var step process.StepDefinition
	for _, s := range proc.Steps() {
		if s.ID == gc.StepMirrorSweep {
			step = s
			break
		}
	}
	res := step.Body(context.Background(), rc)
	if res.Status != process.StatusSucceeded {
		t.Fatalf("mirror.sweep status = %s, err = %v", res.Status, res.Error)
	}
	call, ok := peers.LastCall("/artifacts/api/mirror/gc/sweep")
	if !ok || call.Body == nil || *call.Body != `{"dryRun":false}` {
		t.Fatalf("expected body without pins, got %+v", call)
	}
	if res.Summary == nil || !strings.Contains(*res.Summary, "sent without image pins (pins.mirror-images failed: answered 503)") {
		t.Fatalf("unexpected summary: %v", res.Summary)
	}

	// Also test pins.mirror-images returning 503 -> FAILED.
	var pinStep process.StepDefinition
	for _, s := range proc.Steps() {
		if s.ID == gc.StepPinsMirrorImages {
			pinStep = s
			break
		}
	}
	failPeers := testkit.NewFakePeers()
	failPeers.Answer("/maintenance/api/pins/images", testkit.StatusAnswer(503, `{}`))
	fastCfg := config.ShippedDefaults("").Gc
	fastCfg.PinsRetryAttempts = 1
	fastCfg.PinsRetryDelay = time.Millisecond
	fastProc := gc.New(fastCfg)
	for _, s := range fastProc.Steps() {
		if s.ID == gc.StepPinsMirrorImages {
			pinStep = s
			break
		}
	}
	pinRes := pinStep.Body(context.Background(), process.NewRunContext("run-2", true, failPeers))
	if pinRes.Status != process.StatusFailed {
		t.Fatalf("expected pins.mirror-images FAILED on 503, got %s", pinRes.Status)
	}
}

func TestServiceClientsRefusesEmptyClaims(t *testing.T) {
	peers := testkit.NewFakePeers()
	proc := gc.New(config.ShippedDefaults("").Gc)
	rc := process.NewRunContext("run-1", false, peers)
	empty := json.RawMessage(`{"claims":[]}`)
	s := string(empty)
	rc.Record(gc.StepClaimsIdpClients, empty, &s)

	var step process.StepDefinition
	for _, st := range proc.Steps() {
		if st.ID == gc.StepIdpServiceClients {
			step = st
			break
		}
	}
	res := step.Body(context.Background(), rc)
	if res.Status != process.StatusFailed {
		t.Fatalf("expected FAILED refusal, got %s", res.Status)
	}
	if peers.CallsTo("/idp/api/gc/service-clients") != 0 {
		t.Fatalf("expected no peer call on empty claims")
	}
	_ = peer.TargetIdp
}
