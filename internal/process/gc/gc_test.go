package gc_test

import (
	"context"
	"encoding/json"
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

func TestReadPinExhausted503FailsWithAttemptDetail(t *testing.T) {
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
}

func TestArtifactsSweepReportsAbortedAndRefusedAndWarnings(t *testing.T) {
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
