package gc_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/gc"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/testkit"
)

// ArtifactsCleanup reads the pins exactly as a gc run does and hands them to qits-artifacts'
// supplied-pins listing. A pin source that could not be read is ABSENT from the body and the request
// is still made; the answer is qits-artifacts' own, untouched.
func TestArtifactsCleanupRepositoriesForwardsThePinsReadNow(t *testing.T) {
	const ofNodes = `,"nodeImages":{"generatedAt":"NOW","pins":[{"image":"qits/nodes-control","version":"2026.1230.24044"}],"digests":[]}`
	cases := []struct {
		name     string
		script   func(p *testkit.FakePeers)
		wantBody string
		wantAsks int // of /maintenance/api/pins
	}{
		{"every source read",
			func(*testkit.FakePeers) {},
			`{"pins":{"deployments":{"pins":[]},"dependencies":{"repositories":[],"pins":[]},"workspaceLaunches":{"pins":[{"image":"w"}]},"projectLaunches":{"pins":[]},"runnerImages":{"pins":[]}` + ofNodes + `}}`,
			1},
		{"an unread source is absent",
			func(p *testkit.FakePeers) {
				p.Answer("/deployments/api/pins", testkit.ScriptedAnswer{Error: "qits-deployments: no route"})
			},
			`{"pins":{"dependencies":{"repositories":[],"pins":[]},"workspaceLaunches":{"pins":[{"image":"w"}]},"projectLaunches":{"pins":[]},"runnerImages":{"pins":[]}` + ofNodes + `}}`,
			1},
		{"a 503 is asked again with the configured attempts",
			func(p *testkit.FakePeers) {
				p.Answer("/maintenance/api/pins", testkit.StatusAnswer(503, `{}`))
			},
			`{"pins":{"deployments":{"pins":[]},"workspaceLaunches":{"pins":[{"image":"w"}]},"projectLaunches":{"pins":[]},"runnerImages":{"pins":[]}` + ofNodes + `}}`,
			3},
		{"the images in use are sent as runner images",
			func(p *testkit.FakePeers) {
				p.Answer("/system/api/pins", testkit.OkAnswer(`{"generatedAt":"g","pins":[{"image":"qits/r","version":"1"}]}`))
				p.Answer("/system/api/pins/images-in-use", testkit.OkAnswer(`{"generatedAt":"h","pins":[{"image":"qits/workspace","version":"2","targets":["lab"]}],"digests":[{"image":"qits/tools","digest":"sha256:c72a09fad6e69c2220e61bb2c087722adfc090110961c6a47712221aaf702cce"}],"targets":[]}`))
				p.AnswerNodes(testkit.ANode("laptop"))
			},
			`{"pins":{"deployments":{"pins":[]},"dependencies":{"repositories":[],"pins":[]},"workspaceLaunches":{"pins":[{"image":"w"}]},"projectLaunches":{"pins":[]},"runnerImages":{"digests":[{"image":"qits/tools","digest":"sha256:c72a09fad6e69c2220e61bb2c087722adfc090110961c6a47712221aaf702cce"}],"generatedAt":"g","pins":[{"image":"qits/r","version":"1"},{"image":"qits/workspace","version":"2","targets":["lab"]}]}` + ofNodes + `}}`,
			1},
		// qits-artifacts refuses a request without runnerImages and nodeImages, so the images in use are not lost.
		{"without the images in use there are no runner images",
			func(p *testkit.FakePeers) {
				p.Answer("/system/api/pins/images-in-use", testkit.StatusAnswer(500, `{"message":"boom"}`))
				p.AnswerNodes(testkit.ANode("laptop"))
			},
			`{"pins":{"deployments":{"pins":[]},"dependencies":{"repositories":[],"pins":[]},"workspaceLaunches":{"pins":[{"image":"w"}]},"projectLaunches":{"pins":[]}}}`,
			1},
		{"without the images of the agents there are no runner images",
			func(p *testkit.FakePeers) {
				p.Answer("/nodes/api/pins/images", testkit.StatusAnswer(500, `{"message":"boom"}`))
			},
			`{"pins":{"deployments":{"pins":[]},"dependencies":{"repositories":[],"pins":[]},"workspaceLaunches":{"pins":[{"image":"w"}]},"projectLaunches":{"pins":[]}}}`,
			1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			peers := testkit.NewFakePeers()
			peers.Answer("/deployments/api/pins", testkit.OkAnswer(`{"pins":[]}`))
			peers.Answer("/maintenance/api/pins", testkit.OkAnswer(`{"repositories":[],"pins":[]}`))
			peers.Answer("/workspaces/api/pins", testkit.OkAnswer(`{"pins":[{"image":"w"}]}`))
			peers.Answer("/projects/api/pins", testkit.OkAnswer(`{"pins":[]}`))
			peers.Answer("/system/api/pins", testkit.OkAnswer(`{"pins":[]}`))
			peers.Answer("/system/api/pins/images-in-use", testkit.OkAnswer(`{"pins":[],"targets":[]}`))
			peers.AnswerNodes(testkit.ANode("laptop"))
			peers.Answer("/nodes/api/pins/images", testkit.OkAnswer(`{"pins":[]}`))
			peers.Answer(gc.ArtifactsRepositoriesPath, testkit.StatusAnswer(207, `{"repositories":[{"name":"maven"}]}`))
			tc.script(peers)

			cfg := config.ShippedDefaults("").Gc
			cfg.PinsRetryAttempts = 3
			cleanup := gc.NewArtifactsCleanup(cfg, peers)
			var waits []time.Duration
			cleanup.Sleeper = func(_ context.Context, d time.Duration) error {
				waits = append(waits, d)
				return nil
			}

			now := time.Now().UTC()
			cleanup.Now = func() time.Time { return now }
			wantBody := strings.Replace(tc.wantBody, "NOW", now.Format(time.RFC3339Nano), 1)

			ex := cleanup.Repositories(context.Background())
			if ex.Call.Method != "POST" || ex.Call.URL != "http://dev-qits-artifacts:8080/artifacts/api/gc/repositories" {
				t.Fatalf("call = %+v", ex.Call)
			}
			if ex.Call.Body == nil || *ex.Call.Body != wantBody {
				t.Errorf("body\n got  %s\n want %s", str(ex.Call.Body), wantBody)
			}
			if ex.Answer.HTTPStatus == nil || *ex.Answer.HTTPStatus != 207 || str(ex.Answer.Body) != `{"repositories":[{"name":"maven"}]}` {
				t.Errorf("the answer is qits-artifacts' own: %+v", ex.Answer)
			}
			if n := peers.CallsTo("/maintenance/api/pins"); n != tc.wantAsks {
				t.Errorf("maintenance asked %d times, want %d", n, tc.wantAsks)
			}
			if len(waits) != tc.wantAsks-1 {
				t.Errorf("waited %v", waits)
			}
		})
	}
	if c := gc.NewArtifactsCleanup(config.ShippedDefaults("").Gc, nil); c.Sleeper == nil {
		t.Error("a new cleanup sleeps for real between asks")
	}
}
