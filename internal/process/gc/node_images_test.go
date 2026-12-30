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

func ago(d time.Duration) *time.Time { t := time.Now().Add(-d); return &t }

// readNodes runs pins.node-images once, without a second attempt.
func readNodes(t *testing.T, peers *testkit.FakePeers) (process.StepResult, gc.NodesAnswer) {
	t.Helper()
	res := gc.ReadNodesImages(context.Background(), peers, 1, 0, nil, nil)
	var out gc.NodesAnswer
	if res.Status == process.StatusSucceeded {
		if err := json.Unmarshal(res.Answer.RawJSON, &out); err != nil {
			t.Fatal(err)
		}
	}
	return res, out
}

func tagsOf(a gc.NodesAnswer) []string {
	out := []string{}
	for _, p := range a.Pins {
		out = append(out, p.Image+":"+p.Version)
	}
	return out
}

func TestTheImagesOfTheNodesAreKeptByTagAndDigest(t *testing.T) {
	peers := testkit.NewFakePeers()
	peers.Answer(pAgentImages, testkit.OkAnswer(`{"pins":[]}`))
	peers.AnswerNodes(
		testkit.ANode("platform",
			testkit.NodeImage("registry.qits.example.org/qits/workspace", "2026.1", nodeDigest("1")),
			testkit.NodeImage("registry.qits.example.org/qits/tools", "<none>", nodeDigest("2")),
			testkit.NodeImage("registry.qits.example.org/hub/library/postgres", "18.4", nodeDigest("3")),
			testkit.NodeImage("postgres", "18.4", nodeDigest("4")),
			`"id":"`+nodeDigest("5")+`","repository":"registry.qits.example.org/qits/built","tag":"","digest":null`,
		),
		testkit.ANode("laptop", testkit.NodeImage("registry.qits.example.org/qits/workspace", "2026.1", nodeDigest("1"))),
	)
	res, got := readNodes(t, peers)
	if res.Status != process.StatusSucceeded {
		t.Fatalf("%s %q", res.Status, str(res.Error))
	}
	if want := []string{"hub/library/postgres:18.4", "qits/nodes-control:2026.1230.24044", "qits/workspace:2026.1"}; !slices.Equal(tagsOf(got), want) {
		t.Errorf("tags = %v, want %v", tagsOf(got), want)
	}
	if want := []string{nodeDigest("1"), nodeDigest("2"), nodeDigest("3"), nodeDigest("4"), nodeDigest("5")}; !slices.Equal(got.Digests, want) {
		t.Errorf("digests = %v", got.Digests)
	}
	if want := "3 images by tag and 5 by digest on 2 nodes"; str(res.Summary) != want {
		t.Errorf("summary = %q, want %q", str(res.Summary), want)
	}
}

// Which list of a node counts, and which stops the deletion.
func TestAnOldOrMissingListOfANodeStopsTheDeletion(t *testing.T) {
	image := testkit.NodeImage("registry.qits.example.org/qits/app", "1", nodeDigest("1"))
	with := func(change func(*testkit.Node)) testkit.Node {
		n := testkit.ANode("laptop", image)
		change(&n)
		return n
	}
	away := func(n *testkit.Node) {
		n.LastContactAt, n.DockerReportedAt, n.Looked = ago(72*time.Hour), ago(72*time.Hour), ago(73*time.Hour)
	}
	// The agent has just started: its list has one image, its clean-up found two.
	partial := func(n *testkit.Node) {
		n.Found = []string{image, testkit.NodeImage("registry.qits.example.org/qits/previous", "1", nodeDigest("7"))}
	}
	const lacks = "it lacks 1 that its clean-up found, such as registry.qits.example.org/qits/previous:1"
	empty := func(n *testkit.Node) { n.Images, n.Found, n.Looked = nil, nil, nil }
	for name, c := range map[string]struct {
		node    testkit.Node
		reading string // "" is a refusal
		says    string
		tag     bool // its image is kept
	}{
		"there":                        {testkit.ANode("laptop", image), gc.ReadingNow, "", true},
		"there, looked and found none": {testkit.ANode("laptop"), gc.ReadingNow, "", false},
		"away for days":                {with(away), gc.ReadingLastKnown, "laptop is away, as last known at ", true},
		"away while Docker was silent": {with(func(n *testkit.Node) { away(n); n.Docker = false }), gc.ReadingLastKnown, "laptop is away", true},
		"never joined":                 {testkit.Node{Name: "laptop"}, gc.ReadingNever, "never listed its images", false},
		"joined long ago, never told":  {testkit.Node{Name: "laptop", JoinedAt: ago(90 * time.Hour), LastContactAt: ago(25 * time.Hour)}, gc.ReadingNever, "never listed", false},
		"no Docker":                    {with(func(n *testkit.Node) { empty(n); n.Docker = false }), gc.ReadingNoDocker, "laptop has no Docker", false},

		"joined just now":             {testkit.Node{Name: "laptop", JoinedAt: ago(time.Minute), LastContactAt: ago(time.Second)}, "", "has not said yet which images it has", false},
		"agent restarted":             {with(empty), "", "has not listed its images yet", false},
		"looked, found some, no list": {with(func(n *testkit.Node) { n.Images = nil }), "", "has not listed its images yet", false},
		"Docker is silent":            {with(func(n *testkit.Node) { n.Docker = false }), "", "its Docker does not answer its agent", false},
		"Docker silent after a look":  {with(func(n *testkit.Node) { n.Docker, n.Images = false, nil }), "", "its Docker does not answer its agent", false},
		"old report":                  {with(func(n *testkit.Node) { n.DockerReportedAt = ago(6 * time.Minute) }), "", "last said at ", false},
		"looks fail":                  {with(func(n *testkit.Node) { n.Looked = ago(61 * time.Minute) }), "", "last looked at its images at ", false},
		"never looked":                {with(func(n *testkit.Node) { n.Looked = nil }), "", "has not said when it looked", false},
		"incomplete list":             {with(partial), "", lacks, false},
		"away, incomplete list":       {with(func(n *testkit.Node) { away(n); partial(n) }), "", lacks, false},
		"no report, incomplete":       {with(func(n *testkit.Node) { partial(n); n.DockerReportedAt = nil }), "", lacks, false},
		"away without a list":         {with(func(n *testkit.Node) { away(n); empty(n) }), "", "its images are not known", false},
	} {
		t.Run(name, func(t *testing.T) {
			peers := testkit.NewFakePeers()
			peers.Answer(pAgentImages, testkit.OkAnswer(`{"pins":[]}`))
			peers.AnswerNodes(c.node, testkit.ANode("platform", testkit.NodeImage("registry.qits.example.org/qits/other", "2", nodeDigest("2"))))
			res, got := readNodes(t, peers)
			if c.reading == "" {
				if res.Status != process.StatusFailed || !strings.Contains(str(res.Error), "node laptop") || !strings.Contains(str(res.Error), c.says) ||
					!strings.HasSuffix(str(res.Error), "nothing in the registry is deleted") {
					t.Fatalf("%s %q", res.Status, str(res.Error))
				}
				return
			}
			if res.Status != process.StatusSucceeded || got.Nodes[0].Reading != c.reading || !strings.Contains(str(res.Summary), c.says) {
				t.Fatalf("%s %q %q %+v", res.Status, str(res.Error), str(res.Summary), got.Nodes)
			}
			if slices.Contains(tagsOf(got), "qits/app:1") != c.tag || !slices.Contains(tagsOf(got), "qits/other:2") {
				t.Errorf("tags = %v", tagsOf(got))
			}
		})
	}
}

// Since nodes-154 the list has a time, and only that says how old it is (qits-5958). The clean-up of the node says something
// else in each of these. The cases above are the answers of a nodes-control from before.
func TestOnlyItsOwnTimeSaysHowOldAListIs(t *testing.T) {
	image := testkit.NodeImage("registry.qits.example.org/qits/app", "1", nodeDigest("1"))
	timed := func(at *time.Time, change func(*testkit.Node), images ...string) testkit.Node {
		n := testkit.ANode("laptop", images...)
		n.Timed, n.ListedAt = true, at
		if change != nil {
			change(&n)
		}
		return n
	}
	away := func(n *testkit.Node) { n.LastContactAt, n.DockerReportedAt = ago(72*time.Hour), ago(72*time.Hour) }
	removed := func(n *testkit.Node) { away(n); n.JoinedAt, n.Looked, n.Found = nil, nil, nil }
	for name, c := range map[string]struct {
		node    testkit.Node
		reading string // "" is a refusal
		says    string
		tag     bool
	}{
		"fresh, and the clean-up looked long ago": {timed(ago(time.Minute), func(n *testkit.Node) { n.Looked = ago(5 * time.Hour) }, image), gc.ReadingNow, "", true},
		"fresh, and the clean-up never looked":    {timed(ago(time.Minute), func(n *testkit.Node) { n.Looked, n.Found = nil, nil }, image), gc.ReadingNow, "", true},
		"fresh without images, no clean-up yet":   {timed(ago(time.Minute), func(n *testkit.Node) { n.Looked = nil }), gc.ReadingNow, "", false},
		"away":                                    {timed(ago(73*time.Hour), away, image), gc.ReadingLastKnown, "laptop is away", true},
		"removed within a day":                    {timed(ago(73*time.Hour), removed, image), gc.ReadingLastKnown, "laptop is away", true},
		"removed longer ago":                      {timed(nil, removed), gc.ReadingNever, "never listed its images", false},
		"no Docker":                               {timed(nil, func(n *testkit.Node) { n.Docker, n.Looked = false, nil }), gc.ReadingNoDocker, "has no Docker", false},

		"old, and the clean-up just looked":                     {timed(ago(21*time.Minute), nil, image), "", "last looked at its images at ", false},
		"old without images":                                    {timed(ago(21*time.Minute), nil), "", "last looked at its images at ", false},
		"no list, and the clean-up found none":                  {timed(nil, nil), "", "has not listed its images yet", false},
		"no list, away, the clean-up found none":                {timed(nil, away), "", "its images are not known", false},
		"nearly old":                                            {timed(ago(19*time.Minute), nil, image), gc.ReadingNow, "", true},
		"no list, and the last report is of the machine before": {timed(nil, func(n *testkit.Node) { n.JoinedAt, n.DockerReportedAt = ago(time.Minute), ago(2*time.Minute) }), "", "has not said yet which images it has", false},
		"no list, joined just now":                              {timed(nil, func(n *testkit.Node) { n.JoinedAt, n.DockerReportedAt = ago(time.Minute), nil }), "", "has not said yet which images it has", false},
		"incomplete": {timed(ago(time.Minute), func(n *testkit.Node) {
			n.Found = append(slices.Clone(n.Found), testkit.NodeImage("registry.qits.example.org/qits/previous", "1", nodeDigest("7")))
		}, image), "", "it lacks 1 that its clean-up found", false},
		"Docker is silent since a look, no images": {timed(ago(time.Minute), func(n *testkit.Node) { n.Docker = false }), "", "its Docker does not answer its agent", false},
	} {
		t.Run(name, func(t *testing.T) {
			peers := testkit.NewFakePeers()
			peers.Answer(pAgentImages, testkit.OkAnswer(`{"pins":[]}`))
			peers.AnswerNodes(c.node)
			res, got := readNodes(t, peers)
			if c.reading == "" {
				if res.Status != process.StatusFailed || !strings.Contains(str(res.Error), c.says) || !strings.HasSuffix(str(res.Error), "nothing in the registry is deleted") {
					t.Fatalf("%s %q %q", res.Status, str(res.Error), str(res.Summary))
				}
				return
			}
			if res.Status != process.StatusSucceeded || got.Nodes[0].Reading != c.reading || !strings.Contains(str(res.Summary), c.says) || slices.Contains(tagsOf(got), "qits/app:1") != c.tag {
				t.Fatalf("%s %q %q %+v", res.Status, str(res.Error), str(res.Summary), got)
			}
			if at := got.Nodes[0].LookedAt; (at == nil) != (c.node.ListedAt == nil) || at != nil && !at.Equal(*c.node.ListedAt) {
				t.Errorf("the reading says it looked at %v", at)
			}
		})
	}
	peers := testkit.NewFakePeers()
	peers.AnswerNodes(timed(ago(time.Minute), nil, image))
	peers.Answer(gc.NodeImagesPath("id-of-laptop"), testkit.OkAnswer(`{"lookedAt":"yesterday","images":[]}`))
	if res, _ := readNodes(t, peers); res.Status != process.StatusFailed || !strings.Contains(str(res.Error), "'lookedAt' that is no time") {
		t.Errorf("%s %q", res.Status, str(res.Error))
	}
}

// The answers are recordings of nodes-control with nodes-154 (golden-masters/a-removed-node-whose-machine-had-images-asked-by-an-admin
// there), with more names and reasons. The pact has none of it.
func TestTheAnswersOfNodesControl154(t *testing.T) {
	const id = "sha256:8f434346648f6b96df89dda901c5176b10a6d83961dd3c1ac88b59b2dc327aa4"
	peers := healthyPeers()
	n := testkit.ANode("laptop")
	n.JoinedAt, n.Looked = nil, nil
	peers.AnswerNodes(n)
	peers.Answer(gc.NodeImagesPath("id-of-laptop"), testkit.OkAnswer(`{"lookedAt":"2026-01-01T00:00:00Z","removedAt":"2026-01-01T00:00:00Z","images":[{"id":"`+id+`",
	  "repository":"registry.qits.example.org/qits/example","tag":"1","digest":"`+id+`",
	  "tags":["registry.qits.example.org/qits/example:1","registry.qits.example.org/qits/example:latest","registry.qits.example.org:5000/qits/other:2","example:3","broken"],
	  "digests":["registry.qits.example.org/qits/example@`+id+`","registry.qits.example.org/qits/other@`+nodeDigest("6")+`","broken"],
	  "sizeBytes":104857600,"createdAt":"2026-01-01T00:00:00Z","containers":1}]}`))
	pin := func(image, version, reason string) string {
		return `{"image":"` + image + `","version":"` + version + `","targets":[{"name":"laptop"` + reason + `}]}`
	}
	peers.Answer(pAgentImages, testkit.OkAnswer(`{"generatedAt":"2026-01-01T00:00:00Z","pins":[`+strings.Join([]string{
		pin("qits/app", "1", `,"reason":"PINNED"`), pin("qits/app", "2", `,"reason":"RUNNING"`), pin("qits/app", "3", `,"reason":"ROLLBACK"`),
		pin("qits/app", "4", `,"reason":"REMOVED"`), pin("qits/app", nodeDigest("7"), `,"reason":"REMOVED"`), pin("qits/app", "5", `,"reason":"SOMETHING_NEW"`), pin("qits/app", "6", ""),
	}, ",")+`]}`))
	runGcWith(t, nodesAlone(), peers, false)
	sent := sentTo(t, peers, pPlan).Pins.NodeImages
	if sent == nil {
		t.Fatal("no images of the nodes")
	}
	var tags []string
	for _, p := range sent.Pins {
		tags = append(tags, p.Image+":"+p.Version)
	}
	want := []string{"qits/app:1", "qits/app:2", "qits/app:3", "qits/app:4", "qits/app:5", "qits/app:6", "qits/example:1", "qits/example:latest", "qits/nodes-control:2026.1230.24044", "qits/other:2"}
	if !slices.Equal(tags, want) {
		t.Errorf("tags %v\nwant %v", tags, want)
	}
	if want := []string{nodeDigest("6"), nodeDigest("7"), id}; !slices.Equal(sent.Digests, want) {
		t.Errorf("digests %v\nwant %v", sent.Digests, want)
	}
}

// pins.agent-images reads the pins once, and the lists can come minutes later. A node that joins again or is deleted in
// between moves its images from its list to the pins.
func TestImagesThatMoveToThePinsMeanwhileAreKept(t *testing.T) {
	other := testkit.ANode("platform", testkit.NodeImage("registry.qits.example.org/qits/other", "2", nodeDigest("2")))
	const before, moved = `{"pins":[]}`, `{"pins":[{"image":"qits/app","version":"1","targets":[{"name":"laptop","reason":"REMOVED"}]},{"image":"qits/app","version":"%d","targets":[{"name":"laptop","reason":"REMOVED"}]}]}`
	later := testkit.OkAnswer(strings.Replace(moved, "%d", nodeDigest("1"), 1))
	for name, c := range map[string]struct {
		nodes func(*testkit.FakePeers)
		last  testkit.ScriptedAnswer
		fails string
	}{
		"joined again": {func(p *testkit.FakePeers) {
			again := testkit.ANode("laptop", testkit.NodeImage("registry.qits.example.org/qits/new", "3", nodeDigest("3")))
			again.Timed, again.ListedAt = true, ago(time.Second)
			p.AnswerNodes(again, other)
			// The first look at the lists finds none of the new machine yet, and the old one is gone.
			p.AnswerSequence(gc.NodeImagesPath("id-of-laptop"), testkit.OkAnswer(`{"lookedAt":null,"removedAt":null,"images":[]}`),
				testkit.OkAnswer(`{"lookedAt":"`+time.Now().UTC().Format(time.RFC3339)+`","removedAt":null,"images":[{`+again.Images[0]+`}]}`))
		}, later, ""},
		"deleted":                         {func(p *testkit.FakePeers) { p.AnswerNodes(other) }, later, ""},
		"deleted, and the pins are gone":  {func(p *testkit.FakePeers) { p.AnswerNodes(other) }, testkit.StatusAnswer(500, `{}`), "answered 500"},
		"deleted, and the pins are wrong": {func(p *testkit.FakePeers) { p.AnswerNodes(other) }, testkit.OkAnswer(`{"pins":null}`), "without a 'pins' array"},
	} {
		t.Run(name, func(t *testing.T) {
			peers := healthyPeers()
			c.nodes(peers)
			peers.AnswerSequence(pAgentImages, testkit.OkAnswer(before), c.last)
			results := runGcWith(t, nodesAlone(), peers, false).steps
			res := results[gc.StepPinsNodeImages]
			if c.fails != "" {
				if res.Status != process.StatusFailed || !strings.Contains(str(res.Error), c.fails) || results[gc.StepArtifactsSweep].Skip != process.SkipFailure || peers.CallsTo(pSweep) != 0 {
					t.Errorf("%s %q, swept %d times", res.Status, str(res.Error), peers.CallsTo(pSweep))
				}
				return
			}
			if res.Status != process.StatusSucceeded {
				t.Fatalf("%s %q", res.Status, str(res.Error))
			}
			raw, err := json.Marshal(sentTo(t, peers, pPlan).Pins.NodeImages)
			if err != nil || !strings.Contains(string(raw), `{"image":"qits/app","version":"1"}`) || !strings.Contains(string(raw), nodeDigest("1")) {
				t.Errorf("the plan got %s", raw)
			}
		})
	}
}

// What a machine had before its node joined again, and the agent that a node is to install, need no Docker there.
func TestANodeWithoutDockerHasOnlyWhatRunsInDocker(t *testing.T) {
	for reason, c := range map[string]struct {
		pin   string
		stops bool
	}{
		"a removed machine": {`"image":"qits/app","version":"1","targets":[{"name":"laptop","reason":"REMOVED"}]`, false},
		"the next agent":    {`"image":"qits/nodes-control","version":"1","targets":[{"name":"laptop","reason":"PINNED"}]`, false},
		"a running service": {`"image":"qits/nodes-control","version":"1","targets":[{"name":"laptop","reason":"RUNNING"}]`, true},
		"a way back":        {`"image":"qits/app","version":"1","targets":[{"name":"laptop","reason":"ROLLBACK"}]`, true},
		"an unknown reason": {`"image":"qits/app","version":"1","targets":[{"name":"laptop","reason":"SOMETHING_NEW"}]`, true},
	} {
		peers := testkit.NewFakePeers()
		n := testkit.ANode("laptop")
		n.Docker, n.Looked, n.Timed = false, nil, true
		peers.AnswerNodes(n)
		peers.Answer(pAgentImages, testkit.OkAnswer(`{"pins":[{`+c.pin+`}]}`))
		if res, _ := readNodes(t, peers); (res.Status == process.StatusFailed) != c.stops {
			t.Errorf("%s: %s %q", reason, res.Status, str(res.Error))
		}
	}
}

// A node that says it has no Docker, but is to run containers, has a silent one.
func TestANodeWithContainersAndNoDockerStopsTheDeletion(t *testing.T) {
	peers := testkit.NewFakePeers()
	n := testkit.ANode("laptop")
	n.Docker, n.Looked = false, nil
	peers.AnswerNodes(n)
	peers.Answer(pAgentImages, testkit.OkAnswer(`{"pins":[{"image":"qits/app","version":"1","targets":[{"name":"laptop","reason":"PINNED"}]}]}`))
	if res, _ := readNodes(t, peers); res.Status != process.StatusFailed || !strings.Contains(str(res.Error), "laptop has containers") {
		t.Fatalf("%s %q", res.Status, str(res.Error))
	}
}

// Every part of the answer is needed, and is asked again only while nodes-control is not ready.
func TestASilentNodesControlGivesNoImages(t *testing.T) {
	for _, path := range []string{gc.NodesPath, gc.AgentPinsPath, pAgentImages, gc.NodeImagesPath("id-of-laptop"), gc.NodeCleanupPath("id-of-laptop")} {
		for _, c := range []struct {
			answer testkit.ScriptedAnswer
			asks   int
		}{
			{testkit.ScriptedAnswer{Error: "connection refused"}, 1}, {testkit.StatusAnswer(500, `{}`), 1},
			{testkit.OkAnswer(`[]`), 1}, {testkit.OkAnswer(`"no"`), 1}, {testkit.StatusAnswer(503, `{}`), 3},
		} {
			peers := testkit.NewFakePeers()
			peers.Answer(pAgentImages, testkit.OkAnswer(`{"pins":[]}`))
			peers.AnswerNodes(testkit.ANode("laptop", testkit.NodeImage("registry.qits.example.org/qits/app", "1", nodeDigest("1"))))
			peers.Answer(path, c.answer)
			res := gc.ReadNodesImages(context.Background(), peers, 3, time.Second, func(context.Context, time.Duration) error { return nil }, nil)
			if res.Status != process.StatusFailed || peers.CallsTo(path) != c.asks {
				t.Errorf("%s answering %+v: %s after %d asks", path, c.answer, res.Status, peers.CallsTo(path))
			}
		}
	}
}

// An agent that has just started lists its images some seconds later: the step waits for it.
func TestTheImagesOfAFreshAgentAreAskedAgain(t *testing.T) {
	peers := testkit.NewFakePeers()
	peers.Answer(pAgentImages, testkit.OkAnswer(`{"pins":[]}`))
	peers.AnswerNodes(testkit.ANode("laptop", testkit.NodeImage("registry.qits.example.org/qits/app", "1", nodeDigest("1"))))
	list := `{"images":[{` + testkit.NodeImage("registry.qits.example.org/qits/app", "1", nodeDigest("1")) + `}]}`
	peers.AnswerSequence(gc.NodeImagesPath("id-of-laptop"), testkit.OkAnswer(`{"images":[]}`), testkit.OkAnswer(list))
	res := gc.ReadNodesImages(context.Background(), peers, 6, time.Second, func(context.Context, time.Duration) error { return nil }, nil)
	if res.Status != process.StatusSucceeded || !strings.HasSuffix(str(res.Summary), "(after 2 attempts)") {
		t.Fatalf("%s %q %q", res.Status, str(res.Error), str(res.Summary))
	}
}

// An agent that has just started does not list an image without a name any more. That is no incomplete list, and
// the image is kept.
func TestANamelessImageThatIsNotListedIsKept(t *testing.T) {
	peers := testkit.NewFakePeers()
	peers.Answer(pAgentImages, testkit.OkAnswer(`{"pins":[]}`))
	n := testkit.ANode("laptop", testkit.NodeImage("registry.qits.example.org/qits/app", "1", nodeDigest("1")))
	n.Found = append(slices.Clone(n.Found), testkit.NodeImage("<none>", "<none>", nodeDigest("8")))
	peers.AnswerNodes(n)
	res, got := readNodes(t, peers)
	if res.Status != process.StatusSucceeded || !slices.Contains(got.Digests, nodeDigest("8")) {
		t.Fatalf("%s %q %v", res.Status, str(res.Error), got.Digests)
	}
}

type registryPins struct {
	Pins struct {
		RunnerImages json.RawMessage `json:"runnerImages"`
		NodeImages   *struct {
			Pins []struct {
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

func nodesAlone() config.GcConfig {
	cfg := config.ShippedDefaults("").Gc
	cfg.RunnerBuildersEnabled = false
	return cfg
}

// bothLists is the way back: what qits-system says is in use keeps an image too.
func bothLists() config.GcConfig {
	cfg := config.ShippedDefaults("").Gc
	cfg.ImagesInUseFrom = config.ImagesInUseFromBoth
	return cfg
}

// As shipped, the sweep keeps by the images of the nodes alone, and the runners' own builders are still cleaned.
func TestAsShippedTheSweepKeepsByTheNodesAlone(t *testing.T) {
	peers := healthyPeers()
	peers.Answer(pPlan, planOf(true, "", ""))
	results := runGcWith(t, config.ShippedDefaults("").Gc, peers, false).steps
	for _, path := range []string{pPlan, pSweep} {
		if sent := sentTo(t, peers, path); sent.Pins.RunnerImages != nil || sent.Pins.NodeImages == nil || !slices.Contains(sent.Pins.NodeImages.Digests, nodeDigest("1")) {
			t.Errorf("%s got %+v", path, sent)
		}
	}
	for _, id := range []string{gc.StepPinsComparison, gc.StepArtifactsSweep, gc.StepContainersBuildCache} {
		if res := results[id]; res.Status != process.StatusSucceeded {
			t.Errorf("%s: %s %q", id, res.Status, str(res.Error))
		}
	}
}

// On the way back a sweep keeps by both lists.
func TestWithBothTheSweepKeepsByBothLists(t *testing.T) {
	peers := healthyPeers()
	runGc(t, peers, false)
	for _, path := range []string{pPlan, pSweep} {
		sent := sentTo(t, peers, path)
		if !strings.Contains(string(sent.Pins.RunnerImages), "qits-network-access-goservice") {
			t.Errorf("%s: no images in use of qits-system: %s", path, sent.Pins.RunnerImages)
		}
		if sent.Pins.NodeImages == nil || !slices.Contains(sent.Pins.NodeImages.Digests, nodeDigest("1")) || !slices.Contains(sent.Pins.NodeImages.Digests, "sha256:0fad6e69c2220e61bb2c087722adfc090110961c6a47712221aaf702ccec72a0") {
			t.Errorf("%s: not the images of the nodes and the agents: %+v", path, sent.Pins.NodeImages)
		}
	}
}

// Criterion 2: with both switches set, the clean-up runs through without qits-system. Only the comparison asks
// for it, once in a run.
func TestFromTheNodesAloneNothingNeedsQitsSystem(t *testing.T) {
	peers := healthyPeers()
	peers.Answer(gc.NodeResourcesPath, testkit.OkAnswer(`[{"target":"laptop","state":"current","ageSeconds":5,"fileSystems":[{"mountPoint":"/","sizeBytes":250000000000,"usedBytes":1,"availableBytes":138000000000}]},{"target":"spare","state":"missing","ageSeconds":null,"fileSystems":[]}]`))
	for _, path := range []string{pRunnerPins, pImagesInUse, gc.TargetsPath} {
		peers.Answer(path, testkit.ScriptedAnswer{Error: "qits-system is gone", Unreached: true})
	}
	results := runGcWith(t, nodesAlone(), peers, false).steps
	for id, res := range results {
		if res.Status == process.StatusFailed || res.Skip == process.SkipFailure {
			t.Errorf("%s: %s %q", id, res.Status, str(res.Error))
		}
	}
	if n := peers.CallsTo(pRunnerPins); n != 1 || peers.CallsTo(pImagesInUse)+peers.CallsTo(gc.TargetsPath) != 0 {
		t.Errorf("qits-system was asked %d times for the runners, and for more", n)
	}
	if res := results[gc.StepPinsComparison]; res.Skip != process.SkipPolicy || !strings.Contains(str(res.Error), "qits-system is gone") {
		t.Errorf("the comparison: %s %q", res.Status, str(res.Error))
	}
	if res := runGcWith(t, nodesAlone(), peers, true).steps[gc.StepPinsComparison]; res.Skip != process.SkipPolicy {
		t.Errorf("the comparison of a dry run: %s %q", res.Status, str(res.Error))
	}
	asked := peers.CallsTo(pRunnerPins) + peers.CallsTo(pImagesInUse)
	if sent := sentTo(t, peers, pSweep); sent.Pins.RunnerImages != nil || sent.Pins.NodeImages == nil {
		t.Errorf("the sweep got %+v", sent)
	}
	if got := str(results[gc.StepUsageBefore].Summary); got != "laptop: / 138.0 GB of 250.0 GB free; spare: no figures" {
		t.Errorf("usage = %q", got)
	}

	cleanup := gc.NewArtifactsCleanup(nodesAlone(), peers)
	peers.Answer(gc.ArtifactsRepositoriesPath, testkit.OkAnswer(`{}`))
	cleanup.Repositories(context.Background())
	if sent := sentTo(t, peers, gc.ArtifactsRepositoriesPath); sent.Pins.NodeImages == nil || peers.CallsTo(pRunnerPins)+peers.CallsTo(pImagesInUse) != asked {
		t.Errorf("the listing got %+v", sent)
	}
}

// After the switch a real run compares too, while qits-system answers: an image that it says is in use and that
// the nodes alone would let go stops the sweep. Without such an image the sweep runs.
func TestFromTheNodesAloneTheComparisonGuardsTheSweep(t *testing.T) {
	const kept = `{"repository":"qits","identity":"qits-system-runner-go:2026.1222.203357","rule":"newest"},{"repository":"qits","identity":"qits-system-runner:2026.1222.221317","rule":"newest"}`
	for name, c := range map[string]struct {
		dead  string
		swept int
	}{"all kept": {"", 1}, "one lost": {`{"repository":"qits","identity":"lost:1","rule":"superseded"}`, 0}} {
		t.Run(name, func(t *testing.T) {
			peers := healthyPeers()
			peers.Answer(pPlan, planOf(true, kept, c.dead))
			if c.dead != "" {
				peers.Answer(pImagesInUse, testkit.OkAnswer(`{"pins":[{"image":"qits/lost","version":"1","targets":["localhost"]}],"digests":[],"targets":[]}`))
			}
			results := runGcWith(t, nodesAlone(), peers, false).steps
			res, sweep := results[gc.StepPinsComparison], results[gc.StepArtifactsSweep]
			if peers.CallsTo(pSweep) != c.swept {
				t.Fatalf("swept %d times; comparison %s %q, sweep %s %q", peers.CallsTo(pSweep), res.Status, str(res.Error), sweep.Status, str(sweep.Error))
			}
			if c.dead == "" {
				if res.Status != process.StatusSucceeded || !strings.Contains(str(res.Summary), "only of qits-system") {
					t.Errorf("%s %q", res.Status, str(res.Summary))
				}
				return
			}
			if res.Status != process.StatusFailed || !strings.Contains(str(res.Error), "qits/lost:1 is in use and would be deleted") || sweep.Skip != process.SkipFailure {
				t.Errorf("%s %q, sweep %s", res.Status, str(res.Error), sweep.Status)
			}
		})
	}
}

// A qits-system that is there and cannot say what is in use stops the sweep, as it does with both lists. One
// that cannot be reached stops nothing.
func TestFromTheNodesAloneAnUnsureQitsSystemStopsTheSweep(t *testing.T) {
	busy := testkit.StatusAnswer(503, `{"message":"the images in use are not known: laptop is connected, but its runner could not list its images"}`)
	gone := testkit.ScriptedAnswer{Error: "connection refused", Unreached: true}
	for name, c := range map[string]struct {
		path    string
		answer  testkit.ScriptedAnswer
		stopped bool
	}{
		"cannot be reached":        {pRunnerPins, gone, false},
		"503 of the images in use": {pImagesInUse, busy, true},
		"503 of the runners":       {pRunnerPins, busy, true},
		"403":                      {pRunnerPins, testkit.StatusAnswer(403, `{}`), true},
		"too slow":                 {pImagesInUse, testkit.ScriptedAnswer{Error: "context deadline exceeded"}, true},
		"gone in the middle":       {pImagesInUse, gone, true},
	} {
		t.Run(name, func(t *testing.T) {
			peers := healthyPeers()
			peers.Answer(pPlan, planOf(true, `{"repository":"qits","identity":"qits-system-runner-go:2026.1222.203357","rule":"newest"},{"repository":"qits","identity":"qits-system-runner:2026.1222.221317","rule":"newest"}`, ""))
			peers.Answer(c.path, c.answer)
			results := runGcWith(t, nodesAlone(), peers, false).steps
			res, sweep := results[gc.StepPinsComparison], results[gc.StepArtifactsSweep]
			if !c.stopped {
				if res.Skip != process.SkipPolicy || peers.CallsTo(pSweep) != 1 {
					t.Errorf("%s %q, swept %d times", res.Status, str(res.Error), peers.CallsTo(pSweep))
				}
				return
			}
			if res.Status != process.StatusFailed || sweep.Skip != process.SkipFailure || peers.CallsTo(pSweep) != 0 {
				t.Errorf("%s %q, swept %d times", res.Status, str(res.Error), peers.CallsTo(pSweep))
			}
		})
	}
}

// Criterion 3, in both modes: without the images of the nodes the registry deletes nothing.
func TestWithoutTheImagesOfTheNodesNothingInTheRegistryIsDeleted(t *testing.T) {
	silent := testkit.ANode("laptop")
	silent.Looked = nil
	for name, cfg := range map[string]config.GcConfig{"both": bothLists(), "nodes": nodesAlone()} {
		for what, break_ := range map[string]func(*testkit.FakePeers){
			"nodes-control does not answer": func(p *testkit.FakePeers) { p.Answer(gc.NodesPath, testkit.ScriptedAnswer{Error: "refused"}) },
			"a node has no list":            func(p *testkit.FakePeers) { p.AnswerNodes(silent) },
		} {
			t.Run(name+"/"+what, func(t *testing.T) {
				peers := healthyPeers()
				break_(peers)
				results := runGcWith(t, cfg, peers, false).steps
				if results[gc.StepPinsNodeImages].Status != process.StatusFailed || results[gc.StepArtifactsSweep].Skip != process.SkipFailure || peers.CallsTo(pSweep)+peers.CallsTo(pPlan) != 0 {
					t.Errorf("%s, sweep %s, asked %d times", results[gc.StepPinsNodeImages].Status, results[gc.StepArtifactsSweep].Status, peers.CallsTo(pSweep))
				}
				// The listing sends neither member, and qits-artifacts then refuses.
				peers.Answer(gc.ArtifactsRepositoriesPath, testkit.OkAnswer(`{}`))
				cleanup := gc.NewArtifactsCleanup(cfg, peers)
				cleanup.Sleeper = func(context.Context, time.Duration) error { return nil }
				cleanup.Repositories(context.Background())
				if sent := sentTo(t, peers, gc.ArtifactsRepositoriesPath); sent.Pins.RunnerImages != nil || sent.Pins.NodeImages != nil {
					t.Errorf("the listing got %+v", sent)
				}
			})
		}
	}
}

func planOf(executable bool, kept, dead string) testkit.ScriptedAnswer {
	return testkit.OkAnswer(`{"executable":` + map[bool]string{true: "true", false: "false"}[executable] +
		`,"pinFailures":["supplied: qits-system runner image pins: no 'runnerImages' document"],"summary":{"executable":true},"types":[{"type":"ci-baselines"},{"type":"oci-images","error":null,"kept":[` + kept + `],"dead":[` + dead + `]}]}`)
}

// Criterion 1: the comparison names every difference, and a dry run fails when an image in use would go.
func TestTheComparisonNamesEveryDifference(t *testing.T) {
	peers := healthyPeers()
	peers.Answer(pImagesInUse, testkit.OkAnswer(`{"pins":[{"image":"qits/workspace","version":"2026.1226.181428","targets":["localhost"]},
	  {"image":"qits/lost","version":"1","targets":["laptop"]},{"image":"qits/twin","version":"1","targets":["localhost"]},{"image":"qits/gone","version":"1","targets":["localhost"]}],
	  "digests":[{"image":"qits/tools","digest":"`+nodeDigest("9")+`","targets":["localhost"]},{"image":"qits/other-name","digest":"`+nodeDigest("2")+`","targets":["localhost"]}],
	  "targets":[{"name":"laptop","reading":"LAST_KNOWN"},{"name":"localhost","reading":"NOW"},{"name":"old-box","reading":"NEVER"}]}`))
	peers.AnswerNodes(testkit.ANode("localhost",
		testkit.NodeImage("registry.qits.example.org/qits/workspace", "2026.1226.181428", nodeDigest("1")),
		testkit.NodeImage("registry.qits.example.org/qits/spare", "1", nodeDigest("2"))), testkit.ANode("ws-proof", testkit.NodeImage("a", "b", nodeDigest("3"))))
	peers.Answer(pPlan, planOf(true, `{"repository":"qits","identity":"twin:1","rule":"an image that a node has"},{"repository":"qits","identity":"qits-system-runner-go:2026.1222.203357","rule":"newest"},{"repository":"qits","identity":"qits-system-runner:2026.1222.221317","rule":"newest"}`,
		`{"repository":"qits","identity":"lost:1","rule":"superseded"}`))
	res := runGc(t, peers, true).steps[gc.StepPinsComparison]
	if res.Status != process.StatusFailed {
		t.Fatalf("%s %q", res.Status, str(res.Summary))
	}
	var got gc.ImagesComparison
	if err := json.Unmarshal(res.Answer.RawJSON, &got); err != nil {
		t.Fatal(err)
	}
	verdicts := map[string]string{}
	for _, d := range got.OnlyQitsSystem {
		verdicts[d.Image] = d.Verdict
	}
	want := map[string]string{
		"qits/lost:1": gc.VerdictLost, "qits/twin:1": gc.VerdictKept, "qits/gone:1": gc.VerdictAbsent, "qits/tools@" + nodeDigest("9"): gc.VerdictUnknown,
		"qits/qits-system-runner-go:2026.1222.203357": gc.VerdictKept, "qits/qits-system-runner:2026.1222.221317": gc.VerdictKept,
	}
	if len(verdicts) != len(want) || got.InBoth != 2 {
		t.Errorf("in both %d, only qits-system %v", got.InBoth, verdicts)
	}
	for image, verdict := range want {
		if verdicts[image] != verdict {
			t.Errorf("%s: %q, want %q", image, verdicts[image], verdict)
		}
		if !strings.Contains(str(res.Summary), image) {
			t.Errorf("the summary does not name %s: %q", image, str(res.Summary))
		}
	}
	for _, image := range []string{"qits/spare:1", nodeDigest("3"), "qits/nodes-control:2026.1230.24044"} {
		if !slices.Contains(got.OnlyNodes, image) {
			t.Errorf("only the nodes: %v lacks %s", got.OnlyNodes, image)
		}
	}
	if !slices.Equal(got.TargetsNoNode, []string{"laptop", "old-box"}) || !slices.Equal(got.NodesNoTarget, []string{"ws-proof"}) {
		t.Errorf("machines: %v, %v", got.TargetsNoNode, got.NodesNoTarget)
	}
	for _, part := range []string{"qits/lost:1 is in use and would be deleted", "qits/tools@" + nodeDigest("9") + " is in use and may be deleted", "laptop has images in use and is no node"} {
		if !strings.Contains(str(res.Error), part) {
			t.Errorf("the error lacks %q: %q", part, str(res.Error))
		}
	}
	if strings.Contains(str(res.Error), "old-box") || strings.Contains(str(res.Error), "twin") {
		t.Errorf("the error names what is no problem: %q", str(res.Error))
	}

	// A real run says the same and goes on: it keeps by both lists.
	peers.AnswerSequence(pPlan, planOf(true, "", `{"repository":"qits","identity":"lost:1","rule":"superseded"}`), planOf(true, "", ""))
	real := runGc(t, peers, false).steps
	if res := real[gc.StepPinsComparison]; res.Status != process.StatusSucceeded || !strings.Contains(str(res.Summary), "qits/lost:1 (laptop) — WOULD BE DELETED") {
		t.Errorf("%s %q", res.Status, str(res.Summary))
	}
	if real[gc.StepArtifactsSweep].Status != process.StatusSucceeded {
		t.Errorf("the sweep: %s", real[gc.StepArtifactsSweep].Status)
	}
}

// The plan that judges is made from the images of the nodes alone, and only planned.
func TestTheComparisonPlansWithTheNodesAloneAndSweepsNothing(t *testing.T) {
	peers := healthyPeers()
	step := gcStep(t, gc.New(bothLists()), gc.StepPinsComparison)
	results := runGc(t, peers, true).steps
	call := results[gc.StepPinsComparison].Call
	if call == nil || !strings.HasSuffix(call.URL, pPlan) || strings.Contains(*call.Body, "runnerImages") || !strings.Contains(*call.Body, "nodeImages") {
		t.Fatalf("call = %+v", call)
	}
	if peers.CallsTo(pSweep) != 0 {
		t.Error("a dry run swept")
	}
	for _, s := range gc.New(bothLists()).Steps() {
		if slices.Contains(s.DependsOn, step.ID) {
			t.Errorf("%s depends on the comparison", s.ID)
		}
	}
}

// A qits-artifacts from before nodeImages makes no such plan: the dry run says so and is not a success.
func TestTheComparisonIsNoSuccessWithoutAPlan(t *testing.T) {
	for name, answer := range map[string]testkit.ScriptedAnswer{
		"an old qits-artifacts": planOf(false, "", ""), "a refusal": testkit.StatusAnswer(500, `{}`), "no answer": {Error: "refused"},
		"no images": testkit.OkAnswer(`{"executable":true,"types":[]}`), "a type in error": testkit.OkAnswer(`{"executable":true,"types":[{"type":"oci-images","error":"broken"}]}`),
	} {
		peers := healthyPeers()
		peers.Answer(pPlan, answer)
		if res := runGc(t, peers, true).steps[gc.StepPinsComparison]; res.Status != process.StatusFailed || !strings.Contains(str(res.Summary), "no plan with the nodes alone") {
			t.Errorf("%s: %s %q", name, res.Status, str(res.Summary))
		}
	}
}

// Every run that deletes compares after the switch, also one that a deployment started.
func TestFromTheNodesAloneADeploymentTriggeredRunCompares(t *testing.T) {
	peers := healthyPeers()
	rc := process.NewRunContext("run-1", false, peers)
	rc.Trigger = process.TriggerEvent
	res := gcStep(t, gc.New(nodesAlone()), gc.StepPinsComparison).Body(context.Background(), rc)
	if res.Skip != "" || peers.CallsTo(pRunnerPins) != 1 || peers.CallsTo(pImagesInUse) != 1 {
		t.Errorf("%s %q", res.Status, str(res.Error))
	}
}
