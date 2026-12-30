package server_test

// Port of ArtifactsCleanupApiTest: the pins read and handed on, qits-artifacts' answer handed back
// as it came, and who may knock.

import (
	"encoding/json"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/testkit"
)

const cleanupDoor = "/orchestrator/api/artifacts/repositories"

// cleanupPins are the five pin answers, keyed by the member qits-artifacts takes each one as.
var cleanupPins = map[string]struct{ path, body string }{
	"deployments":       {"/deployments/api/pins", `{"pins":[{"applicationName":"qits-ci","shas":["abc"]}]}`},
	"dependencies":      {"/maintenance/api/pins", `{"repositories":[{"name":"qits-ci-service"}],"pins":[]}`},
	"workspaceLaunches": {"/workspaces/api/pins", `{"pins":[{"image":"qits/workspace","version":"0"}]}`},
	"projectLaunches":   {"/projects/api/pins", `{"pins":[{"image":"qits/project-agent","version":"0"}]}`},
	"runnerImages":      {"/system/api/pins", `{"pins":[{"image":"qits/qits-system-runner-go","version":"0"}]}`},
}

// cleanupListing is qits-artifacts' answer, spelled so no re-serialisation would keep it.
const cleanupListing = `{"executable":true,  "repositories":[{"repository":"daemons","reclaimableBytes":7}]}`

func scriptCleanup(env *testkit.Env) {
	for _, pin := range cleanupPins {
		env.Peers.Answer(pin.path, testkit.OkAnswer(pin.body))
	}
	env.Peers.Answer("/system/api/pins/images-in-use", testkit.OkAnswer(`{"pins":[],"targets":[]}`))
	env.Peers.AnswerNodes(testkit.ANode("laptop"))
	env.Peers.Answer("/nodes/api/pins/images", testkit.OkAnswer(`{"pins":[]}`))
	env.Peers.Answer("/artifacts/api/gc/repositories", testkit.OkAnswer(cleanupListing))
}

// sentPins returns the pins object of the one body sent to qits-artifacts.
func sentPins(t *testing.T, env *testkit.Env) map[string]json.RawMessage {
	t.Helper()
	if n := env.Peers.CallsTo("/artifacts/api/gc/repositories"); n != 1 {
		t.Fatalf("qits-artifacts was asked %d times", n)
	}
	call, _ := env.Peers.LastCall("/artifacts/api/gc/repositories")
	if call.Method != http.MethodPost || call.Body == nil || !strings.HasPrefix(call.URL, "http://dev-qits-") {
		t.Fatalf("call = %+v", call)
	}
	var sent struct {
		Pins map[string]json.RawMessage `json:"pins"`
	}
	if err := json.Unmarshal([]byte(*call.Body), &sent); err != nil {
		t.Fatalf("body %q: %v", *call.Body, err)
	}
	return sent.Pins
}

func sameJSON(t *testing.T, a, b string) bool {
	t.Helper()
	var x, y any
	if json.Unmarshal([]byte(a), &x) != nil || json.Unmarshal([]byte(b), &y) != nil {
		return false
	}
	ja, _ := json.Marshal(x)
	jb, _ := json.Marshal(y)
	return string(ja) == string(jb)
}

func TestJavaArtifactsCleanupApi(t *testing.T) {
	env := testkit.Start(t)
	admin := env.Idp.Mint(t, "operator", "qits:admin")

	t.Run("theListingReadsEveryPinAndAnswersQitsArtifactsTextVerbatim", func(t *testing.T) {
		env.Reset(t)
		scriptCleanup(env)
		resp := doReq(t, http.MethodGet, env.URL+cleanupDoor, admin, "")
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != 200 || resp.Header.Get("Content-Type") != "application/json" || string(body) != cleanupListing {
			t.Fatalf("got %d %s %q", resp.StatusCode, resp.Header.Get("Content-Type"), body)
		}
		pins := sentPins(t, env)
		members := []string{}
		for k := range pins {
			members = append(members, k)
		}
		slices.Sort(members)
		if !slices.Equal(members, []string{"dependencies", "deployments", "nodeImages", "projectLaunches", "runnerImages", "workspaceLaunches"}) {
			t.Fatalf("members = %v", members)
		}
		for member, pin := range cleanupPins {
			if !sameJSON(t, string(pins[member]), pin.body) {
				t.Fatalf("%s sent %s, want %s", member, pins[member], pin.body)
			}
		}
		if _, ok := pins["ciDaemon"]; ok {
			t.Fatal("the retired qits-ci member is sent")
		}
	})

	t.Run("aPinSourceThatCannotBeReadIsAbsentFromTheBodyAndTheRequestIsStillMade", func(t *testing.T) {
		env.Reset(t)
		scriptCleanup(env)
		env.Peers.Answer("/maintenance/api/pins", testkit.StatusAnswer(500, `{"message":"boom"}`))
		env.Peers.Answer("/projects/api/pins", testkit.ScriptedAnswer{Error: "qits-projects: no route"})
		var listing struct{ Executable bool }
		if code := getJSON(t, env.URL+cleanupDoor, admin, &listing); code != 200 || !listing.Executable {
			t.Fatalf("got %d %+v", code, listing)
		}
		pins := sentPins(t, env)
		if len(pins) != 4 || pins["runnerImages"] == nil || pins["nodeImages"] == nil || pins["deployments"] == nil || pins["workspaceLaunches"] == nil {
			t.Fatalf("pins = %v", pins)
		}
		if _, ok := pins["dependencies"]; ok {
			t.Fatal("a failed read is absent, not null")
		}
	})

	t.Run("thePlanAndTheSweepAreGone", func(t *testing.T) {
		env.Reset(t)
		for _, d := range []struct{ method, path string }{
			{http.MethodGet, cleanupDoor + "/daemons/plan"},
			{http.MethodPost, cleanupDoor + "/daemons/sweep"},
		} {
			resp := doReq(t, d.method, env.URL+d.path, admin, "")
			resp.Body.Close()
			if resp.StatusCode != http.StatusNotFound {
				t.Fatalf("%s %s = %d", d.method, d.path, resp.StatusCode)
			}
		}
		if n := env.Peers.CallsTo("/deployments/api/pins"); n != 0 {
			t.Fatalf("no door, no pin read: %d", n)
		}
	})

	t.Run("qitsArtifactsRefusingThisServicesCredentialIsA502NotTheCallersRefusal", func(t *testing.T) {
		env.Reset(t)
		scriptCleanup(env)
		env.Peers.Answer("/artifacts/api/gc/repositories", testkit.StatusAnswer(403, `{"message":"forbidden"}`))
		resp := doReq(t, http.MethodGet, env.URL+cleanupDoor, admin, "")
		if msg := message(t, resp); resp.StatusCode != 502 || !strings.Contains(msg, "refused qits-orchestrator's own credential with 403") {
			t.Fatalf("got %d %q", resp.StatusCode, msg)
		}
	})

	t.Run("qitsArtifactsThatCannotBeAskedIsA502", func(t *testing.T) {
		env.Reset(t)
		scriptCleanup(env)
		env.Peers.Answer("/artifacts/api/gc/repositories", testkit.ScriptedAnswer{Error: "qits-artifacts: no route"})
		resp := doReq(t, http.MethodGet, env.URL+cleanupDoor, admin, "")
		if msg := message(t, resp); resp.StatusCode != 502 || !strings.Contains(msg, "qits-artifacts could not be asked") || !strings.Contains(msg, "no route") {
			t.Fatalf("got %d %q", resp.StatusCode, msg)
		}
	})

	t.Run("anyOtherAnswerIsHandedBackAsItCame", func(t *testing.T) {
		env.Reset(t)
		scriptCleanup(env)
		env.Peers.Answer("/artifacts/api/gc/repositories", testkit.StatusAnswer(409, "busy sweeping"))
		resp := doReq(t, http.MethodGet, env.URL+cleanupDoor, admin, "")
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != 409 || string(body) != "busy sweeping" || !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/plain") {
			t.Fatalf("got %d %q %s", resp.StatusCode, body, resp.Header.Get("Content-Type"))
		}
	})

	// who may knock: anAgentMayList, aMachineMayList, anAdminAgentMayList, aDeskAdminMayList,
	// aRoleOutsideTheSetIsRefused, anAnonymousCallerIsRefused.
	for _, tc := range []struct {
		name, role string
		want       int
	}{
		{"anAgentMayList", "qits:agent", 200},
		{"aMachineMayList", "qits:system", 200},
		{"anAdminAgentMayList", "qits:admin-agent", 200},
		{"aDeskAdminMayList", "qits:desk-admin", 200},
		{"aRoleOutsideTheSetIsRefused", "qits:reader", 403},
		{"anAnonymousCallerIsRefused", "", 401},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env.Reset(t)
			scriptCleanup(env)
			tok := ""
			if tc.role != "" {
				tok = env.Idp.Mint(t, "caller", tc.role)
			}
			resp := doReq(t, http.MethodGet, env.URL+cleanupDoor, tok, "")
			resp.Body.Close()
			if resp.StatusCode != tc.want {
				t.Fatalf("got %d, want %d", resp.StatusCode, tc.want)
			}
			if tc.want != 200 && env.Peers.CallsTo("/deployments/api/pins") != 0 {
				t.Fatal("a refused caller costs no pin read")
			}
		})
	}
}
