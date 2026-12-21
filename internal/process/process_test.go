package process

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/peer"
)

func TestDomainErrorsAndMessages(t *testing.T) {
	if got := NoSuchProcessError("bogus").Error(); !strings.Contains(got, "bogus") {
		t.Fatalf("NoSuchProcessError: %q", got)
	}
	if got := DryRunNotOfferedError("scan").Error(); !strings.Contains(got, "dry run") {
		t.Fatalf("DryRunNotOfferedError: %q", got)
	}
	if got := RunAlreadyActiveError("gc", "r-1").Error(); !strings.Contains(got, "r-1") {
		t.Fatalf("RunAlreadyActiveError: %q", got)
	}
	if got := NoSuchRunError("r-404").Error(); !strings.Contains(got, "r-404") {
		t.Fatalf("NoSuchRunError: %q", got)
	}
	e := NoSuchStepError("r-1", "bad.step")
	if e.Status != http.StatusNotFound || !strings.Contains(e.Error(), "bad.step") {
		t.Fatalf("NoSuchStepError: %+v", e)
	}
}

func TestStepResultOfOfReportAndOfKeepSetEdgeCases(t *testing.T) {
	call := peer.Call{Method: "GET", URL: "http://peer/x"}
	okSum := func(peer.Answer) string { return "ok" }

	// Transport error:
	errMsg := "connection refused"
	r := Of(peer.Exchange{Call: call, Answer: peer.Answer{Error: &errMsg}}, okSum)
	if r.Status != StatusFailed || r.Error == nil || *r.Error != errMsg {
		t.Fatalf("expected transport error failure, got %+v", r)
	}

	// Non-2xx:
	st := 502
	body := "upstream failed"
	r = Of(peer.Exchange{Call: call, Answer: peer.Answer{HTTPStatus: &st, Body: &body}}, okSum)
	if r.Status != StatusFailed || r.Error == nil || *r.Error != "http://peer/x answered 502" {
		t.Fatalf("expected 502 failure, got %+v", r)
	}

	// Panicking summarizer is recovered cleanly into a summary message.
	ok200 := 200
	r = Of(peer.Exchange{Call: call, Answer: peer.Answer{HTTPStatus: &ok200}}, func(peer.Answer) string {
		panic("bad field")
	})
	if r.Status != StatusSucceeded || r.Summary == nil || !strings.Contains(*r.Summary, "summary could not be read: bad field") {
		t.Fatalf("expected recovered panic summary, got %+v", r)
	}

	// OfReport: non-2xx short-circuits; 200 with problems fails; panicking problems recovers cleanly.
	r = OfReport(peer.Exchange{Call: call, Answer: peer.Answer{HTTPStatus: &st}}, okSum, func(peer.Answer) string { return "ignored" })
	if r.Status != StatusFailed {
		t.Fatalf("OfReport non-2xx expected FAILED, got %+v", r)
	}
	r = OfReport(peer.Exchange{Call: call, Answer: peer.Answer{HTTPStatus: &ok200}}, okSum, func(peer.Answer) string { return "1 warning" })
	if r.Status != StatusFailed || r.Error == nil || !strings.Contains(*r.Error, "reported: 1 warning") {
		t.Fatalf("OfReport with problem expected FAILED, got %+v", r)
	}
	r = OfReport(peer.Exchange{Call: call, Answer: peer.Answer{HTTPStatus: &ok200}}, okSum, func(peer.Answer) string { panic("boom") })
	if r.Status != StatusSucceeded {
		t.Fatalf("OfReport with panicking problems detector expected SUCCEEDED, got %+v", r)
	}

	// OfKeepSet: transport error, non-2xx, truncated, non-JSON, valid JSON.
	r = OfKeepSet(peer.Exchange{Call: call, Answer: peer.Answer{Error: &errMsg}}, okSum)
	if r.Status != StatusFailed {
		t.Fatalf("expected OfKeepSet transport failure, got %+v", r)
	}
	r = OfKeepSet(peer.Exchange{Call: call, Answer: peer.Answer{HTTPStatus: &st, Body: &body}}, okSum)
	if r.Status != StatusFailed {
		t.Fatalf("expected OfKeepSet 502 failure, got %+v", r)
	}
	r = OfKeepSet(peer.Exchange{Call: call, Answer: peer.Answer{HTTPStatus: &ok200, Truncated: true}}, okSum)
	if r.Status != StatusFailed || r.Error == nil || !strings.Contains(*r.Error, "cannot be read whole") {
		t.Fatalf("expected OfKeepSet truncated refusal, got %+v", r)
	}
	notJSON := "<html>oops</html>"
	r = OfKeepSet(peer.Exchange{Call: call, Answer: peer.Answer{HTTPStatus: &ok200, Body: &notJSON}}, okSum)
	if r.Status != StatusFailed || r.Error == nil || !strings.Contains(*r.Error, "not JSON") {
		t.Fatalf("expected OfKeepSet non-JSON refusal, got %+v", r)
	}
	valid := `{"items":[]}`
	r = OfKeepSet(peer.Exchange{Call: call, Answer: peer.Answer{HTTPStatus: &ok200, Body: &valid, RawJSON: json.RawMessage(valid)}}, func(peer.Answer) string { return "0 items" })
	if r.Status != StatusSucceeded || r.Summary == nil || *r.Summary != "0 items" {
		t.Fatalf("expected OfKeepSet success, got %+v", r)
	}
}

func TestRunContextRecordBodyAndFailure(t *testing.T) {
	rc := NewRunContext("r-1", true, nil)
	b := `{"k":"v"}`
	rc.Record("s1", json.RawMessage(b), &b)
	if got, ok := rc.Body("s1"); !ok || got != b {
		t.Fatalf("Body(s1) = %q, %v", got, ok)
	}
	if _, ok := rc.Body("missing"); ok {
		t.Fatal("expected missing body to return false")
	}

	rc.RecordFailure("s2", nil)
	if got, ok := rc.Failure("s2"); !ok || got != "failed" {
		t.Fatalf("nil failure should default to 'failed', got (%q, %v)", got, ok)
	}
	msg := "timed out"
	rc.RecordFailure("s3", &msg)
	if got, ok := rc.Failure("s3"); !ok || got != "timed out" {
		t.Fatalf("Failure(s3) = (%q, %v)", got, ok)
	}
	if _, ok := rc.Failure("missing"); ok {
		t.Fatal("expected missing failure to return false")
	}
}

func TestStartNotAllowedAndStepResultConstructors(t *testing.T) {
	e := StartNotAllowedError("scan")
	if e.Status != http.StatusForbidden || !strings.Contains(e.Error(), "a commissioned agent may not start a scan run") {
		t.Fatalf("StartNotAllowedError: %+v", e)
	}
	cases := []struct {
		name   string
		got    StepResult
		status RunStatus
		skip   SkipKind
		err    string
	}{
		{"policy skip does not cascade", Skipped("dry run"), StatusSkipped, SkipPolicy, "dry run"},
		{"refused fails without a call", Refused("no id"), StatusFailed, SkipNone, "no id"},
		{"failure skip names its origin", SkippedByFailure("pins.deployments"), StatusSkipped, SkipFailure, "skipped: pins.deployments failed"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.got.Status != tc.status || tc.got.Skip != tc.skip || tc.got.Error == nil || *tc.got.Error != tc.err || tc.got.Call != nil {
				t.Fatalf("got %+v", tc.got)
			}
		})
	}
}

func TestRunContextAnswers(t *testing.T) {
	rc := NewRunContext("r-1", true, nil)
	if _, ok := rc.Answer("a"); ok {
		t.Fatal("no answer was recorded yet")
	}
	body := `{"id":"x"}`
	rc.Record("a", json.RawMessage(body), &body)
	got, ok := rc.Answer("a")
	if !ok || string(got) != body {
		t.Fatalf("Answer = %s %v", got, ok)
	}
}

type fakeProcess struct{ kind string }

func (f fakeProcess) Kind() string            { return f.kind }
func (f fakeProcess) Name() string            { return f.kind }
func (f fakeProcess) Description() string     { return "" }
func (f fakeProcess) DryRunnable() bool       { return false }
func (f fakeProcess) AgentStartable() bool    { return false }
func (f fakeProcess) Steps() []StepDefinition { return nil }

func TestRegistrySortsByKindLooksUpAndRefusesDuplicates(t *testing.T) {
	r := NewRegistry(fakeProcess{"scan"}, fakeProcess{"gc"}, fakeProcess{"sbom-check"})
	kinds := []string{}
	for _, p := range r.All() {
		kinds = append(kinds, p.Kind())
	}
	if strings.Join(kinds, ",") != "gc,sbom-check,scan" {
		t.Fatalf("All = %v", kinds)
	}
	all := r.All()
	all[0] = fakeProcess{"mutated"}
	if r.All()[0].Kind() != "gc" {
		t.Fatal("All must hand out a copy")
	}
	if p, ok := r.ByKind("scan"); !ok || p.Kind() != "scan" {
		t.Fatalf("ByKind(scan) = %v %v", p, ok)
	}
	if _, ok := r.ByKind("nope"); ok {
		t.Fatal("ByKind(nope) found something")
	}

	defer func() {
		rec := recover()
		if rec == nil || !strings.Contains(rec.(string), "two technical processes claim the kind 'gc'") {
			t.Fatalf("duplicate kinds: recover = %v", rec)
		}
	}()
	NewRegistry(fakeProcess{"gc"}, fakeProcess{"gc"})
}
