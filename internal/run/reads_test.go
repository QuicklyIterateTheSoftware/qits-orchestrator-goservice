package run

import (
	"reflect"
	"testing"
	"time"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/store"
)

func TestSplitDependsOn(t *testing.T) {
	s := func(v string) *string { return &v }
	tests := []struct {
		name   string
		stored *string
		want   []string
	}{
		{"null", nil, []string{}},
		{"blank", s("  "), []string{}},
		{"one", s("a"), []string{"a"}},
		{"trimmed, empty parts dropped", s(" a, b,, c ,"), []string{"a", "b", "c"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := splitDependsOn(tc.stored)
			if got == nil || !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("splitDependsOn = %#v, want %#v", got, tc.want)
			}
		})
	}
}

func TestUtcPtr(t *testing.T) {
	if utcPtr(nil) != nil {
		t.Fatal("nil must stay nil")
	}
	local := time.Date(2026, 12, 21, 3, 0, 0, 0, time.FixedZone("CET", 3600))
	got := utcPtr(&local)
	if got.Location() != time.UTC || !got.Equal(local) || got == &local {
		t.Fatalf("utcPtr = %v", got)
	}
}

func TestDescribeStep(t *testing.T) {
	s := func(v string) *string { return &v }
	started := time.Date(2026, 12, 21, 3, 0, 0, 0, time.FixedZone("CET", 3600))
	code := int32(200)
	full := store.OpStep{
		StepID: "branches.sweep", Name: "Sweep", Target: "githost", DependsOn: s("a,b"), Status: "SUCCEEDED",
		StartedAt: &started, HttpStatus: &code,
		RequestMethod: s("POST"), RequestUrl: s("http://githost/sweep"), RequestBody: s(`{"k":1}`),
		ResponseBody: s(`{"n":3}`), Summary: s("swept"),
	}

	tests := []struct {
		name   string
		step   store.OpStep
		bodies bool
		check  func(t *testing.T, d RunStepDto)
	}{
		{"with bodies", full, true, func(t *testing.T, d RunStepDto) {
			if d.Request == nil || d.Request.Method != "POST" || d.Request.URL != "http://githost/sweep" || *d.Request.Body != `{"k":1}` {
				t.Fatalf("request = %+v", d.Request)
			}
			if *d.Response != `{"n":3}` || *d.ResponseBytes != 7 || *d.HTTPStatus != 200 || *d.Summary != "swept" {
				t.Fatalf("dto = %+v", d)
			}
			if !reflect.DeepEqual(d.DependsOn, []string{"a", "b"}) || d.StartedAt.Location() != time.UTC || d.FinishedAt != nil {
				t.Fatalf("dto = %+v", d)
			}
		}},
		{"without bodies", full, false, func(t *testing.T, d RunStepDto) {
			if d.Request.Body != nil || d.Response != nil || *d.ResponseBytes != 7 {
				t.Fatalf("dto = %+v request %+v", d, d.Request)
			}
		}},
		{"a url without a method", store.OpStep{StepID: "x", RequestUrl: s("http://u")}, true, func(t *testing.T, d RunStepDto) {
			if d.Request == nil || d.Request.Method != "" || d.Request.Body != nil {
				t.Fatalf("request = %+v", d.Request)
			}
		}},
		{"never called", store.OpStep{StepID: "x", Status: "SKIPPED"}, true, func(t *testing.T, d RunStepDto) {
			if d.Request != nil || d.Response != nil || d.ResponseBytes != nil || d.DependsOn == nil {
				t.Fatalf("dto = %+v", d)
			}
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) { tc.check(t, describeStep(tc.step, tc.bodies)) })
	}
}
