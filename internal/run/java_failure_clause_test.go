package run

import (
	"strings"
	"testing"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/peer"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
)

// Ported from RunExecutorTest#aFailedStepsWarnClauseCarriesItsPeerItsErrorAndTheStartOfTheBody.
func TestAFailedStepsWarnClauseCarriesItsPeerItsErrorAndTheStartOfTheBody(t *testing.T) {
	status := 503
	body := `{"message":"` + strings.Repeat("x", 400) + `"}`
	errMsg := "http://dev-qits-maintenance:8080/maintenance/api/pins answered 503 (6 attempts, 30s apart)"
	refused := "unreachable"
	blank := "  \n "
	spaced := "line one\n\n   line two"

	tests := []struct {
		name string
		step process.StepDefinition
		res  process.StepResult
		want string
	}{
		{
			name: "error and the start of the body",
			step: process.StepDefinition{ID: "pins.dependencies", Target: peer.TargetMaintenance},
			res:  process.StepResult{Status: process.StatusFailed, Error: &errMsg, Answer: &peer.Answer{HTTPStatus: &status, Body: &body}},
			want: "pins.dependencies (maintenance): " + errMsg + ": " + body[:FailureBodyChars] + "…",
		},
		{
			name: "no answer",
			step: process.StepDefinition{ID: "pins.projects", Target: peer.TargetProjects},
			res:  process.StepResult{Status: process.StatusFailed, Error: &refused},
			want: "pins.projects (projects): unreachable",
		},
		{
			name: "no error text falls back to the status",
			step: process.StepDefinition{ID: "s", Target: peer.TargetToggles},
			res:  process.StepResult{Status: process.StatusFailed},
			want: "s (toggles): FAILED",
		},
		{
			name: "a blank body adds nothing",
			step: process.StepDefinition{ID: "s", Target: peer.TargetToggles},
			res:  process.StepResult{Status: process.StatusFailed, Error: &refused, Answer: &peer.Answer{Body: &blank}},
			want: "s (toggles): unreachable",
		},
		{
			name: "a short body is flattened onto one line",
			step: process.StepDefinition{ID: "s", Target: peer.TargetToggles},
			res:  process.StepResult{Status: process.StatusFailed, Error: &refused, Answer: &peer.Answer{Body: &spaced}},
			want: "s (toggles): unreachable: line one line two",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := formatFailure(tc.step, tc.res); got != tc.want {
				t.Fatalf("formatFailure =\n%q\nwant\n%q", got, tc.want)
			}
		})
	}
}

func TestFormatLine(t *testing.T) {
	step := process.StepDefinition{ID: "s1", Target: peer.TargetGithost}
	sum := "3 branches"
	why := "dry run"
	tests := []struct {
		res  process.StepResult
		want string
	}{
		{process.StepResult{Status: process.StatusSucceeded, Summary: &sum}, "s1 SUCCEEDED (3 branches)"},
		{process.StepResult{Status: process.StatusSucceeded}, "s1 SUCCEEDED (ok)"},
		{process.StepResult{Status: process.StatusSkipped, Error: &why}, "s1 SKIPPED (dry run)"},
		{process.StepResult{Status: process.StatusSkipped}, "s1 SKIPPED (SKIPPED)"},
		{process.StepResult{Status: process.StatusRunning}, "s1 RUNNING (RUNNING)"},
	}
	for _, tc := range tests {
		if got := formatLine(step, tc.res); got != tc.want {
			t.Errorf("formatLine(%s) = %q, want %q", tc.res.Status, got, tc.want)
		}
	}
}

func TestFindBlockerNamesTheOriginOfTheFirstFailedDependency(t *testing.T) {
	origin := map[string]string{"broken": "broken", "child": "broken"}
	tests := []struct {
		deps []string
		want string
	}{
		{nil, ""},
		{[]string{"ok"}, ""},
		{[]string{"ok", "child"}, "broken"},
		{[]string{"broken"}, "broken"},
	}
	for _, tc := range tests {
		if got := findBlocker(process.StepDefinition{ID: "x", DependsOn: tc.deps}, origin); got != tc.want {
			t.Errorf("findBlocker(%v) = %q, want %q", tc.deps, got, tc.want)
		}
	}
}
