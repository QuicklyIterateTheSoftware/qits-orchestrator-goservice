package sbomcheck_test

import (
	"encoding/json"
	"testing"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/sbomcheck"
)

func TestSummaryFiledAndReportOnly(t *testing.T) {
	filed := json.RawMessage(`{"filed":true,"entries":[{}],"tickets":[{}],"warnings":[]}`)
	if got := sbomcheck.Summary(filed); got != "1 version without a usable SBOM, 1 ticket open, 0 warnings" {
		t.Errorf("filed summary = %q", got)
	}
	reportOnly := json.RawMessage(`{"filed":false,"entries":[{},{}],"tickets":[],"warnings":[{}]}`)
	want := "2 versions without a usable SBOM, 0 tickets open, 1 warning (report only: no tickets filed)"
	if got := sbomcheck.Summary(reportOnly); got != want {
		t.Errorf("reportOnly summary = %q, want %q", got, want)
	}
}
