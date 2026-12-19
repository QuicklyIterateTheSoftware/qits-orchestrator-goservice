package peer

import (
	"testing"
	"time"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
)

func TestNewHTTPClientClearsClientTimeoutForPerCallDeadlines(t *testing.T) {
	c := NewHTTPClient(config.Targets{}, 5*time.Minute, nil, nil)
	if c.HTTP == nil {
		t.Fatal("expected non-nil HTTP client")
	}
	if c.HTTP.Timeout != 0 {
		t.Fatalf("expected HTTP.Timeout == 0 so per-call context deadlines govern long sweeps, got %v", c.HTTP.Timeout)
	}
	if c.CallTimeout != 5*time.Minute {
		t.Fatalf("expected CallTimeout 5m, got %v", c.CallTimeout)
	}
}
