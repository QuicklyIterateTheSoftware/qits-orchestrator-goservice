// Package sbomcheck implements qits-orchestrator's daily SBOM check process.
package sbomcheck

import (
	"context"
	"encoding/json"
	"fmt"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/peer"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
)

const (
	Kind     = "sbom-check"
	Check    = "check"
	RunsPath = "/maintenance/api/sbom-check/runs"
)

// Process is the sbom-check TechnicalProcess.
type Process struct {
	Config config.SbomCheckConfig
}

// New creates an sbom-check Process.
func New(cfg config.SbomCheckConfig) *Process {
	return &Process{Config: cfg}
}

func (p *Process) Kind() string { return Kind }
func (p *Process) Name() string { return "SBOM check" }
func (p *Process) Description() string {
	return "Asks qits-maintenance to check every released version still in the registry for a" +
		" usable SBOM, re-read the ones that are missing or failed, and keep one ticket open per" +
		" artifact that still has none. Reports the versions without one, the open tickets and" +
		" any warnings."
}
func (p *Process) DryRunnable() bool    { return false }
func (p *Process) AgentStartable() bool { return false }

func (p *Process) Steps() []process.StepDefinition {
	return []process.StepDefinition{
		{
			ID:        Check,
			Name:      "Check the SBOMs",
			Target:    peer.TargetMaintenance,
			DependsOn: []string{},
			Body: func(ctx context.Context, rc *process.RunContext) process.StepResult {
				return process.Of(
					rc.Peers.PostWithTimeout(ctx, peer.TargetMaintenance, RunsPath, nil, p.Config.CallTimeout),
					func(a peer.Answer) string { return Summary(a.RawJSON) },
				)
			},
		},
	}
}

// Summary formats qits-maintenance's SBOM check report into one human line.
func Summary(raw json.RawMessage) string {
	var doc struct {
		Filed    bool              `json:"filed"`
		Entries  []json.RawMessage `json:"entries"`
		Warnings []json.RawMessage `json:"warnings"`
		Tickets  []json.RawMessage `json:"tickets"`
	}
	if len(raw) > 0 {
		_ = json.Unmarshal(raw, &doc)
	}
	vNoun := " versions"
	if len(doc.Entries) == 1 {
		vNoun = " version"
	}
	tNoun := " tickets"
	if len(doc.Tickets) == 1 {
		tNoun = " ticket"
	}
	wNoun := " warnings"
	if len(doc.Warnings) == 1 {
		wNoun = " warning"
	}
	suffix := " (report only: no tickets filed)"
	if doc.Filed {
		suffix = ""
	}
	return fmt.Sprintf("%d%s without a usable SBOM, %d%s open, %d%s%s",
		len(doc.Entries), vNoun, len(doc.Tickets), tNoun, len(doc.Warnings), wNoun, suffix)
}
