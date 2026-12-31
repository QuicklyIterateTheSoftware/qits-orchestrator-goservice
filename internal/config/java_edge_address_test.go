package config

// Port of EdgeAddressShippedConfigTest: every peer as the deployed process resolves it, each
// address https://<label>.qits.<domain> with the peer's host as the label.

import (
	"strings"
	"testing"

	"qits.wohlben.eu/qits-integrations-golib/auth"
)

func TestEveryPeerIsItsEdgeHost(t *testing.T) {
	t.Setenv("QITS_DOMAIN", "example.test")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	want := Targets{
		Artifacts:   "https://registry.qits.example.test",
		Deployments: "https://deployments.qits.example.test",
		Projects:    "https://projects.qits.example.test",
		Githost:     "https://githost.qits.example.test",
		Workspaces:  "https://workspaces.qits.example.test",
		Maintenance: "https://maintenance.qits.example.test",
		Idp:         "https://idp.qits.example.test",
		Toggles:     "https://toggles.qits.example.test",
		Nodes:       "https://nodes.example.test",
		Release:     "https://release.qits.example.test",
	}
	if cfg.Targets != want {
		t.Fatalf("targets = %+v", cfg.Targets)
	}
}

func TestNoShippedPeerAddressNamesAnEnvironment(t *testing.T) {
	cfg := ShippedDefaults("example.test")
	for _, u := range []string{
		cfg.Targets.Artifacts, cfg.Targets.Deployments, cfg.Targets.Projects, cfg.Targets.Githost,
		cfg.Targets.Workspaces, cfg.Targets.Maintenance, cfg.Targets.Idp, cfg.Targets.Toggles, cfg.Targets.Release,
	} {
		if strings.Contains(u, "dev-") || strings.Contains(u, ":8080") || !strings.HasSuffix(u, ".qits.example.test") {
			t.Fatalf("%s names an environment or a wire alias", u)
		}
	}
}

func TestAnOperatorTargetStillWins(t *testing.T) {
	t.Setenv("QITS_DOMAIN", "example.test")
	t.Setenv("QITS_ORCHESTRATOR_TARGETS_IDP_URL", "http://resource-idp")
	cfg, err := Load()
	if err != nil || cfg.Targets.Idp != "http://resource-idp" || cfg.Targets.Toggles != "https://toggles.qits.example.test" {
		t.Fatalf("targets = %+v, %v", cfg.Targets, err)
	}
}

// TestTheIdpIsItsEdgeHostAndTheDeployersResourceStillWins: the idp the bearers are checked
// against and minted at is https://idp.qits.<domain>/idp unless the deployer names its own.
func TestTheIdpIsItsEdgeHostAndTheDeployersResourceStillWins(t *testing.T) {
	t.Setenv("QITS_DOMAIN", "example.test")
	t.Setenv("QITS_RESOURCE_IDP_URL", "")
	if got := auth.IdpURL(); got != "https://idp.qits.example.test/idp" {
		t.Fatalf("idp = %q", got)
	}
	t.Setenv("QITS_RESOURCE_IDP_URL", "http://resource-idp/idp")
	if got := auth.IdpURL(); got != "http://resource-idp/idp" {
		t.Fatalf("idp = %q", got)
	}
	t.Setenv("QITS_DOMAIN", "")
	t.Setenv("QITS_RESOURCE_IDP_URL", "")
	if got := auth.IdpURL(); got != "" {
		t.Fatalf("without the domain the idp resolves to %q", got)
	}
}
