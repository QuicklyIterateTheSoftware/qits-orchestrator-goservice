package gc

import (
	"context"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/peer"
)

// ArtifactsRepositoriesPath is qits-artifacts' supplied-pins repository listing door.
const ArtifactsRepositoriesPath = "/artifacts/api/gc/repositories"

// ArtifactsCleanup reads the seven platform pin sources and forwards them to qits-artifacts.
type ArtifactsCleanup struct {
	Config  config.GcConfig
	Peers   peer.Client
	Sleeper Sleeper
}

// NewArtifactsCleanup constructs an ArtifactsCleanup facade.
func NewArtifactsCleanup(cfg config.GcConfig, peers peer.Client) *ArtifactsCleanup {
	return &ArtifactsCleanup{
		Config:  cfg,
		Peers:   peers,
		Sleeper: DefaultSleeper,
	}
}

// Repositories returns qits-artifacts' repository cleanup listing verbatim.
func (c *ArtifactsCleanup) Repositories(ctx context.Context) peer.Exchange {
	pins := ReadAllPins(ctx, c.Peers, c.Config.PinsRetryAttempts, c.Config.PinsRetryDelay, c.Sleeper)
	body := pins.Body()
	return c.Peers.Post(ctx, peer.TargetArtifacts, ArtifactsRepositoriesPath, &body)
}
