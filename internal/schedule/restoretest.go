package schedule

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/peer"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/backup"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/restoretest"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/store"
)

const (
	// ReleaseLiveStepsPath queries qits-release for all currently live steps across all projects.
	ReleaseLiveStepsPath = "/release/api/steps?state=LIVE"
	// ReleasePlacementNodesPath queries qits-release for nodes accepting new release placements.
	ReleasePlacementNodesPath = "/release/api/placement-nodes"

	defaultRestoreTestFailureBackoff = 6 * time.Hour
)

// ReleaseLiveStep is the subset of ReleaseProjectStepRunDto read from GET /release/api/steps?state=LIVE.
type ReleaseLiveStep struct {
	ID         int64   `json:"id"`
	State      string  `json:"state"`
	TargetName *string `json:"targetName"`
	Queue      struct {
		Group string `json:"group"`
	} `json:"queue"`
}

// ReleaseLiveStepsResponse mirrors ReleaseProjectStepRunsDto.
type ReleaseLiveStepsResponse struct {
	Steps []ReleaseLiveStep `json:"steps"`
}

// ReleasePlacementNodesResponse mirrors PlacementNodesDto.
type ReleasePlacementNodesResponse struct {
	Nodes []struct {
		Name string `json:"name"`
	} `json:"nodes"`
}

// ReadReleaseLiveSteps calls GET /release/api/steps?state=LIVE on qits-release.
func ReadReleaseLiveSteps(ctx context.Context, peers peer.Client) ([]ReleaseLiveStep, error) {
	if peers == nil {
		return nil, errors.New("qits-release peer client is not configured")
	}
	ex := peers.Get(ctx, peer.TargetRelease, ReleaseLiveStepsPath)
	if ex.Answer.Error != nil {
		return nil, fmt.Errorf("read live release steps: %s", *ex.Answer.Error)
	}
	if !ex.Answer.OK() {
		status := 0
		if ex.Answer.HTTPStatus != nil {
			status = *ex.Answer.HTTPStatus
		}
		return nil, fmt.Errorf("read live release steps: %s answered HTTP %d", ex.Call.URL, status)
	}
	var resp ReleaseLiveStepsResponse
	if err := json.Unmarshal(ex.Answer.RawJSON, &resp); err != nil {
		return nil, fmt.Errorf("decode live release steps: %w", err)
	}
	return resp.Steps, nil
}

// ReadReleasePlacementNodes calls GET /release/api/placement-nodes on qits-release.
func ReadReleasePlacementNodes(ctx context.Context, peers peer.Client) ([]string, error) {
	if peers == nil {
		return nil, errors.New("qits-release peer client is not configured")
	}
	ex := peers.Get(ctx, peer.TargetRelease, ReleasePlacementNodesPath)
	if ex.Answer.Error != nil {
		return nil, fmt.Errorf("read release placement nodes: %s", *ex.Answer.Error)
	}
	if !ex.Answer.OK() {
		status := 0
		if ex.Answer.HTTPStatus != nil {
			status = *ex.Answer.HTTPStatus
		}
		return nil, fmt.Errorf("read release placement nodes: %s answered HTTP %d", ex.Call.URL, status)
	}
	var resp ReleasePlacementNodesResponse
	if err := json.Unmarshal(ex.Answer.RawJSON, &resp); err != nil {
		return nil, fmt.Errorf("decode release placement nodes: %w", err)
	}
	out := make([]string, 0, len(resp.Nodes))
	for _, n := range resp.Nodes {
		if name := strings.TrimSpace(n.Name); name != "" {
			out = append(out, name)
		}
	}
	return out, nil
}

// DetermineBusyNodes marks a node N busy if any live step has targetName == N,
// OR if there are unassigned NEXT steps (targetName == null) while N is a placement node.
func DetermineBusyNodes(steps []ReleaseLiveStep, placementNodes []string) map[string]bool {
	busy := make(map[string]bool)
	hasUnassignedNext := false
	for _, step := range steps {
		if step.TargetName != nil && strings.TrimSpace(*step.TargetName) != "" {
			busy[strings.TrimSpace(*step.TargetName)] = true
			continue
		}
		if strings.EqualFold(strings.TrimSpace(step.Queue.Group), "NEXT") {
			hasUnassignedNext = true
		}
	}
	if hasUnassignedNext {
		for _, name := range placementNodes {
			if trimmed := strings.TrimSpace(name); trimmed != "" {
				busy[trimmed] = true
			}
		}
	}
	return busy
}

// RestoreTestRunReader is the subset of store.RunStore needed by the opportunistic restore-test scheduler.
type RestoreTestRunReader interface {
	ActiveRun(ctx context.Context, kind string) (*store.OpRun, error)
	LatestFinishedNonDryRun(ctx context.Context, kind string) (*store.OpRun, error)
	LatestSucceededNonDryRun(ctx context.Context, kind string) (*store.OpRun, error)
}

// RestoreTestScheduler polls periodically and opportunistically runs restore-test inside
// [interval - grace, ∞) on an idle, healthy, disk-sufficient node.
type RestoreTestScheduler struct {
	Config         config.RestoreTestConfig
	Runs           RestoreTestRunReader
	Backups        restoretest.BackupSizeReader
	Peers          peer.Client
	Starter        Starter
	NominateNode   func(node string)
	Shortfall      restoretest.ShortfallSetter
	FailureBackoff time.Duration
	Now            func() time.Time
	Log            *slog.Logger
}

// RestoreTestTickOutcome describes why a single scheduler tick ran or postponed.
type RestoreTestTickOutcome struct {
	Started      bool
	RunID        string
	SelectedNode string
	Reason       string
}

func (s *RestoreTestScheduler) now() time.Time {
	if s.Now != nil {
		return s.Now().UTC()
	}
	return time.Now().UTC()
}

func (s *RestoreTestScheduler) log() *slog.Logger {
	if s.Log != nil {
		return s.Log
	}
	return slog.Default()
}

func (s *RestoreTestScheduler) failureBackoff() time.Duration {
	if s.FailureBackoff > 0 {
		return s.FailureBackoff
	}
	return defaultRestoreTestFailureBackoff
}

// Tick evaluates one poll cycle of the opportunistic restore-test scheduler.
func (s *RestoreTestScheduler) Tick(ctx context.Context) RestoreTestTickOutcome {
	if !s.Config.Enabled {
		return RestoreTestTickOutcome{Reason: "disabled"}
	}
	if s.Runs == nil || s.Starter == nil || s.Peers == nil {
		return RestoreTestTickOutcome{Reason: "unconfigured"}
	}

	now := s.now()

	// 1. Check whether we are inside [interval - grace, ∞), or eligible for an initial run.
	succeeded, err := s.Runs.LatestSucceededNonDryRun(ctx, restoretest.Kind)
	if err != nil {
		s.log().Warn("restore-test scheduler: could not read last succeeded run", "error", err)
		return RestoreTestTickOutcome{Reason: "run-read-error"}
	}
	if succeeded != nil {
		ref := succeeded.StartedAt
		if succeeded.FinishedAt != nil {
			ref = *succeeded.FinishedAt
		}
		windowStart := ref.Add(s.Config.Interval - s.Config.Grace)
		if now.Before(windowStart) {
			return RestoreTestTickOutcome{Reason: "before-window"}
		}
	} else {
		// Never succeeded before: wait until at least one active snapshot exists.
		if s.Backups == nil {
			return RestoreTestTickOutcome{Reason: "no-snapshots"}
		}
		snaps, err := s.Backups.ListActiveSnapshots(ctx)
		if err != nil {
			s.log().Warn("restore-test scheduler: could not list active snapshots", "error", err)
			return RestoreTestTickOutcome{Reason: "snapshots-read-error"}
		}
		if len(snaps) == 0 {
			return RestoreTestTickOutcome{Reason: "no-snapshots"}
		}
	}

	// 2. Skip if a backup or restore-test run is currently RUNNING.
	if active, err := s.Runs.ActiveRun(ctx, backup.Kind); err != nil {
		s.log().Warn("restore-test scheduler: could not check active backup run", "error", err)
		return RestoreTestTickOutcome{Reason: "active-check-error"}
	} else if active != nil {
		s.log().Info("restore-test scheduler: backup run is active; postponing", "activeRunId", active.ID)
		return RestoreTestTickOutcome{Reason: "backup-running"}
	}

	if active, err := s.Runs.ActiveRun(ctx, restoretest.Kind); err != nil {
		s.log().Warn("restore-test scheduler: could not check active restore-test run", "error", err)
		return RestoreTestTickOutcome{Reason: "active-check-error"}
	} else if active != nil {
		s.log().Info("restore-test scheduler: restore-test run is already active; postponing", "activeRunId", active.ID)
		return RestoreTestTickOutcome{Reason: "restore-test-running"}
	}

	// 3. Respect 6h failure backoff after a failed non-dry restore-test.
	if latest, err := s.Runs.LatestFinishedNonDryRun(ctx, restoretest.Kind); err != nil {
		s.log().Warn("restore-test scheduler: could not read latest finished run", "error", err)
		return RestoreTestTickOutcome{Reason: "run-read-error"}
	} else if latest != nil && latest.Status == string(process.StatusFailed) {
		failedAt := latest.StartedAt
		if latest.FinishedAt != nil {
			failedAt = *latest.FinishedAt
		}
		if now.Sub(failedAt) < s.failureBackoff() {
			s.log().Info("restore-test scheduler: recent restore-test failed within backoff; postponing",
				"failedRunId", latest.ID, "failedAt", failedAt.UTC().Format(time.RFC3339))
			return RestoreTestTickOutcome{Reason: "failure-backoff"}
		}
	}

	// 4. Evaluate eligible online/healthy/non-maintenance nodes and disk pre-flight.
	pf, err := restoretest.EvaluatePreflight(ctx, s.Config, s.Peers, s.Backups, "")
	if err != nil {
		s.log().Warn("restore-test scheduler: nodes-control pre-flight unavailable; postponing", "error", err)
		return RestoreTestTickOutcome{Reason: "nodes-unavailable"}
	}
	if pf.OnlineEligibleCount == 0 {
		s.log().Info("restore-test scheduler: no eligible restore-test nodes are online and ready; postponing")
		return RestoreTestTickOutcome{Reason: "no-eligible-nodes"}
	}
	if pf.DiskShortfall {
		msg := pf.ShortfallMessage()
		if s.Shortfall != nil {
			s.Shortfall.Set(true)
		}
		s.log().Warn("restore-test scheduler: disk shortfall on all eligible nodes; postponing without starting container",
			"requiredScratchBytes", pf.Scratch.RequiredScratchBytes,
			"detail", msg)
		return RestoreTestTickOutcome{Reason: "disk-shortfall"}
	}
	if s.Shortfall != nil {
		s.Shortfall.Set(false)
	}

	// 5. Query qits-release for live steps and placement nodes (fail-closed if unreachable).
	liveSteps, err := ReadReleaseLiveSteps(ctx, s.Peers)
	if err != nil {
		s.log().Warn("restore-test scheduler: qits-release steps unavailable; failing closed and postponing", "error", err)
		return RestoreTestTickOutcome{Reason: "release-unavailable"}
	}
	placementNodes, err := ReadReleasePlacementNodes(ctx, s.Peers)
	if err != nil {
		s.log().Warn("restore-test scheduler: qits-release placement-nodes unavailable; failing closed and postponing", "error", err)
		return RestoreTestTickOutcome{Reason: "release-unavailable"}
	}

	busy := DetermineBusyNodes(liveSteps, placementNodes)
	idle := make([]restoretest.CandidateDiskStatus, 0, len(pf.Qualifying))
	for _, cand := range pf.Qualifying {
		if !busy[cand.Target] {
			idle = append(idle, cand)
		}
	}
	if len(idle) == 0 {
		s.log().Info("restore-test scheduler: all qualifying restore-test nodes are busy with release steps; postponing")
		return RestoreTestTickOutcome{Reason: "all-nodes-busy"}
	}

	// 6. Pick best idle qualifying node (already sorted: non-backup-host, then most free disk).
	restoretest.SortQualifyingCandidates(idle)
	chosen := idle[0].Target
	if s.NominateNode != nil {
		s.NominateNode(chosen)
	}

	id, err := s.Starter.Start(ctx, restoretest.Kind, process.TriggerScheduled, s.Config.ScheduledDryRun)
	if err != nil {
		var domErr *process.DomainError
		if errors.As(err, &domErr) && domErr.ActiveRunID != "" {
			s.log().Info("restore-test scheduler: a restore-test run is already active; postponing", "activeRunId", domErr.ActiveRunID)
			return RestoreTestTickOutcome{Reason: "restore-test-running"}
		}
		s.log().Error("restore-test scheduler: could not start scheduled restore-test; next poll retries", "node", chosen, "error", err)
		return RestoreTestTickOutcome{Reason: "start-error"}
	}
	s.log().Info("Started opportunistic scheduled restore-test run.",
		"runId", id, "node", chosen, "dryRun", s.Config.ScheduledDryRun)
	return RestoreTestTickOutcome{
		Started:      true,
		RunID:        id,
		SelectedNode: chosen,
		Reason:       "started",
	}
}

// Run loops until ctx is cancelled, polling on Config.PollInterval.
func (s *RestoreTestScheduler) Run(ctx context.Context) {
	if !s.Config.Enabled {
		s.log().Info("The restore-test scheduler is disabled (QITS_ORCHESTRATOR_RESTORE_TEST_ENABLED=false).")
		return
	}
	interval := s.Config.PollInterval
	if interval <= 0 {
		interval = 15 * time.Minute
	}
	s.Tick(ctx)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.Tick(ctx)
		}
	}
}
