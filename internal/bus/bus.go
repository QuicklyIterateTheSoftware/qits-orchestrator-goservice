// Package bus wires qits-orchestrator-goservice's durable eventstream listeners
// and ProcessRunChanged / ProcessRunStepChanged publisher over qits-eventstream-golib.
package bus

import (
	"context"
	"encoding/json"
	"log/slog"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-eventstream-golib"
	"qits.wohlben.eu/qits-integrations-golib/tlscert"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/run"
)

const (
	// ConsumerDeploymentActive preserves qits-orchestrator-service's durable consumer ID
	// so watermarks and consumed_event rows carry over seamlessly across the cutover.
	ConsumerDeploymentActive = "orchestrator-gc-on-deploy"
	// ConsumerCertificates handles public certificate rotation events for tlscert.Holder.
	ConsumerCertificates = "qits-orchestrator-goservice-certificates"

	EventDeploymentActive      = "DeploymentActive"
	EventProcessRunChanged     = "ProcessRunChanged"
	EventProcessRunStepChanged = "ProcessRunStepChanged"
)

// keeps is how long qits-events keeps each event this service publishes: the
// publisher decides. What consumers rebuild their state from is for good; the
// rest is kept at least 8 days, as waits read 7 days back (qits-5391).
var keeps = map[string]eventstream.Keep{
	EventProcessRunChanged:     eventstream.KeepDays(30),
	EventProcessRunStepChanged: eventstream.KeepDays(30),
}

// DeploymentTrigger handles DeploymentActive events (implemented by schedule.GcDeployTrigger).
type DeploymentTrigger interface {
	OnDeploymentActive(applicationName, version, environmentName string)
}

// DeploymentActivePayload is the subset of DeploymentActive fields read for logging.
type DeploymentActivePayload struct {
	ApplicationName string `json:"applicationName"`
	Version         string `json:"version"`
	EnvironmentName string `json:"environmentName"`
}

// ProcessRunChangedPayload is the wire payload of ProcessRunChanged.
type ProcessRunChangedPayload struct {
	Kind       string     `json:"kind"`
	RunID      string     `json:"runId"`
	Status     string     `json:"status"`
	Trigger    string     `json:"trigger"`
	DryRun     bool       `json:"dryRun"`
	StartedAt  time.Time  `json:"startedAt"`
	FinishedAt *time.Time `json:"finishedAt"`
	ChangedAt  time.Time  `json:"changedAt"`
}

// ProcessRunStepChangedPayload is the wire payload of ProcessRunStepChanged.
type ProcessRunStepChangedPayload struct {
	Kind      string    `json:"kind"`
	RunID     string    `json:"runId"`
	StepID    string    `json:"stepId"`
	Status    string    `json:"status"`
	ChangedAt time.Time `json:"changedAt"`
}

// Deps holds dependencies for durable eventstream listeners.
type Deps struct {
	DeployTrigger DeploymentTrigger
	Certificate   *tlscert.Holder
	Log           *slog.Logger
}

// Listeners builds the durable listeners registered on eventstream.New.
func Listeners(d Deps) []eventstream.Listener {
	list := []eventstream.Listener{
		{
			ConsumerID: ConsumerDeploymentActive,
			Names:      []string{EventDeploymentActive},
			Handle: func(_ context.Context, _ pgx.Tx, f eventstream.Frame) error {
				if d.DeployTrigger == nil {
					return nil
				}
				var payload DeploymentActivePayload
				if err := json.Unmarshal([]byte(f.Payload), &payload); err != nil {
					if d.Log != nil {
						d.Log.Warn("DeploymentActive has an unreadable payload", "eventId", f.ID, "error", err)
					}
					return nil // poison payload settles so it does not stall the watermark
				}
				d.DeployTrigger.OnDeploymentActive(payload.ApplicationName, payload.Version, payload.EnvironmentName)
				return nil
			},
		},
	}
	if d.Certificate != nil {
		list = append(list, eventstream.Listener{
			ConsumerID: ConsumerCertificates,
			Names:      []string{tlscert.EventIssued, tlscert.EventExpiring},
			Handle: func(_ context.Context, _ pgx.Tx, f eventstream.Frame) error {
				return d.Certificate.HandleEvent(f.Name, []byte(f.Payload))
			},
		})
	}
	return list
}

// Announcer adapts *eventstream.Bus to run.Announcer, publishing ProcessRunChanged
// and ProcessRunStepChanged. Safe with a nil bus; supports optional Observe hook for tests.
type Announcer struct {
	mu      sync.RWMutex
	bus     *eventstream.Bus
	observe func(name string)
	log     *slog.Logger
}

// NewAnnouncer creates an Announcer.
func NewAnnouncer(log *slog.Logger) *Announcer {
	return &Announcer{log: log}
}

// SetBus attaches the eventstream bus once initialized.
func (a *Announcer) SetBus(b *eventstream.Bus) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.bus = b
}

// SetObserver installs a test callback invoked for every published event name.
func (a *Announcer) SetObserver(fn func(name string)) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.observe = fn
}

// RunChanged publishes ProcessRunChanged.
func (a *Announcer) RunChanged(ctx context.Context, change run.RunChange) {
	a.publish(ctx, EventProcessRunChanged, change.ChangedAt, runChangedPayload(change))
}

// StepChanged publishes ProcessRunStepChanged.
func (a *Announcer) StepChanged(ctx context.Context, change run.StepChange) {
	a.publish(ctx, EventProcessRunStepChanged, change.ChangedAt, stepChangedPayload(change))
}

func runChangedPayload(change run.RunChange) ProcessRunChangedPayload {
	return ProcessRunChangedPayload{
		Kind:       change.Kind,
		RunID:      change.RunID,
		Status:     string(change.Status),
		Trigger:    string(change.Trigger),
		DryRun:     change.DryRun,
		StartedAt:  change.StartedAt.UTC(),
		FinishedAt: utcPtr(change.FinishedAt),
		ChangedAt:  change.ChangedAt.UTC(),
	}
}

func stepChangedPayload(change run.StepChange) ProcessRunStepChangedPayload {
	return ProcessRunStepChangedPayload{
		Kind:      change.Kind,
		RunID:     change.RunID,
		StepID:    change.StepID,
		Status:    string(change.Status),
		ChangedAt: change.ChangedAt.UTC(),
	}
}

func (a *Announcer) publish(ctx context.Context, name string, occurredAt time.Time, payload any) {
	a.mu.RLock()
	b := a.bus
	obs := a.observe
	a.mu.RUnlock()
	if obs != nil {
		obs(name)
	}
	if b == nil {
		return
	}
	keep, ok := keeps[name]
	if !ok {
		log := a.log
		if log == nil {
			log = slog.Default()
		}
		log.Error("an event without a declared retention was not published", "name", name)
		return
	}
	if _, err := b.Publish(ctx, eventstream.Event{
		Name:       name,
		OccurredAt: occurredAt.UTC(),
		Payload:    payload,
		Keep:       keep,
	}); err != nil && a.log != nil {
		a.log.Warn("failed to publish event", "name", name, "error", err)
	}
}

func utcPtr(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	u := t.UTC()
	return &u
}
