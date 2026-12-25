package contracts_test

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"testing"

	certificatesgoldenmasters "qits.wohlben.eu/qits-certificates-golden-masters"
	deploymentsgoldenmasters "qits.wohlben.eu/qits-deployments-goservice-golden-masters"
	"qits.wohlben.eu/qits-eventstream-golib"
	"qits.wohlben.eu/qits-integrations-golib/contracts"
	"qits.wohlben.eu/qits-integrations-golib/tlscert"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/bus"
)

// deploymentActivePact is what the orchestrator-gc-on-deploy listener reads of
// qits-deployments' DeploymentActive (applicationName, version,
// environmentName), from the payload its a-release-is-deployed scenario
// recorded, through the production listener (bus.Listeners): the trigger it
// calls must be handed the payload's three names. projectId is not in the
// payload and is not read.
func deploymentActivePact(t *testing.T) contracts.ConsumerPact {
	gm := contracts.MustReadGoldenMasters(t, deploymentsgoldenmasters.FS, "qits-deployments-goservice")
	return gm.EventPact(t, consumerName, contracts.GoldenEvent{
		Event: bus.EventDeploymentActive, Scenario: "a-release-is-deployed", Listener: bus.ConsumerDeploymentActive,
		Consumes: []string{"applicationName", "version", "environmentName"},
		Handle: func(ctx context.Context, payload []byte) error {
			var sent struct{ ApplicationName, Version, EnvironmentName string }
			if err := json.Unmarshal(payload, &sent); err != nil {
				return err
			}
			trigger := &recordingTrigger{}
			l := bus.Listeners(bus.Deps{DeployTrigger: trigger, Log: slog.New(slog.DiscardHandler)})[0]
			if l.ConsumerID != bus.ConsumerDeploymentActive {
				return fmt.Errorf("the first listener is %s", l.ConsumerID)
			}
			if err := l.Handle(ctx, nil, eventstream.Frame{ID: "contract-event", Name: bus.EventDeploymentActive, Payload: string(payload)}); err != nil {
				return err
			}
			if len(trigger.got) != 1 || trigger.got[0] != [3]string{sent.ApplicationName, sent.Version, sent.EnvironmentName} {
				return fmt.Errorf("the event of %+v reached the trigger as %v", sent, trigger.got)
			}
			return nil
		},
	})
}

type recordingTrigger struct{ got [][3]string }

func (r *recordingTrigger) OnDeploymentActive(app, version, env string) {
	r.got = append(r.got, [3]string{app, version, env})
}

// certificateEventsPact is what the certificate listener reads of the two
// qits-certificates events (kind, serial, names; kind, serial, currentSerial),
// through the production listener (bus.Listeners with a holder) and the
// tlscert.Holder behind it. kind is bound exactly: the holder ignores any
// kind but "public". It writes
// pacts/qits-orchestrator-goservice_qits-certificates-service.json, beside the
// tlscert kit's file, which Merge cannot join to it (another Via).
func certificateEventsPact(t *testing.T) contracts.ConsumerPact {
	gm := contracts.MustReadGoldenMasters(t, certificatesgoldenmasters.FS, "qits-certificates-service")
	return gm.EventPact(t, consumerName,
		contracts.GoldenEvent{
			Event: tlscert.EventIssued, Scenario: "a-public-certificate-is-issued", Listener: bus.ConsumerCertificates,
			Consumes: []string{"kind", "serial", "names"}, Exact: []string{"kind"},
			Handle: handleCertificateEvent(t, tlscert.EventIssued),
		},
		contracts.GoldenEvent{
			Event: tlscert.EventExpiring, Scenario: "a-holder-keeps-a-superseded-certificate", Listener: bus.ConsumerCertificates,
			Consumes: []string{"kind", "serial", "currentSerial"}, Exact: []string{"kind"},
			Handle: handleCertificateEvent(t, tlscert.EventExpiring),
		},
	)
}

// handleCertificateEvent gives the payload to the certificate listener over a
// holder that starts with the placeholder and never runs: HandleEvent only
// asks Run to fetch, so nothing is fetched.
func handleCertificateEvent(t *testing.T, name string) func(context.Context, []byte) error {
	return func(ctx context.Context, payload []byte) error {
		holder, err := tlscert.New(tlscert.Options{
			URL:               "https://certificates.invalid/certificates/api/public-certificate",
			Tokens:            noTokens{},
			ServedHosts:       []string{"orchestrator.qits.example.test"},
			StartWithoutFiles: true,
			Log:               slog.New(slog.DiscardHandler),
		})
		if err != nil {
			t.Fatal(err)
		}
		l := bus.Listeners(bus.Deps{Certificate: holder, Log: slog.New(slog.DiscardHandler)})[1]
		if l.ConsumerID != bus.ConsumerCertificates {
			return fmt.Errorf("the second listener is %s", l.ConsumerID)
		}
		return l.Handle(ctx, nil, eventstream.Frame{ID: "contract-event", Name: name, Payload: string(payload)})
	}
}

// noTokens is a TokenSource for a holder that never fetches.
type noTokens struct{}

func (noTokens) Token(context.Context) (string, error) { return "", nil }
