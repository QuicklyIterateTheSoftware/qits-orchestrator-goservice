package bus

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"log/slog"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"

	"qits.wohlben.eu/qits-eventstream-golib"
	"qits.wohlben.eu/qits-integrations-golib/tlscert"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/run"
)

type fakeTokenSource struct{}

func (fakeTokenSource) Token(context.Context) (string, error) { return "test-token", nil }

func writeSelfSignedCert(t *testing.T) (certPath, keyPath string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "test.local"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create cert: %v", err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatalf("marshal key: %v", err)
	}
	dir := t.TempDir()
	certPath = filepath.Join(dir, "cert.pem")
	keyPath = filepath.Join(dir, "key.pem")
	if err := os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatalf("write cert: %v", err)
	}
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
		t.Fatalf("write key: %v", err)
	}
	return certPath, keyPath
}

type spyTrigger struct {
	calls []DeploymentActivePayload
}

func (s *spyTrigger) OnDeploymentActive(app, ver, env string) {
	s.calls = append(s.calls, DeploymentActivePayload{
		ApplicationName: app,
		Version:         ver,
		EnvironmentName: env,
	})
}

func TestListenersDeploymentActiveAndCertificate(t *testing.T) {
	trig := &spyTrigger{}
	listeners := Listeners(Deps{DeployTrigger: trig, Log: slog.Default()})
	if len(listeners) != 1 || listeners[0].ConsumerID != ConsumerDeploymentActive {
		t.Fatalf("unexpected listeners without cert: %+v", listeners)
	}

	// Valid DeploymentActive frame reaches DeployTrigger.
	err := listeners[0].Handle(context.Background(), nil, eventstream.Frame{
		ID:      "evt-1",
		Name:    EventDeploymentActive,
		Payload: `{"applicationName":"qits-ci","version":"2026.1219.1","environmentName":"dev"}`,
	})
	if err != nil {
		t.Fatalf("valid frame error: %v", err)
	}
	if len(trig.calls) != 1 || trig.calls[0].ApplicationName != "qits-ci" || trig.calls[0].EnvironmentName != "dev" {
		t.Fatalf("unexpected trigger calls: %+v", trig.calls)
	}

	// Poison payload settles cleanly (returns nil so watermark does not stall).
	err = listeners[0].Handle(context.Background(), nil, eventstream.Frame{
		ID:      "evt-poison",
		Name:    EventDeploymentActive,
		Payload: `{not-json`,
	})
	if err != nil {
		t.Fatalf("poison frame must settle cleanly, got error: %v", err)
	}
	if len(trig.calls) != 1 {
		t.Fatalf("poison frame must not invoke trigger, calls=%d", len(trig.calls))
	}

	// Nil DeployTrigger is a safe no-op.
	nilListeners := Listeners(Deps{Log: slog.Default()})
	if err := nilListeners[0].Handle(context.Background(), nil, eventstream.Frame{Payload: `{}`}); err != nil {
		t.Fatalf("nil trigger error: %v", err)
	}

	// With a certificate holder, a second durable listener is registered.
	certPath, keyPath := writeSelfSignedCert(t)
	holder, err := tlscert.New(tlscert.Options{
		CertFile: certPath,
		KeyFile:  keyPath,
		Tokens:   fakeTokenSource{},
	})
	if err != nil {
		t.Fatalf("tlscert.New: %v", err)
	}
	withCert := Listeners(Deps{DeployTrigger: trig, Certificate: holder, Log: slog.Default()})
	if len(withCert) != 2 || withCert[1].ConsumerID != ConsumerCertificates {
		t.Fatalf("expected 2 listeners with cert, got %d", len(withCert))
	}
	// Invoking the certificate handler delegates to holder.HandleEvent.
	_ = withCert[1].Handle(context.Background(), nil, eventstream.Frame{
		Name:    tlscert.EventIssued,
		Payload: `{}`,
	})
}

func TestAnnouncerObservesAndSetBus(t *testing.T) {
	ann := NewAnnouncer(slog.Default())
	ann.SetBus(nil)

	var seen []string
	ann.SetObserver(func(name string) { seen = append(seen, name) })

	now := time.Now().UTC()
	ann.RunChanged(context.Background(), run.RunChange{
		Kind:      "gc",
		RunID:     "run-1",
		Status:    process.StatusRunning,
		Trigger:   process.TriggerManual,
		DryRun:    true,
		StartedAt: now,
		ChangedAt: now,
	})
	ann.RunChanged(context.Background(), run.RunChange{
		Kind:       "gc",
		RunID:      "run-1",
		Status:     process.StatusSucceeded,
		Trigger:    process.TriggerManual,
		DryRun:     true,
		StartedAt:  now,
		FinishedAt: &now,
		ChangedAt:  now,
	})
	ann.StepChanged(context.Background(), run.StepChange{
		Kind:      "gc",
		RunID:     "run-1",
		StepID:    "usage.before",
		Status:    process.StatusSucceeded,
		ChangedAt: now,
	})
	if len(seen) != 3 || seen[0] != EventProcessRunChanged || seen[1] != EventProcessRunChanged || seen[2] != EventProcessRunStepChanged {
		t.Fatalf("unexpected observed events: %v", seen)
	}
}
