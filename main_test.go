package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-integrations-golib/auth"
	"qits.wohlben.eu/qits-integrations-golib/pgtest"
	"qits.wohlben.eu/qits-integrations-golib/tlscert"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
)

var mainDBSeq atomic.Int64

func TestMain(m *testing.M) {
	os.Exit(pgtest.Run(m))
}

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

func createTempDB(t *testing.T, prefix string) string {
	t.Helper()
	ctx := context.Background()
	adminDSN := pgtest.DSN(t)
	dbName := fmt.Sprintf("%s_%d_%d", prefix, os.Getpid(), mainDBSeq.Add(1))
	conn, err := pgx.Connect(ctx, adminDSN)
	if err != nil {
		t.Fatalf("connect admin postgres: %v", err)
	}
	if _, err := conn.Exec(ctx, "CREATE DATABASE "+dbName); err != nil {
		_ = conn.Close(ctx)
		t.Fatalf("create db %s: %v", dbName, err)
	}
	_ = conn.Close(ctx)

	u, err := url.Parse(adminDSN)
	if err != nil {
		t.Fatalf("parse admin dsn: %v", err)
	}
	u.Path = "/" + dbName
	return u.String()
}

func TestIgnoreHangupsAndCertificateAndIngressOptions(t *testing.T) {
	// ignoreHangups swallows SIGHUP and stops cleanly.
	stop := ignoreHangups(slog.Default())
	_ = syscall.Kill(os.Getpid(), syscall.SIGHUP)
	time.Sleep(15 * time.Millisecond)
	stop()

	// certificateFromEnv returns nil when TLS disabled or env unset.
	cfg := config.ShippedDefaults("example.test")
	cfg.Ingress.TLS = false
	if h, err := certificateFromEnv(cfg, fakeTokenSource{}); err != nil || h != nil {
		t.Fatalf("expected nil holder when TLS disabled: %v, %v", h, err)
	}
	cfg.Ingress.TLS = true
	t.Setenv(tlscert.EnvCertFile, "")
	t.Setenv(tlscert.EnvKeyFile, "")
	if h, err := certificateFromEnv(cfg, fakeTokenSource{}); err != nil || h != nil {
		t.Fatalf("expected nil holder when cert env empty: %v, %v", h, err)
	}

	// certificateFromEnv constructs Holder when cert env points at a real PEM pair.
	certPath, keyPath := writeSelfSignedCert(t)
	t.Setenv(tlscert.EnvCertFile, certPath)
	t.Setenv(tlscert.EnvKeyFile, keyPath)
	holder, err := certificateFromEnv(cfg, fakeTokenSource{})
	if err != nil || holder == nil {
		t.Fatalf("expected holder when cert env set: %v, %v", holder, err)
	}

	// ingressOptions returns empty options when certificate is nil, full options when present.
	if opts := ingressOptions(cfg, nil, nil, nil, slog.Default()); opts.Gate != nil || opts.Session != nil || opts.CORS {
		t.Fatalf("expected empty ingress options without cert: %+v", opts)
	}
	opts := ingressOptions(cfg, holder, auth.NewValidator(), nil, slog.Default())
	if !opts.CORS || opts.Gate == nil || opts.Session == nil || opts.Domain != "example.test" {
		t.Fatalf("unexpected ingress options with cert: %+v", opts)
	}
}

func TestRunServiceStartsServesHealthAndShutsDownCleanly(t *testing.T) {
	mainDSN := createTempDB(t, "orch_main")
	esDSN := createTempDB(t, "orch_es")

	t.Setenv("QITS_DOMAIN", "example.test")
	t.Setenv("QITS_HTTP_ADDR", "127.0.0.1:0")
	t.Setenv("QITS_INGRESS_TLS_ENABLED", "false")
	t.Setenv("QITS_EVENTSTREAM_ENABLED", "false")
	t.Setenv("QITS_RESOURCE_DB_URL", mainDSN)
	t.Setenv("QITS_RESOURCE_EVENTSTREAM_URL", esDSN)
	t.Setenv("QITS_RESOURCE_IDP_CLIENT_ID", "test-client")
	t.Setenv("QITS_RESOURCE_IDP_CLIENT_SECRET", "test-secret")
	t.Setenv("QITS_RESOURCE_IDP_URL", "http://127.0.0.1:1")
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	readyAddr := make(chan net.Addr, 1)
	errCh := make(chan error, 1)
	go func() {
		errCh <- runService(ctx, func(plain, _ net.Addr) {
			readyAddr <- plain
		})
	}()

	var addr net.Addr
	select {
	case addr = <-readyAddr:
	case err := <-errCh:
		t.Fatalf("runService exited early: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("runService did not start listening within 10s")
	}

	// Hit /orchestrator/q/health/ready and /orchestrator/q/openapi on the live server.
	resp, err := http.Get("http://" + addr.String() + "/orchestrator/q/health/ready")
	if err != nil {
		t.Fatalf("GET health/ready: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("health/ready status = %d, want 200", resp.StatusCode)
	}

	resp2, err := http.Get("http://" + addr.String() + "/orchestrator/q/openapi")
	if err != nil {
		t.Fatalf("GET openapi: %v", err)
	}
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("openapi status = %d, want 200", resp2.StatusCode)
	}

	cancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("runService shutdown error: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("runService did not shut down cleanly")
	}
}
