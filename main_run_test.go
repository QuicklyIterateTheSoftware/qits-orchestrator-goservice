package main

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/pgtest"
	"qits.wohlben.eu/qits-integrations-golib/tlscert"
	"qits.wohlben.eu/qits-orchestrator-goservice/migrations"
)

// tempDB makes a database for one test and runs setup in it.
func tempDB(t *testing.T, setup ...string) string {
	t.Helper()
	return pgtest.Database(t, func(ctx context.Context, dsn string) error {
		if len(setup) == 0 {
			return nil
		}
		conn, err := pgx.Connect(ctx, dsn)
		if err != nil {
			return err
		}
		defer conn.Close(ctx)
		for _, stmt := range setup {
			if _, err := conn.Exec(ctx, stmt); err != nil {
				return fmt.Errorf("%s: %w", stmt, err)
			}
		}
		return nil
	})
}

// missingDB names a database that does not exist on the test server: the
// process's own database name, which no other process shares, with a suffix.
func missingDB(t *testing.T) string {
	t.Helper()
	u, err := url.Parse(pgtest.DSN(t))
	if err != nil {
		t.Fatal(err)
	}
	u.Path += "_missing"
	return u.String()
}

// serviceEnv is the environment a deployment hands the service, behind the edge: no certificate,
// no eventstream, every peer unreachable.
func serviceEnv(t *testing.T, mainDSN, esDSN, idpURL string) {
	t.Helper()
	for k, v := range map[string]string{
		"QITS_DOMAIN":                     "example.test",
		"QITS_HTTP_ADDR":                  "127.0.0.1:0",
		"QITS_TLS_ADDR":                   "127.0.0.1:0",
		"QITS_INGRESS_TLS_ENABLED":        "false",
		"QITS_EVENTSTREAM_ENABLED":        "false",
		"QITS_EVENTS_URL":                 "http://127.0.0.1:1",
		"QITS_RESOURCE_DB_URL":            mainDSN,
		"QITS_RESOURCE_EVENTSTREAM_URL":   esDSN,
		"QITS_RESOURCE_IDP_CLIENT_ID":     "test-client",
		"QITS_RESOURCE_IDP_CLIENT_SECRET": "test-secret",
		"QITS_RESOURCE_IDP_URL":           idpURL,
		"QITS_DB_RETRY_DEADLINE":          "2s",
		"OTEL_EXPORTER_OTLP_ENDPOINT":     "",
		tlscert.EnvCertFile:               "",
		tlscert.EnvKeyFile:                "",
	} {
		t.Setenv(k, v)
	}
}

// TestRunServiceRefusesToStartOnEveryBrokenPrerequisite walks runService's start-up order and
// breaks one prerequisite at a time; each must end the start with an error naming it.
func TestRunServiceRefusesToStartOnEveryBrokenPrerequisite(t *testing.T) {
	const badMigrations = "CREATE TABLE schema_migrations (unexpected int)"
	certPath, keyPath := writeSelfSignedCert(t)
	cases := []struct {
		name    string
		mainDB  func(t *testing.T) string
		esDB    func(t *testing.T) string
		env     map[string]string
		wantErr string
	}{
		{name: "configuration", env: map[string]string{"QITS_DB_RETRY_DEADLINE": "bogus"}, wantErr: "duration"},
		{name: "idp client", env: map[string]string{"QITS_RESOURCE_IDP_CLIENT_ID": ""}, wantErr: "no idp client configured"},
		{name: "half a certificate pair", env: map[string]string{"QITS_INGRESS_TLS_ENABLED": "true", tlscert.EnvCertFile: certPath}, wantErr: "half a certificate pair"},
		{name: "primary database", mainDB: missingDB, wantErr: "open primary db"},
		{name: "primary migrations", mainDB: func(t *testing.T) string { return tempDB(t, badMigrations) }, wantErr: "apply primary migrations"},
		{name: "eventstream database url", env: map[string]string{"QITS_RESOURCE_EVENTSTREAM_URL": ""}, wantErr: "load eventstream db config"},
		{name: "eventstream database", esDB: missingDB, wantErr: "open eventstream db"},
		{
			name: "eventstream adoption",
			esDB: func(t *testing.T) string {
				return tempDB(t, "CREATE TABLE outbox_event (x int)", badMigrations)
			},
			wantErr: "adopt eventstream schema",
		},
		{name: "eventstream migrations", esDB: func(t *testing.T) string { return tempDB(t, badMigrations) }, wantErr: "apply eventstream migrations"},
		{name: "eventstream bus", env: map[string]string{"QITS_EVENTSTREAM_ENABLED": "true", "QITS_EVENTSTREAM_NAME_PREFIX": "1 bad"}, wantErr: "init eventstream"},
		{name: "schedule", env: map[string]string{"QITS_ORCHESTRATOR_GC_CRON": "not a cron"}, wantErr: "start schedules"},
		{name: "plain listener", env: map[string]string{"QITS_HTTP_ADDR": "127.0.0.1:99999"}, wantErr: "invalid port"},
		{
			name:    "tls listener",
			env:     map[string]string{"QITS_INGRESS_TLS_ENABLED": "true", tlscert.EnvCertFile: certPath, tlscert.EnvKeyFile: keyPath, "QITS_TLS_ADDR": "127.0.0.1:99999"},
			wantErr: "invalid port",
		},
	}
	goodMain := tempDB(t)
	goodES := tempDB(t)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mainDSN, esDSN := goodMain, goodES
			if tc.mainDB != nil {
				mainDSN = tc.mainDB(t)
			}
			if tc.esDB != nil {
				esDSN = tc.esDB(t)
			}
			serviceEnv(t, mainDSN, esDSN, "http://127.0.0.1:1/idp")
			t.Setenv("QITS_CERTIFICATES_CLIENT_URL", "https://127.0.0.1:1/a1")
			for k, v := range tc.env {
				t.Setenv(k, v)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			err := runService(ctx, func(net.Addr, net.Addr) { t.Error("the service started listening") })
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("runService = %v, want an error containing %q", err, tc.wantErr)
			}
		})
	}
}

func TestStartAnswersOneOnAFailedStart(t *testing.T) {
	serviceEnv(t, "postgres://unused", "postgres://unused", "http://127.0.0.1:1/idp")
	t.Setenv("QITS_DB_RETRY_DEADLINE", "bogus")
	if code := start(); code != 1 {
		t.Fatalf("start() = %d, want 1", code)
	}
}

func TestStartAnswersZeroWhenSIGTERMStopsIt(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	serviceEnv(t, tempDB(t), tempDB(t), "http://127.0.0.1:1/idp")
	t.Setenv("QITS_HTTP_ADDR", addr)

	done := make(chan int, 1)
	go func() { done <- start() }()
	deadline := time.Now().Add(20 * time.Second)
	for {
		resp, err := http.Get("http://" + addr + "/orchestrator/q/health/live")
		if err == nil {
			resp.Body.Close()
			break
		}
		select {
		case code := <-done:
			t.Fatalf("start() returned %d before it listened", code)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("start() never listened")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err := syscall.Kill(os.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case code := <-done:
		if code != 0 {
			t.Fatalf("start() = %d, want 0", code)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("SIGTERM did not stop start()")
	}
}

// qits-4829: what the shutdown of the process before cut short is run again.
func TestAStartedServiceRunsAnInterruptedRunAgain(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	mainDSN := tempDB(t)
	poolCfg, err := pgxpool.ParseConfig(mainDSN)
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.Open(ctx, poolCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if _, err := migrations.Apply(ctx, pool); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO op_run (id, kind, trigger, dry_run, status, started_at)
		VALUES (gen_random_uuid(), 'sbom-check', 'manual', false, 'INTERRUPTED', now() - interval '1 minute')`); err != nil {
		t.Fatal(err)
	}

	serviceEnv(t, mainDSN, tempDB(t), "http://127.0.0.1:1/idp")
	done := make(chan error, 1)
	go func() { done <- runService(ctx, nil) }()
	deadline := time.Now().Add(20 * time.Second)
	for again := 0; again != 1; {
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM op_run WHERE kind = 'sbom-check' AND trigger = 'manual' AND status <> 'INTERRUPTED'`).Scan(&again); err != nil {
			t.Fatal(err)
		}
		if time.Now().After(deadline) {
			t.Fatal("the interrupted run was not run again")
		}
		time.Sleep(20 * time.Millisecond)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
