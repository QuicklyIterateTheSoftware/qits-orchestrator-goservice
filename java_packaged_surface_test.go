package main

// Ports of PackagedSurfaceIT and TokenValidationBootstrapIT (the whole service as it boots, gate
// on), of the callers through direct ingress (IngressCallersTest, EdgeModeIngressTest) and of the
// idp client's resource variables (QitsOidcClientResourceEnvTest): runService against a test
// Postgres, a fake idp and peers that cannot be reached.

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-integrations-golib/auth"
	"qits.wohlben.eu/qits-integrations-golib/tlscert"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/gc"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/run"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/testkit"
)

const servedHost = "orchestrator.qits.example.test"

// call sends one request and returns its status and body.
func call(t *testing.T, client *http.Client, method, url, token string, headers map[string]string, body string) (int, []byte) {
	t.Helper()
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		if k == "Host" {
			req.Host = v
			continue
		}
		req.Header.Set(k, v)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	defer resp.Body.Close()
	var buf bytes.Buffer
	_, _ = buf.ReadFrom(resp.Body)
	return resp.StatusCode, buf.Bytes()
}

func TestJavaPackagedSurfaceWithDirectIngress(t *testing.T) {
	idp := testkit.NewIdp(t)
	mainDSN := tempDB(t, "orch_main")
	serviceEnv(t, mainDSN, tempDB(t, "orch_es"), idp.URL)
	certPath, keyPath := writeSelfSignedCert(t)
	for k, v := range map[string]string{
		"QITS_INGRESS_TLS_ENABLED":                 "true",
		tlscert.EnvCertFile:                        certPath,
		tlscert.EnvKeyFile:                         keyPath,
		tlscert.EnvServedHosts:                     servedHost,
		"QITS_CERTIFICATES_CLIENT_URL":             "https://127.0.0.1:1/a1",
		"QITS_EVENTSTREAM_ENABLED":                 "true",
		"QITS_ORCHESTRATOR_GC_PINS_RETRY_ATTEMPTS": "1",
	} {
		t.Setenv(k, v)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	type addrs struct{ plain, secure net.Addr }
	ready := make(chan addrs, 1)
	errCh := make(chan error, 1)
	go func() {
		errCh <- runService(ctx, func(plain, secure net.Addr) { ready <- addrs{plain, secure} })
	}()
	var a addrs
	select {
	case a = <-ready:
	case err := <-errCh:
		t.Fatalf("runService exited early: %v", err)
	case <-time.After(20 * time.Second):
		t.Fatal("runService did not start listening")
	}
	if a.secure == nil {
		t.Fatal("a deployment with a certificate serves TLS")
	}
	plain := "http://" + a.plain.String()
	client := &http.Client{Timeout: 10 * time.Second}
	admin := idp.Mint(t, "operator", "qits:admin")

	t.Run("the readiness endpoint is where the deployment looks for it, anonymously", func(t *testing.T) {
		code, body := call(t, client, http.MethodGet, plain+"/orchestrator/q/health/ready", "", nil, "")
		if code != http.StatusOK || !strings.Contains(string(body), `"UP"`) {
			t.Fatalf("ready = %d %s", code, body)
		}
	})

	// TokenValidationBootstrapIT#serviceBootFetchesJwksAndAcceptsPlatformTokens and
	// #aStrangersTokenIsRefused; PackagedSurfaceIT#thereIsNoAnonymousSurface.
	t.Run("the gate", func(t *testing.T) {
		for _, tc := range []struct {
			name, token string
			want        int
		}{
			{"nobody", "", http.StatusUnauthorized},
			{"a platform token", idp.Mint(t, "a-platform-service", "qits:system"), http.StatusOK},
			{"an operator", admin, http.StatusOK},
			{"a real caller with the wrong role", idp.Mint(t, "someone", "qits:reader"), http.StatusForbidden},
		} {
			if code, body := call(t, client, http.MethodGet, plain+"/orchestrator/api/processes", tc.token, nil, ""); code != tc.want {
				t.Errorf("%s = %d %s, want %d", tc.name, code, body, tc.want)
			}
		}
		code, body := call(t, client, http.MethodGet, plain+"/orchestrator/api/processes", admin, nil, "")
		var list []run.ProcessDto
		if code != http.StatusOK || json.Unmarshal(body, &list) != nil || len(list) != 3 {
			t.Fatalf("the catalogue = %d %s", code, body)
		}
	})

	// IngressCallersTest#onlyHealthIsAnonymous, #theLandingPageReadsTheProcessesWithAPersonsJwt.
	t.Run("the callers", func(t *testing.T) {
		if code, _ := call(t, client, http.MethodGet, plain+"/orchestrator/q/openapi", "", nil, ""); code != http.StatusUnauthorized {
			t.Errorf("the api document without a session = %d, want 401", code)
		}
		landing := "https://qits.example.test"
		code, _ := call(t, client, http.MethodOptions, plain+"/orchestrator/api/processes", "", map[string]string{
			"Origin": landing, "Access-Control-Request-Method": "GET",
		}, "")
		if code != http.StatusNoContent {
			t.Errorf("preflight = %d, want 204", code)
		}
	})

	// IngressCallersTest#aTlsRequestForAnotherNameIs421, and the same read over 443.
	t.Run("tls", func(t *testing.T) {
		tlsClient := &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{
			TLSClientConfig: &tls.Config{InsecureSkipVerify: true, ServerName: servedHost}, //nolint:gosec // self-signed test certificate
		}}
		secure := "https://" + a.secure.String()
		if code, body := call(t, tlsClient, http.MethodGet, secure+"/orchestrator/api/processes", admin, map[string]string{"Host": servedHost}, ""); code != http.StatusOK {
			t.Errorf("over TLS = %d %s", code, body)
		}
		if code, _ := call(t, tlsClient, http.MethodGet, secure+"/orchestrator/q/health/ready", "", map[string]string{"Host": "other.qits.example.test"}, ""); code != http.StatusMisdirectedRequest {
			t.Errorf("another name = %d, want 421", code)
		}
	})

	// PackagedSurfaceIT#aRunStartsAsA202AndItsFailureIsCarriedAllTheWayIntoAReadableRow: the idp
	// mints no bearer for this service, so every peer step fails closed before dialling.
	t.Run("a run's failure is carried into a readable row", func(t *testing.T) {
		code, body := call(t, client, http.MethodPost, plain+"/orchestrator/api/processes/gc/runs", admin, nil, `{"dryRun":false}`)
		var started struct{ ID string }
		if code != http.StatusAccepted || json.Unmarshal(body, &started) != nil || started.ID == "" {
			t.Fatalf("start = %d %s", code, body)
		}
		var detail run.RunDetailDto
		deadline := time.Now().Add(60 * time.Second)
		for {
			code, body := call(t, client, http.MethodGet, plain+"/orchestrator/api/runs/"+started.ID, admin, nil, "")
			if code != http.StatusOK || json.Unmarshal(body, &detail) != nil {
				t.Fatalf("read = %d %s", code, body)
			}
			if detail.Status != "RUNNING" || time.Now().After(deadline) {
				break
			}
			time.Sleep(50 * time.Millisecond)
		}
		steps := gc.New(config.ShippedDefaults("").Gc).Steps()
		if detail.Status != "FAILED" || len(detail.Steps) != len(steps) {
			t.Fatalf("run = %s with %d steps", detail.Status, len(detail.Steps))
		}
		first := detail.Steps[0]
		if first.Status != "FAILED" || first.Error == nil || !strings.Contains(*first.Error, "was not called") {
			t.Fatalf("first step = %+v", first)
		}
		for _, s := range detail.Steps {
			if s.ID == gc.StepArtifactsPlan && (s.Status != "SKIPPED" || s.Error == nil || !strings.Contains(*s.Error, "skipped:")) {
				t.Fatalf("artifacts.plan = %+v", s)
			}
		}
		conn, err := pgx.Connect(context.Background(), mainDSN)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close(context.Background())
		var rows int
		if err := conn.QueryRow(context.Background(), "select count(*) from op_step where run_id = $1::uuid", started.ID).Scan(&rows); err != nil || rows != len(steps) {
			t.Fatalf("op_step rows = %d (%v), want %d", rows, err, len(steps))
		}
	})

	cancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("runService shutdown error: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("runService did not shut down")
	}
}

// TestNothingOfDirectIngressIsOnBehindTheEdge ports EdgeModeIngressTest: without the deployer's
// certificate there is no TLS, no gate, no CORS and no session gate; with it and the gate turned
// off, only CORS.
func TestNothingOfDirectIngressIsOnBehindTheEdge(t *testing.T) {
	cfg := config.ShippedDefaults("example.test")
	t.Setenv(tlscert.EnvCertFile, "")
	t.Setenv(tlscert.EnvKeyFile, "")
	holder, err := certificateFromEnv(cfg, fakeTokenSource{})
	if err != nil || holder != nil {
		t.Fatalf("behind the edge: %v %v", holder, err)
	}
	if o := ingressOptions(cfg, nil, auth.NewValidator(), nil, slog.Default()); o.CORS || o.Gate != nil || o.Session != nil || o.Domain != "" {
		t.Fatalf("behind the edge: %+v", o)
	}

	certPath, keyPath := writeSelfSignedCert(t)
	t.Setenv(tlscert.EnvCertFile, certPath)
	t.Setenv(tlscert.EnvKeyFile, keyPath)
	holder, err = certificateFromEnv(cfg, fakeTokenSource{})
	if err != nil || holder == nil {
		t.Fatalf("with a certificate: %v %v", holder, err)
	}
	cfg.Ingress.Gate = false
	if o := ingressOptions(cfg, holder, auth.NewValidator(), nil, slog.Default()); !o.CORS || o.Gate != nil || o.Session != nil {
		t.Fatalf("gate off: %+v", o)
	}
}

// TestTheResourceEnvResolvesTheQitsClient ports QitsOidcClientResourceEnvTest: the one client the
// service mints peer bearers with is the deployer's resource triple.
func TestTheResourceEnvResolvesTheQitsClient(t *testing.T) {
	t.Setenv("QITS_RESOURCE_IDP_CLIENT_ID", "resource-dev-qits-orchestrator")
	t.Setenv("QITS_RESOURCE_IDP_CLIENT_SECRET", "resource-secret")
	t.Setenv("QITS_RESOURCE_IDP_URL", "http://resource-idp:8080/idp")
	c, err := auth.FromEnv()
	if err != nil {
		t.Fatal(err)
	}
	if c.ClientID != "resource-dev-qits-orchestrator" || c.ClientSecret != "resource-secret" || c.TokenURL != "http://resource-idp:8080/idp/token" {
		t.Fatalf("client = %+v", c)
	}
}
