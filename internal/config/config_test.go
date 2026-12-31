package config

import (
	"testing"
	"time"
)

func TestParseAndFormatISODuration(t *testing.T) {
	cases := []struct {
		raw  string
		want time.Duration
		iso  string
	}{
		{"0s", 0, "PT0S"},
		{"PT10S", 10 * time.Second, "PT10S"},
		{"PT30S", 30 * time.Second, "PT30S"},
		{"PT120S", 120 * time.Second, "PT2M"},
		{"PT10M", 10 * time.Minute, "PT10M"},
		{"PT15M", 15 * time.Minute, "PT15M"},
		{"PT30M", 30 * time.Minute, "PT30M"},
		{"PT1H", time.Hour, "PT1H"},
		{"PT3H", 3 * time.Hour, "PT3H"},
		{"PT6H", 6 * time.Hour, "PT6H"},
		{"PT24H", 24 * time.Hour, "PT24H"},
		{"P1D", 24 * time.Hour, "PT24H"},
		{"P1DT2H3M4.5S", 26*time.Hour + 3*time.Minute + 4500*time.Millisecond, "PT26H3M4.5S"},
		{"15m", 15 * time.Minute, "PT15M"},
		{"-5s", -5 * time.Second, "-PT5S"},
	}
	for _, tc := range cases {
		got, err := ParseDuration(tc.raw)
		if err != nil {
			t.Fatalf("ParseDuration(%q) error: %v", tc.raw, err)
		}
		if got != tc.want {
			t.Errorf("ParseDuration(%q) = %v, want %v", tc.raw, got, tc.want)
		}
		if f := FormatISODuration(got); f != tc.iso {
			t.Errorf("FormatISODuration(%v) = %q, want %q", got, f, tc.iso)
		}
	}

	for _, bad := range []string{"", "   ", "nope", "P1X", "PT1Q", "PT1.2.3S", "P123"} {
		if _, err := ParseDuration(bad); err == nil {
			t.Errorf("ParseDuration(%q) expected error", bad)
		}
	}
}

func TestShippedDefaultsWithDomain(t *testing.T) {
	cfg := ShippedDefaults("example.test")
	if cfg.Targets.Artifacts != "https://registry.qits.example.test" {
		t.Fatalf("artifacts url = %q", cfg.Targets.Artifacts)
	}
	if cfg.Targets.Githost != "https://githost.qits.example.test" {
		t.Fatalf("githost url = %q", cfg.Targets.Githost)
	}
	if cfg.Targets.Release != "https://release.qits.example.test" {
		t.Fatalf("release url = %q", cfg.Targets.Release)
	}
	if cfg.Backup.RunnerImage != "registry.qits.example.test/qits/build-images/backup-runner:2026.1231.103218" {
		t.Fatalf("runner image = %q", cfg.Backup.RunnerImage)
	}
	if cfg.RestoreTest.Interval != 30*24*time.Hour || cfg.RestoreTest.Grace != 3*24*time.Hour || cfg.RestoreTest.PollInterval != 15*time.Minute || cfg.RestoreTest.MissedAfter != 33*24*time.Hour {
		t.Fatalf("unexpected restore-test defaults: %+v", cfg.RestoreTest)
	}
	if cfg.RestoreTest.DiskReserveBytes != 15<<30 || cfg.RestoreTest.DiskReserveRatio != 0.20 || cfg.RestoreTest.MemoryMb != 1024 {
		t.Fatalf("unexpected restore-test resource defaults: %+v", cfg.RestoreTest)
	}
	if cfg.Gc.StaleBranchesCallTimeout != 3*time.Minute {
		t.Fatalf("stale branches call timeout = %v", cfg.Gc.StaleBranchesCallTimeout)
	}
	if cfg.Gc.PinsRetryAttempts != 6 || cfg.Gc.PinsRetryDelay != 30*time.Second {
		t.Fatalf("unexpected retry defaults: %d / %v", cfg.Gc.PinsRetryAttempts, cfg.Gc.PinsRetryDelay)
	}

	if want := (KeepConfig{BodiesFor: 72 * time.Hour, RunsFor: 720 * time.Hour, NewestRuns: 20, PurgeInterval: time.Hour}); cfg.Keep != want {
		t.Fatalf("keep = %+v, want %+v", cfg.Keep, want)
	}

	empty := ShippedDefaults("")
	if empty.Targets.Artifacts != "http://dev-qits-artifacts:8080" {
		t.Fatalf("empty-domain artifacts url = %q", empty.Targets.Artifacts)
	}
}

func TestLoadAppliesEnvOverridesAndClamps(t *testing.T) {
	t.Setenv("QITS_DOMAIN", "test.example")
	t.Setenv("QITS_APP_NAME", "custom-orch")
	t.Setenv("QITS_HTTP_ADDR", ":9090")
	t.Setenv("QITS_TLS_ADDR", ":9443")
	t.Setenv("QITS_EVENTSTREAM_ENABLED", "false")
	t.Setenv("QITS_INGRESS_TLS_ENABLED", "not-a-bool") // falls back to default true
	t.Setenv("QITS_INGRESS_AUTH_ENABLED", "false")
	t.Setenv("QITS_INGRESS_CORS_ENABLED", "false")
	t.Setenv("QITS_ORCHESTRATOR_TARGETS_ARTIFACTS_URL", "http://art.local")
	t.Setenv("QITS_ORCHESTRATOR_TARGETS_DEPLOYMENTS_URL", "http://dep.local")
	t.Setenv("QITS_ORCHESTRATOR_TARGETS_PROJECTS_URL", "http://prj.local")
	t.Setenv("QITS_ORCHESTRATOR_TARGETS_GITHOST_URL", "http://git.local")
	t.Setenv("QITS_ORCHESTRATOR_TARGETS_WORKSPACES_URL", "http://ws.local")
	t.Setenv("QITS_ORCHESTRATOR_TARGETS_MAINTENANCE_URL", "http://mt.local")
	t.Setenv("QITS_ORCHESTRATOR_TARGETS_IDP_URL", "http://idp.local")
	t.Setenv("QITS_ORCHESTRATOR_TARGETS_TOGGLES_URL", "http://tog.local")
	t.Setenv("QITS_ORCHESTRATOR_TARGETS_RELEASE_URL", "http://rel.local")
	t.Setenv("QITS_ORCHESTRATOR_RESTORE_TEST_INTERVAL", "P14D")
	t.Setenv("QITS_ORCHESTRATOR_RESTORE_TEST_GRACE", "P2D")
	t.Setenv("QITS_ORCHESTRATOR_RESTORE_TEST_POLL_INTERVAL", "PT5M")
	t.Setenv("QITS_ORCHESTRATOR_RESTORE_TEST_DISK_RESERVE_BYTES", "10737418240")
	t.Setenv("QITS_ORCHESTRATOR_RESTORE_TEST_DISK_RESERVE_RATIO", "0.15")
	t.Setenv("QITS_ORCHESTRATOR_RESTORE_TEST_MEMORY_MB", "2048")
	t.Setenv("QITS_DB_RETRY_DEADLINE", "PT45S")
	t.Setenv("QITS_ORCHESTRATOR_RUNS_ABANDON_AFTER", "PT2H")
	t.Setenv("QITS_ORCHESTRATOR_RUNS_KEEP_BODIES_FOR", "P2D")
	t.Setenv("QITS_ORCHESTRATOR_RUNS_KEEP_FOR", "P10D")
	t.Setenv("QITS_ORCHESTRATOR_RUNS_KEEP_NEWEST", "7")
	t.Setenv("QITS_ORCHESTRATOR_RUNS_PURGE_INTERVAL", "PT20M")
	t.Setenv("QITS_ORCHESTRATOR_GC_CALL_TIMEOUT", "PT5M")
	t.Setenv("QITS_ORCHESTRATOR_GC_ENABLED", "false")
	t.Setenv("QITS_ORCHESTRATOR_GC_CRON", "0 0 4 * * ?")
	t.Setenv("QITS_ORCHESTRATOR_GC_TIME_ZONE", "Europe/Berlin")
	t.Setenv("QITS_ORCHESTRATOR_GC_DRY_RUN", "true")
	t.Setenv("QITS_ORCHESTRATOR_GC_DEPLOY_TRIGGER_ENABLED", "false")
	t.Setenv("QITS_ORCHESTRATOR_GC_DEPLOY_TRIGGER_QUIET_PERIOD", "PT3M")
	t.Setenv("QITS_ORCHESTRATOR_GC_DEPLOY_TRIGGER_MAX_WAIT", "PT20M")
	t.Setenv("QITS_ORCHESTRATOR_GC_BRANCH_KEEP_PREFIXES", "keep/, , hold/")
	t.Setenv("QITS_ORCHESTRATOR_GC_BASELINE_PINS_CALL_TIMEOUT", "PT7M")
	t.Setenv("QITS_ORCHESTRATOR_GC_STALE_BRANCHES_CALL_TIMEOUT", "PT4M")
	t.Setenv("QITS_ORCHESTRATOR_GC_TAGS_SWEEP_CALL_TIMEOUT", "PT20M")
	t.Setenv("QITS_ORCHESTRATOR_GC_MIRROR_SWEEP_CALL_TIMEOUT", "PT25M")
	t.Setenv("QITS_ORCHESTRATOR_GC_PINS_RETRY_ATTEMPTS", "0") // clamped to 1
	t.Setenv("QITS_ORCHESTRATOR_GC_PINS_RETRY_DELAY", "PT5S")
	t.Setenv("QITS_ORCHESTRATOR_SCAN_ENABLED", "false")
	t.Setenv("QITS_ORCHESTRATOR_SCAN_CRON", "0 15 1 * * ?")
	t.Setenv("QITS_ORCHESTRATOR_SCAN_TIME_ZONE", "UTC")
	t.Setenv("QITS_ORCHESTRATOR_SCAN_POLL_INTERVAL", "PT2S")
	t.Setenv("QITS_ORCHESTRATOR_SCAN_FOLLOW_TIMEOUT", "PT10M")
	t.Setenv("QITS_ORCHESTRATOR_SBOM_CHECK_ENABLED", "false")
	t.Setenv("QITS_ORCHESTRATOR_SBOM_CHECK_CRON", "0 45 2 * * ?")
	t.Setenv("QITS_ORCHESTRATOR_SBOM_CHECK_TIME_ZONE", "UTC")
	t.Setenv("QITS_ORCHESTRATOR_SBOM_CHECK_CALL_TIMEOUT", "PT8M")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.AppName != "custom-orch" || cfg.Addr != ":9090" || cfg.TLSAddr != ":9443" {
		t.Fatalf("unexpected basic config: %+v", cfg)
	}
	if cfg.EventstreamEnabled || !cfg.Ingress.TLS || cfg.Ingress.Gate || cfg.Ingress.CORS {
		t.Fatalf("unexpected flags: es=%v ingress=%+v", cfg.EventstreamEnabled, cfg.Ingress)
	}
	if cfg.Targets.Artifacts != "http://art.local" || cfg.Targets.Toggles != "http://tog.local" {
		t.Fatalf("unexpected targets: %+v", cfg.Targets)
	}
	if cfg.DBRetryDeadline != 45*time.Second || cfg.RunsAbandonAfter != 2*time.Hour || cfg.CallTimeout != 5*time.Minute {
		t.Fatalf("unexpected durations: %v %v %v", cfg.DBRetryDeadline, cfg.RunsAbandonAfter, cfg.CallTimeout)
	}
	if want := (KeepConfig{BodiesFor: 48 * time.Hour, RunsFor: 240 * time.Hour, NewestRuns: 7, PurgeInterval: 20 * time.Minute}); cfg.Keep != want {
		t.Fatalf("keep = %+v, want %+v", cfg.Keep, want)
	}
	if cfg.Gc.BaselinePinsCallTimeout != 7*time.Minute {
		t.Fatalf("baseline pins call timeout = %v", cfg.Gc.BaselinePinsCallTimeout)
	}
	if cfg.Gc.StaleBranchesCallTimeout != 4*time.Minute {
		t.Fatalf("stale branches call timeout = %v", cfg.Gc.StaleBranchesCallTimeout)
	}
	if cfg.Gc.DeployTriggerMaxWait != 20*time.Minute {
		t.Fatalf("deploy trigger max wait = %v", cfg.Gc.DeployTriggerMaxWait)
	}
	if cfg.Gc.PinsRetryAttempts != 1 || cfg.Gc.PinsRetryDelay != 5*time.Second {
		t.Fatalf("expected clamped retry attempts=1, got %d / %v", cfg.Gc.PinsRetryAttempts, cfg.Gc.PinsRetryDelay)
	}
	if len(cfg.Gc.BranchKeepPrefixes) != 2 || cfg.Gc.BranchKeepPrefixes[0] != "keep/" || cfg.Gc.BranchKeepPrefixes[1] != "hold/" {
		t.Fatalf("unexpected BranchKeepPrefixes: %v", cfg.Gc.BranchKeepPrefixes)
	}
	if cfg.Scan.PollInterval != 2*time.Second || cfg.SbomCheck.CallTimeout != 8*time.Minute {
		t.Fatalf("unexpected scan/sbom config: %+v / %+v", cfg.Scan, cfg.SbomCheck)
	}
	if cfg.Targets.Release != "http://rel.local" {
		t.Fatalf("release target = %q", cfg.Targets.Release)
	}
	if cfg.RestoreTest.Interval != 14*24*time.Hour || cfg.RestoreTest.Grace != 2*24*time.Hour || cfg.RestoreTest.PollInterval != 5*time.Minute {
		t.Fatalf("unexpected restore-test schedule: %+v", cfg.RestoreTest)
	}
	// MissedAfter defaults to interval + grace = 16d when not explicitly overridden.
	if cfg.RestoreTest.MissedAfter != 16*24*time.Hour {
		t.Fatalf("restore-test missedAfter = %v, want 16d", cfg.RestoreTest.MissedAfter)
	}
	if cfg.RestoreTest.DiskReserveBytes != 10<<30 || cfg.RestoreTest.DiskReserveRatio != 0.15 || cfg.RestoreTest.MemoryMb != 2048 {
		t.Fatalf("unexpected restore-test limits: %+v", cfg.RestoreTest)
	}
}

func TestLoadValidationErrors(t *testing.T) {
	badVars := []struct {
		key, val string
	}{
		{"QITS_DB_RETRY_DEADLINE", "bogus"},
		{"QITS_ORCHESTRATOR_RUNS_ABANDON_AFTER", "bogus"},
		{"QITS_ORCHESTRATOR_RUNS_KEEP_BODIES_FOR", "bogus"},
		{"QITS_ORCHESTRATOR_RUNS_KEEP_BODIES_FOR", "0"},
		{"QITS_ORCHESTRATOR_RUNS_KEEP_BODIES_FOR", "-1h"},
		{"QITS_ORCHESTRATOR_RUNS_KEEP_FOR", "bogus"},
		{"QITS_ORCHESTRATOR_RUNS_KEEP_FOR", "0"},
		{"QITS_ORCHESTRATOR_RUNS_KEEP_FOR", "-1h"},
		{"QITS_ORCHESTRATOR_RUNS_KEEP_NEWEST", "bogus"},
		{"QITS_ORCHESTRATOR_RUNS_KEEP_NEWEST", "0"},
		{"QITS_ORCHESTRATOR_RUNS_KEEP_NEWEST", "-1"},
		{"QITS_ORCHESTRATOR_RUNS_PURGE_INTERVAL", "bogus"},
		{"QITS_ORCHESTRATOR_RUNS_PURGE_INTERVAL", "0"},
		{"QITS_ORCHESTRATOR_RUNS_PURGE_INTERVAL", "-1h"},
		{"QITS_ORCHESTRATOR_GC_CALL_TIMEOUT", "bogus"},
		{"QITS_ORCHESTRATOR_GC_DEPLOY_TRIGGER_QUIET_PERIOD", "bogus"},
		{"QITS_ORCHESTRATOR_GC_DEPLOY_TRIGGER_MAX_WAIT", "bogus"},
		{"QITS_ORCHESTRATOR_GC_BASELINE_PINS_CALL_TIMEOUT", "bogus"},
		{"QITS_ORCHESTRATOR_GC_STALE_BRANCHES_CALL_TIMEOUT", "bogus"},
		{"QITS_ORCHESTRATOR_GC_TAGS_SWEEP_CALL_TIMEOUT", "bogus"},
		{"QITS_ORCHESTRATOR_GC_MIRROR_SWEEP_CALL_TIMEOUT", "bogus"},
		{"QITS_ORCHESTRATOR_GC_PINS_RETRY_ATTEMPTS", "notanint"},
		{"QITS_ORCHESTRATOR_GC_PINS_RETRY_DELAY", "bogus"},
		{"QITS_ORCHESTRATOR_SCAN_POLL_INTERVAL", "bogus"},
		{"QITS_ORCHESTRATOR_SCAN_FOLLOW_TIMEOUT", "bogus"},
		{"QITS_ORCHESTRATOR_SBOM_CHECK_CALL_TIMEOUT", "bogus"},
		{"QITS_ORCHESTRATOR_RESTORE_TEST_INTERVAL", "0s"},
		{"QITS_ORCHESTRATOR_RESTORE_TEST_GRACE", "P30D"},
		{"QITS_ORCHESTRATOR_RESTORE_TEST_GRACE", "-1h"},
		{"QITS_ORCHESTRATOR_RESTORE_TEST_POLL_INTERVAL", "0s"},
		{"QITS_ORCHESTRATOR_RESTORE_TEST_DISK_RESERVE_BYTES", "-1"},
		{"QITS_ORCHESTRATOR_RESTORE_TEST_DISK_RESERVE_RATIO", "1.0"},
		{"QITS_ORCHESTRATOR_RESTORE_TEST_MEMORY_MB", "8"},
	}
	for _, tc := range badVars {
		t.Run(tc.key+"="+tc.val, func(t *testing.T) {
			t.Setenv(tc.key, tc.val)
			if _, err := Load(); err == nil {
				t.Fatalf("Load() with %s=%q expected error", tc.key, tc.val)
			}
		})
	}
}
