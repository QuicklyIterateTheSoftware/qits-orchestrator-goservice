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
		{"15m", 15 * time.Minute, "PT15M"},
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
}

func TestShippedDefaultsWithDomain(t *testing.T) {
	cfg := ShippedDefaults("example.test")
	if cfg.Targets.Artifacts != "https://registry.qits.example.test" {
		t.Fatalf("artifacts url = %q", cfg.Targets.Artifacts)
	}
	if cfg.Targets.Githost != "https://githost.qits.example.test" {
		t.Fatalf("githost url = %q", cfg.Targets.Githost)
	}
	if cfg.Gc.PinsRetryAttempts != 6 || cfg.Gc.PinsRetryDelay != 30*time.Second {
		t.Fatalf("unexpected retry defaults: %d / %v", cfg.Gc.PinsRetryAttempts, cfg.Gc.PinsRetryDelay)
	}
	if cfg.Gc.BuildCacheKeepBytes != 10737418240 || cfg.Gc.BuilderCacheKeepBytes != 1073741824 {
		t.Fatalf("unexpected cache keep bytes: %d / %d", cfg.Gc.BuildCacheKeepBytes, cfg.Gc.BuilderCacheKeepBytes)
	}
}
