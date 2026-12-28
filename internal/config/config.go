// Package config loads runtime configuration for qits-orchestrator-goservice
// from environment variables with the exact defaults shipped by qits-orchestrator-service.
package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// Targets holds the base URLs (scheme + host, no trailing slash) for the 10 peers. System is
// qits-system-goservice, through which the gc asks every connected target to clean its host. Nodes is
// nodes-control, the landing host of the project nodes and so without qits in its name.
type Targets struct {
	Artifacts   string
	System      string
	Deployments string
	Projects    string
	Githost     string
	Workspaces  string
	Maintenance string
	Idp         string
	Toggles     string
	Nodes       string
}

// GcConfig holds policy and schedule settings for the gc process.
type GcConfig struct {
	Enabled                  bool
	Cron                     string
	TimeZone                 string
	ScheduledDryRun          bool
	DeployTriggerEnabled     bool
	DeployTriggerQuietPeriod time.Duration
	DeployTriggerMaxWait     time.Duration
	ImageKeepPrefixes        []string
	BranchKeepPrefixes       []string
	ImageMinAge              time.Duration
	VolumeMinAge             time.Duration
	BuildCacheKeepBytes      int64
	BuilderCacheKeepBytes    int64
	BaselinePinsCallTimeout  time.Duration
	StaleBranchesCallTimeout time.Duration
	TagsSweepCallTimeout     time.Duration
	MirrorSweepCallTimeout   time.Duration
	HostCleanupCallTimeout   time.Duration
	PinsRetryAttempts        int
	PinsRetryDelay           time.Duration
}

// ScanConfig holds schedule and polling settings for the scan process.
type ScanConfig struct {
	Enabled       bool
	Cron          string
	TimeZone      string
	PollInterval  time.Duration
	FollowTimeout time.Duration
}

// SbomCheckConfig holds schedule and timeout settings for the sbom-check process.
type SbomCheckConfig struct {
	Enabled     bool
	Cron        string
	TimeZone    string
	CallTimeout time.Duration
}

// IngressConfig controls direct TLS, credential gate, and CORS.
type IngressConfig struct {
	TLS  bool
	Gate bool
	CORS bool
}

// KeepConfig says for how long the audit log keeps what, counted from the start of a run.
type KeepConfig struct {
	BodiesFor     time.Duration // request and response bodies of a step
	RunsFor       time.Duration // a run and its steps
	NewestRuns    int           // of each kind, however old
	PurgeInterval time.Duration
}

// Validate refuses a limit that is zero or negative: it would delete everything.
func (k KeepConfig) Validate() error {
	for _, v := range []struct {
		key      string
		positive bool
		value    any
	}{
		{"QITS_ORCHESTRATOR_RUNS_KEEP_BODIES_FOR", k.BodiesFor > 0, k.BodiesFor},
		{"QITS_ORCHESTRATOR_RUNS_KEEP_FOR", k.RunsFor > 0, k.RunsFor},
		{"QITS_ORCHESTRATOR_RUNS_KEEP_NEWEST", k.NewestRuns > 0, k.NewestRuns},
		{"QITS_ORCHESTRATOR_RUNS_PURGE_INTERVAL", k.PurgeInterval > 0, k.PurgeInterval},
	} {
		if !v.positive {
			return fmt.Errorf("%s=%v: must be more than zero", v.key, v.value)
		}
	}
	return nil
}

// Config is the complete runtime configuration for qits-orchestrator-goservice.
type Config struct {
	AppName            string
	Domain             string
	Addr               string
	TLSAddr            string
	DBRetryDeadline    time.Duration
	EventstreamEnabled bool
	RunsAbandonAfter   time.Duration
	Keep               KeepConfig
	CallTimeout        time.Duration
	Ingress            IngressConfig
	Targets            Targets
	Gc                 GcConfig
	Scan               ScanConfig
	SbomCheck          SbomCheckConfig
}

// ShippedDefaults returns the exact shipped configuration defaults (matching
// qits-orchestrator-service's microprofile-config.properties).
func ShippedDefaults(domain string) Config {
	var targets Targets
	if domain != "" {
		targets = Targets{
			Artifacts:   "https://registry.qits." + domain,
			System:      "https://system.qits." + domain,
			Deployments: "https://deployments.qits." + domain,
			Projects:    "https://projects.qits." + domain,
			Githost:     "https://githost.qits." + domain,
			Workspaces:  "https://workspaces.qits." + domain,
			Maintenance: "https://maintenance.qits." + domain,
			Idp:         "https://idp.qits." + domain,
			Toggles:     "https://toggles.qits." + domain,
			Nodes:       "https://nodes." + domain,
		}
	} else {
		targets = TestTargets()
	}

	return Config{
		AppName:            "qits-orchestrator",
		Domain:             domain,
		Addr:               ":8080",
		TLSAddr:            ":443",
		DBRetryDeadline:    14 * time.Second,
		EventstreamEnabled: true,
		RunsAbandonAfter:   3 * time.Hour,
		Keep: KeepConfig{
			BodiesFor:     3 * 24 * time.Hour,
			RunsFor:       30 * 24 * time.Hour,
			NewestRuns:    20,
			PurgeInterval: time.Hour,
		},
		CallTimeout: 120 * time.Second,
		Ingress: IngressConfig{
			TLS:  true,
			Gate: true,
			CORS: true,
		},
		Targets: targets,
		Gc: GcConfig{
			Enabled:                  true,
			Cron:                     "0 0 3 * * ?",
			TimeZone:                 "UTC",
			ScheduledDryRun:          false,
			DeployTriggerEnabled:     true,
			DeployTriggerQuietPeriod: 10 * time.Minute,
			DeployTriggerMaxWait:     30 * time.Minute,
			ImageKeepPrefixes:        []string{"qits/build-images/", "qits/graalvmce-musl-builder"},
			BranchKeepPrefixes:       []string{"environment/", "release/"},
			ImageMinAge:              6 * time.Hour,
			VolumeMinAge:             24 * time.Hour,
			BuildCacheKeepBytes:      10737418240,
			BuilderCacheKeepBytes:    1073741824,
			BaselinePinsCallTimeout:  300 * time.Second,
			StaleBranchesCallTimeout: 180 * time.Second,
			TagsSweepCallTimeout:     900 * time.Second,
			MirrorSweepCallTimeout:   30 * time.Minute,
			HostCleanupCallTimeout:   630 * time.Second,
			PinsRetryAttempts:        6,
			PinsRetryDelay:           30 * time.Second,
		},
		Scan: ScanConfig{
			Enabled:       true,
			Cron:          "0 30 0 * * ?",
			TimeZone:      "UTC",
			PollInterval:  10 * time.Second,
			FollowTimeout: time.Hour,
		},
		SbomCheck: SbomCheckConfig{
			Enabled:     true,
			Cron:        "0 15 2 * * ?",
			TimeZone:    "UTC",
			CallTimeout: 15 * time.Minute,
		},
	}
}

// TestTargets returns the %test target URLs from microprofile-config.properties,
// used by tests and golden-master provider states.
func TestTargets() Targets {
	return Targets{
		Artifacts:   "http://dev-qits-artifacts:8080",
		System:      "http://dev-qits-system:8080",
		Deployments: "http://dev-qits-deployments:8080",
		Projects:    "http://dev-qits-projects:8080",
		Githost:     "http://dev-qits-githost-goservice:8080",
		Workspaces:  "http://dev-qits-workspaces-goservice:8080",
		Maintenance: "http://dev-qits-maintenance:8080",
		Idp:         "http://dev-qits-idp:8080",
		Toggles:     "http://dev-qits-toggles:8080",
		Nodes:       "http://nodes-control:8080",
	}
}

// Load reads configuration from the process environment.
func Load() (Config, error) {
	domain := strings.TrimSpace(os.Getenv("QITS_DOMAIN"))
	cfg := ShippedDefaults(domain)

	cfg.AppName = envString("QITS_APP_NAME", cfg.AppName)
	cfg.Addr = envString("QITS_HTTP_ADDR", cfg.Addr)
	cfg.TLSAddr = envString("QITS_TLS_ADDR", cfg.TLSAddr)
	cfg.EventstreamEnabled = envBool("QITS_EVENTSTREAM_ENABLED", cfg.EventstreamEnabled)
	cfg.Ingress.TLS = envBool("QITS_INGRESS_TLS_ENABLED", cfg.Ingress.TLS)
	cfg.Ingress.Gate = envBool("QITS_INGRESS_AUTH_ENABLED", cfg.Ingress.Gate)
	cfg.Ingress.CORS = envBool("QITS_INGRESS_CORS_ENABLED", cfg.Ingress.CORS)

	cfg.Targets.Artifacts = envString("QITS_ORCHESTRATOR_TARGETS_ARTIFACTS_URL", cfg.Targets.Artifacts)
	cfg.Targets.System = envString("QITS_ORCHESTRATOR_TARGETS_SYSTEM_URL", cfg.Targets.System)
	cfg.Targets.Deployments = envString("QITS_ORCHESTRATOR_TARGETS_DEPLOYMENTS_URL", cfg.Targets.Deployments)
	cfg.Targets.Projects = envString("QITS_ORCHESTRATOR_TARGETS_PROJECTS_URL", cfg.Targets.Projects)
	cfg.Targets.Githost = envString("QITS_ORCHESTRATOR_TARGETS_GITHOST_URL", cfg.Targets.Githost)
	cfg.Targets.Workspaces = envString("QITS_ORCHESTRATOR_TARGETS_WORKSPACES_URL", cfg.Targets.Workspaces)
	cfg.Targets.Maintenance = envString("QITS_ORCHESTRATOR_TARGETS_MAINTENANCE_URL", cfg.Targets.Maintenance)
	cfg.Targets.Idp = envString("QITS_ORCHESTRATOR_TARGETS_IDP_URL", cfg.Targets.Idp)
	cfg.Targets.Toggles = envString("QITS_ORCHESTRATOR_TARGETS_TOGGLES_URL", cfg.Targets.Toggles)
	cfg.Targets.Nodes = envString("QITS_ORCHESTRATOR_TARGETS_NODES_URL", cfg.Targets.Nodes)

	var err error
	if cfg.DBRetryDeadline, err = envDuration("QITS_DB_RETRY_DEADLINE", cfg.DBRetryDeadline); err != nil {
		return Config{}, err
	}
	if cfg.RunsAbandonAfter, err = envDuration("QITS_ORCHESTRATOR_RUNS_ABANDON_AFTER", cfg.RunsAbandonAfter); err != nil {
		return Config{}, err
	}
	if cfg.Keep.BodiesFor, err = envDuration("QITS_ORCHESTRATOR_RUNS_KEEP_BODIES_FOR", cfg.Keep.BodiesFor); err != nil {
		return Config{}, err
	}
	if cfg.Keep.RunsFor, err = envDuration("QITS_ORCHESTRATOR_RUNS_KEEP_FOR", cfg.Keep.RunsFor); err != nil {
		return Config{}, err
	}
	if cfg.Keep.NewestRuns, err = envInt("QITS_ORCHESTRATOR_RUNS_KEEP_NEWEST", cfg.Keep.NewestRuns); err != nil {
		return Config{}, err
	}
	if cfg.Keep.PurgeInterval, err = envDuration("QITS_ORCHESTRATOR_RUNS_PURGE_INTERVAL", cfg.Keep.PurgeInterval); err != nil {
		return Config{}, err
	}
	if err := cfg.Keep.Validate(); err != nil {
		return Config{}, err
	}
	if cfg.CallTimeout, err = envDuration("QITS_ORCHESTRATOR_GC_CALL_TIMEOUT", cfg.CallTimeout); err != nil {
		return Config{}, err
	}

	cfg.Gc.Enabled = envBool("QITS_ORCHESTRATOR_GC_ENABLED", cfg.Gc.Enabled)
	cfg.Gc.Cron = envString("QITS_ORCHESTRATOR_GC_CRON", cfg.Gc.Cron)
	cfg.Gc.TimeZone = envString("QITS_ORCHESTRATOR_GC_TIME_ZONE", cfg.Gc.TimeZone)
	cfg.Gc.ScheduledDryRun = envBool("QITS_ORCHESTRATOR_GC_DRY_RUN", cfg.Gc.ScheduledDryRun)
	cfg.Gc.DeployTriggerEnabled = envBool("QITS_ORCHESTRATOR_GC_DEPLOY_TRIGGER_ENABLED", cfg.Gc.DeployTriggerEnabled)
	if cfg.Gc.DeployTriggerQuietPeriod, err = envDuration("QITS_ORCHESTRATOR_GC_DEPLOY_TRIGGER_QUIET_PERIOD", cfg.Gc.DeployTriggerQuietPeriod); err != nil {
		return Config{}, err
	}
	if cfg.Gc.DeployTriggerMaxWait, err = envDuration("QITS_ORCHESTRATOR_GC_DEPLOY_TRIGGER_MAX_WAIT", cfg.Gc.DeployTriggerMaxWait); err != nil {
		return Config{}, err
	}
	cfg.Gc.ImageKeepPrefixes = envList("QITS_ORCHESTRATOR_GC_IMAGE_KEEP_PREFIXES", cfg.Gc.ImageKeepPrefixes)
	cfg.Gc.BranchKeepPrefixes = envList("QITS_ORCHESTRATOR_GC_BRANCH_KEEP_PREFIXES", cfg.Gc.BranchKeepPrefixes)
	if cfg.Gc.ImageMinAge, err = envDuration("QITS_ORCHESTRATOR_GC_IMAGE_MIN_AGE", cfg.Gc.ImageMinAge); err != nil {
		return Config{}, err
	}
	if cfg.Gc.VolumeMinAge, err = envDuration("QITS_ORCHESTRATOR_GC_VOLUME_MIN_AGE", cfg.Gc.VolumeMinAge); err != nil {
		return Config{}, err
	}
	if cfg.Gc.BuildCacheKeepBytes, err = envInt64("QITS_ORCHESTRATOR_GC_BUILD_CACHE_KEEP_BYTES", cfg.Gc.BuildCacheKeepBytes); err != nil {
		return Config{}, err
	}
	if cfg.Gc.BuilderCacheKeepBytes, err = envInt64("QITS_ORCHESTRATOR_GC_BUILDER_CACHE_KEEP_BYTES", cfg.Gc.BuilderCacheKeepBytes); err != nil {
		return Config{}, err
	}
	if cfg.Gc.BaselinePinsCallTimeout, err = envDuration("QITS_ORCHESTRATOR_GC_BASELINE_PINS_CALL_TIMEOUT", cfg.Gc.BaselinePinsCallTimeout); err != nil {
		return Config{}, err
	}
	if cfg.Gc.StaleBranchesCallTimeout, err = envDuration("QITS_ORCHESTRATOR_GC_STALE_BRANCHES_CALL_TIMEOUT", cfg.Gc.StaleBranchesCallTimeout); err != nil {
		return Config{}, err
	}
	if cfg.Gc.TagsSweepCallTimeout, err = envDuration("QITS_ORCHESTRATOR_GC_TAGS_SWEEP_CALL_TIMEOUT", cfg.Gc.TagsSweepCallTimeout); err != nil {
		return Config{}, err
	}
	if cfg.Gc.MirrorSweepCallTimeout, err = envDuration("QITS_ORCHESTRATOR_GC_MIRROR_SWEEP_CALL_TIMEOUT", cfg.Gc.MirrorSweepCallTimeout); err != nil {
		return Config{}, err
	}
	if cfg.Gc.HostCleanupCallTimeout, err = envDuration("QITS_ORCHESTRATOR_GC_HOST_CLEANUP_CALL_TIMEOUT", cfg.Gc.HostCleanupCallTimeout); err != nil {
		return Config{}, err
	}
	if cfg.Gc.PinsRetryAttempts, err = envInt("QITS_ORCHESTRATOR_GC_PINS_RETRY_ATTEMPTS", cfg.Gc.PinsRetryAttempts); err != nil {
		return Config{}, err
	}
	if cfg.Gc.PinsRetryAttempts < 1 {
		cfg.Gc.PinsRetryAttempts = 1
	}
	if cfg.Gc.PinsRetryDelay, err = envDuration("QITS_ORCHESTRATOR_GC_PINS_RETRY_DELAY", cfg.Gc.PinsRetryDelay); err != nil {
		return Config{}, err
	}

	cfg.Scan.Enabled = envBool("QITS_ORCHESTRATOR_SCAN_ENABLED", cfg.Scan.Enabled)
	cfg.Scan.Cron = envString("QITS_ORCHESTRATOR_SCAN_CRON", cfg.Scan.Cron)
	cfg.Scan.TimeZone = envString("QITS_ORCHESTRATOR_SCAN_TIME_ZONE", cfg.Scan.TimeZone)
	if cfg.Scan.PollInterval, err = envDuration("QITS_ORCHESTRATOR_SCAN_POLL_INTERVAL", cfg.Scan.PollInterval); err != nil {
		return Config{}, err
	}
	if cfg.Scan.FollowTimeout, err = envDuration("QITS_ORCHESTRATOR_SCAN_FOLLOW_TIMEOUT", cfg.Scan.FollowTimeout); err != nil {
		return Config{}, err
	}

	cfg.SbomCheck.Enabled = envBool("QITS_ORCHESTRATOR_SBOM_CHECK_ENABLED", cfg.SbomCheck.Enabled)
	cfg.SbomCheck.Cron = envString("QITS_ORCHESTRATOR_SBOM_CHECK_CRON", cfg.SbomCheck.Cron)
	cfg.SbomCheck.TimeZone = envString("QITS_ORCHESTRATOR_SBOM_CHECK_TIME_ZONE", cfg.SbomCheck.TimeZone)
	if cfg.SbomCheck.CallTimeout, err = envDuration("QITS_ORCHESTRATOR_SBOM_CHECK_CALL_TIMEOUT", cfg.SbomCheck.CallTimeout); err != nil {
		return Config{}, err
	}

	return cfg, nil
}

// ParseDuration accepts both Go durations ("10m", "6h") and ISO-8601 durations ("PT10M", "PT6H", "P1DT2H").
func ParseDuration(raw string) (time.Duration, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, fmt.Errorf("empty duration")
	}
	if d, err := time.ParseDuration(s); err == nil {
		return d, nil
	}
	upper := strings.ToUpper(s)
	if !strings.HasPrefix(upper, "P") {
		return 0, fmt.Errorf("invalid duration %q", raw)
	}
	rest := upper[1:]
	var total time.Duration
	inTime := false
	for len(rest) > 0 {
		if rest[0] == 'T' {
			inTime = true
			rest = rest[1:]
			continue
		}
		i := 0
		for i < len(rest) && ((rest[i] >= '0' && rest[i] <= '9') || rest[i] == '.') {
			i++
		}
		if i == 0 || i >= len(rest) {
			return 0, fmt.Errorf("invalid ISO-8601 duration %q", raw)
		}
		val, err := strconv.ParseFloat(rest[:i], 64)
		if err != nil {
			return 0, fmt.Errorf("invalid ISO-8601 duration %q: %w", raw, err)
		}
		unit := rest[i]
		rest = rest[i+1:]
		switch {
		case !inTime && unit == 'D':
			total += time.Duration(val * float64(24*time.Hour))
		case inTime && unit == 'H':
			total += time.Duration(val * float64(time.Hour))
		case inTime && unit == 'M':
			total += time.Duration(val * float64(time.Minute))
		case inTime && unit == 'S':
			total += time.Duration(val * float64(time.Second))
		default:
			return 0, fmt.Errorf("unsupported ISO-8601 unit %q in %q", string(unit), raw)
		}
	}
	return total, nil
}

// FormatISODuration formats d like Java's Duration.toString() (e.g. PT6H, PT24H, PT3H, PT30M, PT10S).
func FormatISODuration(d time.Duration) string {
	if d == 0 {
		return "PT0S"
	}
	neg := d < 0
	if neg {
		d = -d
	}
	hours := d / time.Hour
	d %= time.Hour
	mins := d / time.Minute
	d %= time.Minute
	secs := d / time.Second
	nanos := d % time.Second

	var b strings.Builder
	if neg {
		b.WriteByte('-')
	}
	b.WriteString("PT")
	if hours > 0 {
		b.WriteString(strconv.FormatInt(int64(hours), 10))
		b.WriteByte('H')
	}
	if mins > 0 {
		b.WriteString(strconv.FormatInt(int64(mins), 10))
		b.WriteByte('M')
	}
	if secs > 0 || nanos > 0 || (hours == 0 && mins == 0) {
		if nanos == 0 {
			b.WriteString(strconv.FormatInt(int64(secs), 10))
		} else {
			frac := strings.TrimRight(fmt.Sprintf("%09d", nanos), "0")
			b.WriteString(strconv.FormatInt(int64(secs), 10))
			b.WriteByte('.')
			b.WriteString(frac)
		}
		b.WriteByte('S')
	}
	return b.String()
}

func envString(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}

func envBool(key string, def bool) bool {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return def
	}
	return b
}

func envInt(key string, def int) (int, error) {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return 0, fmt.Errorf("%s=%q: %w", key, v, err)
	}
	return n, nil
}

func envInt64(key string, def int64) (int64, error) {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def, nil
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%s=%q: %w", key, v, err)
	}
	return n, nil
}

func envDuration(key string, def time.Duration) (time.Duration, error) {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def, nil
	}
	d, err := ParseDuration(v)
	if err != nil {
		return 0, fmt.Errorf("%s=%q: %w", key, v, err)
	}
	return d, nil
}

func envList(key string, def []string) []string {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return append([]string(nil), def...)
	}
	parts := strings.Split(v, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if t := strings.TrimSpace(p); t != "" {
			out = append(out, t)
		}
	}
	return out
}
