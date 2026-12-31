package backup

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"qits.wohlben.eu/qits-integrations-golib/trust"
)

const (
	envResticTLSClientCertPEM = "QITS_RESTIC_TLS_CLIENT_CERT_PEM"
	envResticCACertPEM        = "QITS_RESTIC_CACERT_PEM"
	envTrustAnchors           = "QITS_TRUST_ANCHORS"

	minCertRenewalLead = time.Hour
)

// MTLSShellPreamble materializes sealed PEM secrets into 0600 files in /tmp,
// exports RESTIC_TLS_CLIENT_CERT and RESTIC_CACERT, and clears the raw PEM env vars.
const MTLSShellPreamble = `umask 077
if [ -n "${QITS_RESTIC_TLS_CLIENT_CERT_PEM:-}" ]; then
  printf '%s\n' "$QITS_RESTIC_TLS_CLIENT_CERT_PEM" > /tmp/restic-client.pem
  chmod 0600 /tmp/restic-client.pem
  export RESTIC_TLS_CLIENT_CERT=/tmp/restic-client.pem
fi
if [ -n "${QITS_RESTIC_CACERT_PEM:-}" ]; then
  printf '%s\n' "$QITS_RESTIC_CACERT_PEM" > /tmp/restic-ca.pem
  chmod 0600 /tmp/restic-ca.pem
  export RESTIC_CACERT=/tmp/restic-ca.pem
fi
unset QITS_RESTIC_TLS_CLIENT_CERT_PEM QITS_RESTIC_CACERT_PEM`

// FormatResticRestURL turns a backup-host URL (e.g. "https://ws-proof.nodes.wohlben.eu/")
// into a restic REST repository coordinate ("rest:https://ws-proof.nodes.wohlben.eu/").
func FormatResticRestURL(hostURL string) string {
	trimmed := strings.TrimSpace(hostURL)
	if trimmed == "" {
		return ""
	}
	if strings.HasPrefix(trimmed, "rest:") {
		return trimmed
	}
	return "rest:" + trimmed
}

// IsHTTPSRepository reports whether repo points at an HTTPS restic REST server
// (requiring workload mTLS client certificate + platform CA bundle).
func IsHTTPSRepository(repo string) bool {
	trimmed := strings.TrimSpace(repo)
	return strings.HasPrefix(trimmed, "rest:https://") || strings.HasPrefix(trimmed, "https://")
}

// RedactRepositoryURL strips any URL userinfo (credentials) from a repository URL
// so credentials can never leak into API responses, summaries, or persisted stats.
func RedactRepositoryURL(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	prefix := ""
	candidate := trimmed
	if idx := strings.Index(candidate, "://"); idx > 0 {
		// Handle restic backend prefixes like "rest:https://...", "s3:https://...", "sftp:..."
		schemePart := candidate[:idx]
		if colon := strings.IndexByte(schemePart, ':'); colon >= 0 {
			prefix = candidate[:colon+1]
			candidate = candidate[colon+1:]
		}
	}
	if !strings.Contains(candidate, "://") {
		return trimmed
	}
	u, err := url.Parse(candidate)
	if err != nil {
		// Defensive fallback if URL is malformed but contains "@": strip authority userinfo.
		if schemeIdx := strings.Index(candidate, "://"); schemeIdx >= 0 {
			rest := candidate[schemeIdx+3:]
			slashIdx := strings.IndexByte(rest, '/')
			authority := rest
			tail := ""
			if slashIdx >= 0 {
				authority = rest[:slashIdx]
				tail = rest[slashIdx:]
			}
			if at := strings.LastIndexByte(authority, '@'); at >= 0 {
				return prefix + candidate[:schemeIdx+3] + authority[at+1:] + tail
			}
		}
		return trimmed
	}
	if u.User != nil {
		u.User = nil
	}
	return prefix + u.String()
}

// WorkloadCertCache mints and caches a workload mTLS certificate via
// qits-integrations-golib/trust.IssueWorkload (POST /certificates/api/workload-certificates),
// renewing before two-thirds of its lifetime elapses (or within 1h of expiry).
type WorkloadCertCache struct {
	URL          string
	Tokens       trust.TokenSource
	Client       *http.Client
	AllowedHosts []string
	// IssueFunc overrides trust.IssueWorkload in unit tests.
	IssueFunc func(ctx context.Context) (tls.Certificate, error)
	Now       func() time.Time

	mu          sync.Mutex
	combinedPEM []byte
	issuedAt    time.Time
	notAfter    time.Time
}

// NewWorkloadCertCache constructs a cache backed by trust.IssueWorkload.
func NewWorkloadCertCache(workloadURL string, client *http.Client, tokens trust.TokenSource, allowedHosts ...string) *WorkloadCertCache {
	return &WorkloadCertCache{
		URL:          strings.TrimSpace(workloadURL),
		Tokens:       tokens,
		Client:       client,
		AllowedHosts: append([]string(nil), allowedHosts...),
	}
}

func (c *WorkloadCertCache) now() time.Time {
	if c.Now != nil {
		return c.Now().UTC()
	}
	return time.Now().UTC()
}

// CombinedPEM returns a valid combined client cert+key PEM bundle, minting or renewing as needed.
func (c *WorkloadCertCache) CombinedPEM(ctx context.Context) ([]byte, error) {
	if c == nil {
		return nil, errors.New("workload certificate cache is not configured")
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	now := c.now()
	if len(c.combinedPEM) > 0 && c.isFreshLocked(now) {
		return append([]byte(nil), c.combinedPEM...), nil
	}

	var (
		cert tls.Certificate
		err  error
	)
	if c.IssueFunc != nil {
		cert, err = c.IssueFunc(ctx)
	} else {
		endpoint := strings.TrimSpace(c.URL)
		if endpoint == "" {
			endpoint = trust.WorkloadURL()
		}
		cert, err = trust.IssueWorkload(ctx, c.Client, endpoint, c.Tokens, c.AllowedHosts...)
	}
	if err != nil {
		return nil, fmt.Errorf("issue workload mTLS certificate: %w", err)
	}

	combined, notAfter, err := EncodeCombinedTLS(cert)
	if err != nil {
		return nil, err
	}
	c.combinedPEM = combined
	c.issuedAt = now
	c.notAfter = notAfter
	return append([]byte(nil), c.combinedPEM...), nil
}

func (c *WorkloadCertCache) isFreshLocked(now time.Time) bool {
	if c.notAfter.IsZero() || !now.Before(c.notAfter) {
		return false
	}
	lifetime := c.notAfter.Sub(c.issuedAt)
	if lifetime <= 0 {
		return false
	}
	renewAt := c.issuedAt.Add(lifetime * 2 / 3)
	leadRenew := c.notAfter.Add(-minCertRenewalLead)
	if leadRenew.After(c.issuedAt) && leadRenew.Before(renewAt) {
		renewAt = leadRenew
	}
	return now.Before(renewAt)
}

// EncodeCombinedTLS serializes a tls.Certificate (leaf + chain + private key) into
// one PEM bundle suitable for RESTIC_TLS_CLIENT_CERT and returns the leaf NotAfter.
func EncodeCombinedTLS(cert tls.Certificate) ([]byte, time.Time, error) {
	if len(cert.Certificate) == 0 {
		return nil, time.Time{}, errors.New("workload certificate contains no X.509 certificate")
	}
	if cert.PrivateKey == nil {
		return nil, time.Time{}, errors.New("workload certificate contains no private key")
	}
	leaf := cert.Leaf
	if leaf == nil {
		parsed, err := x509.ParseCertificate(cert.Certificate[0])
		if err != nil {
			return nil, time.Time{}, fmt.Errorf("parse workload leaf certificate: %w", err)
		}
		leaf = parsed
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(cert.PrivateKey)
	if err != nil {
		return nil, time.Time{}, fmt.Errorf("marshal workload private key: %w", err)
	}

	var buf bytes.Buffer
	for _, der := range cert.Certificate {
		if err := pem.Encode(&buf, &pem.Block{Type: "CERTIFICATE", Bytes: der}); err != nil {
			return nil, time.Time{}, fmt.Errorf("encode workload certificate PEM: %w", err)
		}
	}
	if err := pem.Encode(&buf, &pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}); err != nil {
		return nil, time.Time{}, fmt.Errorf("encode workload private key PEM: %w", err)
	}
	return buf.Bytes(), leaf.NotAfter.UTC(), nil
}

// WriteTempTLSFiles materializes client cert+key PEM and optional CA bundle PEM
// into 0600 files inside a private 0700 temp directory for in-process restic invocations.
func WriteTempTLSFiles(certPEM, caPEM []byte) (dir, certPath, caPath string, err error) {
	dir, err = os.MkdirTemp("", "qits-restic-tls-*")
	if err != nil {
		return "", "", "", fmt.Errorf("create temp tls dir: %w", err)
	}
	if err := os.Chmod(dir, 0o700); err != nil {
		_ = os.RemoveAll(dir)
		return "", "", "", fmt.Errorf("chmod temp tls dir: %w", err)
	}
	if len(certPEM) > 0 {
		certPath = filepath.Join(dir, "client.pem")
		if err := os.WriteFile(certPath, certPEM, 0o600); err != nil {
			_ = os.RemoveAll(dir)
			return "", "", "", fmt.Errorf("write restic client cert: %w", err)
		}
	}
	if len(caPEM) > 0 {
		caPath = filepath.Join(dir, "ca.pem")
		if err := os.WriteFile(caPath, caPEM, 0o600); err != nil {
			_ = os.RemoveAll(dir)
			return "", "", "", fmt.Errorf("write restic ca cert: %w", err)
		}
	}
	return dir, certPath, caPath, nil
}
