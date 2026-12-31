// Package peer is the one way a technical process calls another qits service.
//
// Every call carries the service's qits:system bearer (fail-closed when absent),
// bounds the stored response body at 1 MiB with an explicit truncation marker,
// and parses the full response up to 64 MiB so large keep-sets (like maintenance
// pins) are judged whole rather than by the truncated log copy.
package peer

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode/utf8"

	"qits.wohlben.eu/qits-integrations-golib/httpx"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
)

// Peer target wire names, matching PeerTarget in qits-orchestrator-service.
const (
	TargetArtifacts   = "artifacts"
	TargetDeployments = "deployments"
	TargetProjects    = "projects"
	TargetGithost     = "githost"
	TargetWorkspaces  = "workspaces"
	TargetMaintenance = "maintenance"
	TargetIdp         = "idp"
	TargetToggles     = "toggles"
	TargetNodes       = "nodes"
	TargetRelease     = "release"
	TargetBackup      = "backup"
)

// ResponseLimitBytes is the cap on the stored response body text (1 MiB).
const ResponseLimitBytes = 1024 * 1024

// ParseLimitBytes is the cap on the parsed response body (64 MiB).
const ParseLimitBytes = 64 * 1024 * 1024

// TruncationMarker is appended to stored response copies cut at ResponseLimitBytes.
const TruncationMarker = "\n…truncated by qits-platform-orchestrator at 1048576 bytes"

// Call is what was sent to a peer.
type Call struct {
	Method string
	URL    string
	Body   *string
}

// Answer is what a peer returned, or why it could not be reached.
type Answer struct {
	HTTPStatus *int
	Body       *string
	RawJSON    json.RawMessage // whole JSON bytes when parseable and not truncated
	Error      *string
	Truncated  bool
	// Interrupted: the caller's own context ended the call; the peer did not fail.
	Interrupted bool
}

// OK reports whether the peer answered 2xx.
func (a Answer) OK() bool {
	return a.HTTPStatus != nil && *a.HTTPStatus >= 200 && *a.HTTPStatus < 300
}

// Exchange pairs one Call with its Answer.
type Exchange struct {
	Call   Call
	Answer Answer
}

// TokenSource mints a bearer token for outbound peer calls.
type TokenSource interface {
	Token(ctx context.Context) (string, error)
}

// TokenFunc adapts a function to TokenSource.
type TokenFunc func(ctx context.Context) (string, error)

// Token implements TokenSource.
func (f TokenFunc) Token(ctx context.Context) (string, error) { return f(ctx) }

// Client is the peer-calling seam used by processes and faked in tests.
type Client interface {
	URL(target, path string) string
	Get(ctx context.Context, target, path string) Exchange
	GetWithTimeout(ctx context.Context, target, path string, timeout time.Duration) Exchange
	Post(ctx context.Context, target, path string, body *string) Exchange
	PostWithTimeout(ctx context.Context, target, path string, body *string, timeout time.Duration) Exchange
	Put(ctx context.Context, target, path string, body *string) Exchange
	PutWithTimeout(ctx context.Context, target, path string, body *string, timeout time.Duration) Exchange
	Delete(ctx context.Context, target, path string) Exchange
	DeleteWithTimeout(ctx context.Context, target, path string, timeout time.Duration) Exchange
}

// HTTPClient is the production peer client backed by net/http and httpx.
type HTTPClient struct {
	Targets         config.Targets
	CallTimeout     time.Duration
	ParseLimitBytes int
	Tokens          TokenSource
	HTTP            *http.Client
	Log             *slog.Logger
	// RefusedFor is how long a call whose connection is refused is made again, RefusedPause how
	// long it waits in between (qits-5329). Zero makes each call once.
	RefusedFor   time.Duration
	RefusedPause time.Duration

	mu sync.Mutex
	// away are the targets that refused for all of RefusedFor and have not answered since.
	away map[string]bool
}

// NewHTTPClient creates an HTTPClient with httpx tracing/caller middleware.
// The underlying http.Client.Timeout is cleared to 0 so each call's own
// context deadline (CallTimeout or PostWithTimeout) governs long sweeps.
func NewHTTPClient(targets config.Targets, callTimeout time.Duration, tokens TokenSource, log *slog.Logger) *HTTPClient {
	if callTimeout <= 0 {
		callTimeout = 120 * time.Second
	}
	hc := httpx.NewClient(nil)
	hc.Timeout = 0
	return &HTTPClient{
		Targets:         targets,
		CallTimeout:     callTimeout,
		ParseLimitBytes: ParseLimitBytes,
		Tokens:          tokens,
		HTTP:            hc,
		Log:             log,
		RefusedFor:      time.Minute,
		RefusedPause:    2 * time.Second,
	}
}

// URL resolves path against the configured base URL of target.
func (c *HTTPClient) URL(target, path string) string {
	base := c.base(target)
	return strings.TrimRight(base, "/") + path
}

// Get sends a GET request to target+path using CallTimeout.
func (c *HTTPClient) Get(ctx context.Context, target, path string) Exchange {
	call := Call{Method: http.MethodGet, URL: c.URL(target, path)}
	return Exchange{Call: call, Answer: c.Send(ctx, target, call, c.CallTimeout)}
}

// GetWithTimeout sends a GET request to target+path with a custom timeout.
func (c *HTTPClient) GetWithTimeout(ctx context.Context, target, path string, timeout time.Duration) Exchange {
	call := Call{Method: http.MethodGet, URL: c.URL(target, path)}
	return Exchange{Call: call, Answer: c.Send(ctx, target, call, timeout)}
}

// Post sends a POST request to target+path using CallTimeout.
func (c *HTTPClient) Post(ctx context.Context, target, path string, body *string) Exchange {
	return c.PostWithTimeout(ctx, target, path, body, c.CallTimeout)
}

// PostWithTimeout sends a POST request to target+path with a custom timeout.
func (c *HTTPClient) PostWithTimeout(ctx context.Context, target, path string, body *string, timeout time.Duration) Exchange {
	call := Call{Method: http.MethodPost, URL: c.URL(target, path), Body: body}
	return Exchange{Call: call, Answer: c.Send(ctx, target, call, timeout)}
}

// Put sends a PUT request to target+path using CallTimeout.
func (c *HTTPClient) Put(ctx context.Context, target, path string, body *string) Exchange {
	return c.PutWithTimeout(ctx, target, path, body, c.CallTimeout)
}

// PutWithTimeout sends a PUT request to target+path with a custom timeout.
func (c *HTTPClient) PutWithTimeout(ctx context.Context, target, path string, body *string, timeout time.Duration) Exchange {
	call := Call{Method: http.MethodPut, URL: c.URL(target, path), Body: body}
	return Exchange{Call: call, Answer: c.Send(ctx, target, call, timeout)}
}

// Delete sends a DELETE request to target+path using CallTimeout.
func (c *HTTPClient) Delete(ctx context.Context, target, path string) Exchange {
	return c.DeleteWithTimeout(ctx, target, path, c.CallTimeout)
}

// DeleteWithTimeout sends a DELETE request to target+path with a custom timeout.
func (c *HTTPClient) DeleteWithTimeout(ctx context.Context, target, path string, timeout time.Duration) Exchange {
	call := Call{Method: http.MethodDelete, URL: c.URL(target, path)}
	return Exchange{Call: call, Answer: c.Send(ctx, target, call, timeout)}
}

// Send executes one peer call and turns any failure into an Answer.
func (c *HTTPClient) Send(ctx context.Context, target string, call Call, timeout time.Duration) Answer {
	if c.Tokens == nil {
		return c.noBearer(target, call)
	}
	token, err := c.Tokens.Token(ctx)
	if endedBy(ctx, err) {
		return interrupted(call)
	}
	if err != nil || strings.TrimSpace(token) == "" {
		return c.noBearer(target, call)
	}

	if timeout <= 0 {
		timeout = c.CallTimeout
	}
	if timeout <= 0 {
		timeout = 120 * time.Second
	}
	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	resp, err := c.reach(reqCtx, target, call, token)
	if err != nil {
		if endedBy(ctx, err) {
			return interrupted(call)
		}
		msg := fmt.Sprintf("%s could not be called: %v", call.URL, err)
		return Answer{Error: &msg}
	}
	defer resp.Body.Close()

	parseLimit := c.ParseLimitBytes
	if parseLimit <= 0 {
		parseLimit = ParseLimitBytes
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, int64(parseLimit)+1))
	if err != nil {
		if endedBy(ctx, err) {
			return interrupted(call)
		}
		msg := fmt.Sprintf("%s could not be called: %v", call.URL, err)
		return Answer{Error: &msg}
	}
	truncated := len(raw) > parseLimit
	if truncated {
		raw = raw[:parseLimit]
	}

	status := resp.StatusCode
	bounded := BoundBody(raw)
	var parsed json.RawMessage
	if !truncated && len(raw) > 0 {
		trimmed := bytes.TrimSpace(raw)
		if len(trimmed) > 0 && json.Valid(trimmed) {
			parsed = append(json.RawMessage(nil), trimmed...)
		}
	}
	return Answer{
		HTTPStatus: &status,
		Body:       &bounded,
		RawJSON:    parsed,
		Truncated:  truncated,
	}
}

// reach makes the call. A service that is being redeployed refuses connections for some seconds;
// such a call never got there, so it is made again without risk, a POST too. After any other error
// the service may have done the work, so there the first error stands.
func (c *HTTPClient) reach(ctx context.Context, target string, call Call, token string) (*http.Response, error) {
	giveUp := time.Now().Add(c.RefusedFor)
	for {
		resp, err := c.once(ctx, call, token)
		refused := errors.Is(err, syscall.ECONNREFUSED)
		if !refused {
			if err == nil {
				c.setAway(target, false)
			}
			return resp, err
		}
		if c.isAway(target) {
			return nil, err
		}
		if !time.Now().Add(c.RefusedPause).Before(giveUp) {
			c.setAway(target, true)
			return nil, err
		}
		select {
		case <-ctx.Done():
			// The end of the run, or the call's own time limit; the caller tells them apart.
			return nil, fmt.Errorf("%w while waiting: %v", ctx.Err(), err)
		case <-time.After(c.RefusedPause):
		}
	}
}

func (c *HTTPClient) once(ctx context.Context, call Call, token string) (*http.Response, error) {
	withBody := (call.Method == http.MethodPost || call.Method == http.MethodPut) && call.Body != nil
	var body io.Reader
	if withBody {
		body = strings.NewReader(*call.Body)
	}
	req, err := http.NewRequestWithContext(ctx, call.Method, call.URL, body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	if withBody {
		req.Header.Set("Content-Type", "application/json")
	}
	httpClient := c.HTTP
	if httpClient == nil {
		httpClient = http.DefaultClient
	}
	return httpClient.Do(req)
}

func (c *HTTPClient) isAway(target string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.away[target]
}

func (c *HTTPClient) setAway(target string, away bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if away && c.away == nil {
		c.away = map[string]bool{}
	}
	if away {
		c.away[target] = true
	} else {
		delete(c.away, target)
	}
}

// endedBy reports whether err is the end of the caller's ctx, not the call's own timeout or a
// failure of the peer that happened to come at the same time.
func endedBy(ctx context.Context, err error) bool {
	return err != nil && ctx.Err() != nil && errors.Is(err, ctx.Err())
}

func interrupted(call Call) Answer {
	msg := call.URL + " was interrupted"
	return Answer{Error: &msg, Interrupted: true}
}

func (c *HTTPClient) noBearer(target string, call Call) Answer {
	if c.Log != nil {
		c.Log.Warn("no bearer for peer: the qits oidc client is not configured or could not mint one",
			"target", target, "url", call.URL)
	}
	msg := fmt.Sprintf(
		"no bearer for %s: the qits oidc client (quarkus.oidc-client.qits) is not configured or could not mint one; %s was not called",
		target, call.URL,
	)
	return Answer{Error: &msg}
}

func (c *HTTPClient) base(target string) string {
	switch target {
	case TargetArtifacts:
		return c.Targets.Artifacts
	case TargetDeployments:
		return c.Targets.Deployments
	case TargetProjects:
		return c.Targets.Projects
	case TargetGithost:
		return c.Targets.Githost
	case TargetWorkspaces:
		return c.Targets.Workspaces
	case TargetMaintenance:
		return c.Targets.Maintenance
	case TargetIdp:
		return c.Targets.Idp
	case TargetToggles:
		return c.Targets.Toggles
	case TargetNodes:
		return c.Targets.Nodes
	case TargetRelease:
		return c.Targets.Release
	default:
		panic("no such peer: " + target)
	}
}

// BoundBody truncates bytes at ResponseLimitBytes on a UTF-8 boundary and appends TruncationMarker.
func BoundBody(raw []byte) string {
	if len(raw) <= ResponseLimitBytes {
		return string(raw)
	}
	end := ResponseLimitBytes
	for end > 0 && !utf8.RuneStart(raw[end]) {
		end--
	}
	return string(raw[:end]) + TruncationMarker
}

// Bounded reports whether body carries TruncationMarker at its end.
func Bounded(body *string) bool {
	return body != nil && strings.HasSuffix(*body, TruncationMarker)
}
