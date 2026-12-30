package auth

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	sysclock "github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"
)

const (
	// EnvAuthCredentialHelper points to an absolute executable path that returns
	// short-lived bearer tokens over JSON stdin/stdout.
	EnvAuthCredentialHelper = "CHEF_AUTH_CREDENTIAL_HELPER" //nolint:gosec // constant names an environment variable or OAuth URN, not a secret

	defaultExecHelperTimeout  = 10 * time.Second
	defaultExecMaxOutputBytes = 64 << 10
	defaultExecMaxStderrBytes = 4 << 10
	execHelperProtocolVersion = 1
)

// ExecTokenSourceConfig configures an ExecTokenSource backed by an external
// credential helper binary.
type ExecTokenSourceConfig struct {
	// Executable is the explicit absolute path to the helper binary. Relative
	// paths and shell command lines are rejected.
	Executable string
	// Resource is an optional RFC 8707 resource passed to the helper over stdin JSON.
	Resource string
	// Scope is an optional OAuth scope string passed to the helper over stdin JSON.
	Scope string
	// Endpoint is an optional control-plane endpoint passed to the helper over stdin JSON.
	Endpoint string
	// Timeout bounds each helper execution (defaults to 10s).
	Timeout time.Duration
	// MaxOutputBytes caps helper stdout bytes (defaults to 64 KiB).
	MaxOutputBytes int64
	// RefreshSkew controls how early before expires_at a cached token is refreshed.
	RefreshSkew time.Duration
	// Clock returns the current time; nil uses clock.Now.
	Clock func() time.Time
}

type execHelperRequest struct {
	Version  int    `json:"version"`
	Resource string `json:"resource,omitempty"`
	Scope    string `json:"scope,omitempty"`
	Endpoint string `json:"endpoint,omitempty"`
}

type execHelperResponse struct {
	AccessToken string `json:"access_token"`
	ExpiresAt   string `json:"expires_at"`
	TokenType   string `json:"token_type,omitempty"`
}

// ExecTokenSource invokes an external executable directly (never via a shell)
// over stdin/stdout JSON, caches the returned token in memory until expiry, and
// redacts returned tokens via SecretRedactor.
type ExecTokenSource struct {
	executable     string
	resource       string
	scope          string
	endpoint       string
	timeout        time.Duration
	maxOutputBytes int64
	refreshSkew    time.Duration
	clock          func() time.Time

	mu           sync.Mutex
	cachedToken  string
	refreshAt    time.Time
	inFlight     *tokenFlight
	recentTokens []string
}

// NewExecTokenSource validates cfg and constructs an ExecTokenSource.
func NewExecTokenSource(cfg ExecTokenSourceConfig) (*ExecTokenSource, error) {
	execPath, err := validateCredentialHelperPath(cfg.Executable)
	if err != nil {
		return nil, err
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = defaultExecHelperTimeout
	}
	maxOut := cfg.MaxOutputBytes
	if maxOut <= 0 {
		maxOut = defaultExecMaxOutputBytes
	}
	clock := cfg.Clock
	if clock == nil {
		clock = sysclock.Now
	}
	return &ExecTokenSource{
		executable:     execPath,
		resource:       strings.TrimSpace(cfg.Resource),
		scope:          strings.TrimSpace(cfg.Scope),
		endpoint:       strings.TrimSpace(cfg.Endpoint),
		timeout:        timeout,
		maxOutputBytes: maxOut,
		refreshSkew:    cfg.RefreshSkew,
		clock:          clock,
	}, nil
}

func validateCredentialHelperPath(raw string) (string, error) {
	path := strings.TrimSpace(raw)
	if path == "" {
		return "", errors.New("auth: credential helper path is required")
	}
	if strings.ContainsRune(path, '\x00') {
		return "", errors.New("auth: credential helper path contains NUL byte")
	}
	if !filepath.IsAbs(path) {
		return "", errors.New("auth: credential helper must be an explicit absolute executable path")
	}
	info, err := os.Stat(path)
	if err != nil {
		return "", fmt.Errorf("auth: credential helper not accessible: %w", err)
	}
	if !info.Mode().IsRegular() {
		return "", errors.New("auth: credential helper must be a regular executable file")
	}
	if runtime.GOOS != "windows" && info.Mode()&0o111 == 0 {
		return "", errors.New("auth: credential helper is not executable")
	}
	return path, nil
}

// Token returns a cached bearer token or invokes the credential helper with
// single-flight deduplication.
func (s *ExecTokenSource) Token(ctx context.Context) (string, error) {
	now := s.clock()
	s.mu.Lock()
	if s.cachedToken != "" && now.Before(s.refreshAt) {
		tok := s.cachedToken
		s.mu.Unlock()
		return tok, nil
	}
	if s.inFlight != nil {
		flight := s.inFlight
		s.mu.Unlock()
		return waitTokenFlight(ctx, flight)
	}
	flight := &tokenFlight{done: make(chan struct{})}
	s.inFlight = flight
	s.mu.Unlock()

	go s.runFlight(ctx, flight)
	return waitTokenFlight(ctx, flight)
}

func (s *ExecTokenSource) runFlight(callerCtx context.Context, flight *tokenFlight) {
	execCtx, cancel := context.WithTimeout(context.WithoutCancel(callerCtx), s.timeout)
	defer cancel()

	tok, expiresAt, err := s.invokeHelper(execCtx)

	s.mu.Lock()
	if err == nil {
		s.cachedToken = tok
		s.refreshAt = s.computeRefreshAt(s.clock(), expiresAt)
		s.recordRecentTokenLocked(tok)
	}
	flight.token = tok
	flight.err = err
	s.inFlight = nil
	close(flight.done)
	s.mu.Unlock()
}

func (s *ExecTokenSource) computeRefreshAt(now, expiresAt time.Time) time.Time {
	ttl := expiresAt.Sub(now)
	if ttl <= 0 {
		return now
	}
	lead := s.refreshSkew
	if lead <= 0 {
		lead = min(defaultRefreshLeadCap, ttl/5)
	}
	if lead >= ttl {
		return now
	}
	return expiresAt.Add(-lead)
}

func (s *ExecTokenSource) recordRecentTokenLocked(tok string) {
	if tok == "" {
		return
	}
	if slices.Contains(s.recentTokens, tok) {
		return
	}
	const maxRemembered = 4
	if len(s.recentTokens) >= maxRemembered {
		s.recentTokens = append(s.recentTokens[1:], tok)
		return
	}
	s.recentTokens = append(s.recentTokens, tok)
}

// Invalidate clears the cached token only if it still matches staleToken,
// preventing concurrent 401 responses from triggering a refresh storm. Per the
// TokenSource contract it returns true for any non-empty staleToken so callers
// whose stale token was already replaced by another goroutine still retry once
// with the freshly minted token.
func (s *ExecTokenSource) Invalidate(staleToken string) bool {
	if staleToken == "" {
		return false
	}
	s.mu.Lock()
	if s.cachedToken == staleToken {
		s.cachedToken = ""
		s.refreshAt = time.Time{}
	}
	s.mu.Unlock()
	return true
}

// Redact replaces any recently returned bearer tokens in text with [redacted].
func (s *ExecTokenSource) Redact(text string) string {
	s.mu.Lock()
	tokens := append([]string(nil), s.recentTokens...)
	s.mu.Unlock()
	return redactValues(text, tokens...)
}

func (s *ExecTokenSource) invokeHelper(ctx context.Context) (string, time.Time, error) {
	reqPayload, err := json.Marshal(execHelperRequest{
		Version:  execHelperProtocolVersion,
		Resource: s.resource,
		Scope:    s.scope,
		Endpoint: s.endpoint,
	})
	if err != nil {
		return "", time.Time{}, fmt.Errorf("auth: encode credential helper request: %w", err)
	}
	reqPayload = append(reqPayload, '\n')

	// Execute the helper binary directly without a shell to prevent command injection.
	cmd := exec.CommandContext(ctx, s.executable) //nolint:gosec // executes operator-configured credential helper command
	cmd.Stdin = bytes.NewReader(reqPayload)
	var stdoutBuf, stderrBuf cappedBuffer
	stdoutBuf.limit = s.maxOutputBytes
	stderrBuf.limit = defaultExecMaxStderrBytes
	cmd.Stdout = &stdoutBuf
	cmd.Stderr = &stderrBuf

	runErr := cmd.Run()
	if stdoutBuf.overflow {
		return "", time.Time{}, fmt.Errorf("auth: credential helper stdout exceeded %d byte limit", s.maxOutputBytes)
	}
	if runErr != nil {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return "", time.Time{}, fmt.Errorf("auth: credential helper timed out after %s", s.timeout)
		}
		return "", time.Time{}, s.formatExecError(runErr, stdoutBuf.Bytes(), stderrBuf.Bytes())
	}
	return s.parseHelperOutput(stdoutBuf.Bytes())
}

func (s *ExecTokenSource) formatExecError(runErr error, stdout, stderr []byte) error {
	// Extract any token that may have been partially emitted so it is never leaked.
	var leaked string
	var partial execHelperResponse
	if json.Unmarshal(stdout, &partial) == nil {
		leaked = strings.TrimSpace(partial.AccessToken)
	}
	detail := strings.TrimSpace(string(stderr))
	detail = redactValues(s.Redact(detail), leaked)
	if detail != "" {
		return fmt.Errorf("auth: credential helper failed: %s: %s", redactValues(s.Redact(runErr.Error()), leaked), detail)
	}
	return fmt.Errorf("auth: credential helper failed: %s", redactValues(s.Redact(runErr.Error()), leaked))
}

func (s *ExecTokenSource) parseHelperOutput(raw []byte) (string, time.Time, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return "", time.Time{}, errors.New("auth: credential helper returned empty output")
	}
	var parsed execHelperResponse
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&parsed); err != nil {
		return "", time.Time{}, errors.New("auth: credential helper returned malformed JSON")
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return "", time.Time{}, errors.New("auth: credential helper returned trailing data")
	}
	tok := strings.TrimSpace(parsed.AccessToken)
	if tok == "" {
		return "", time.Time{}, errors.New("auth: credential helper response missing access_token")
	}
	if strings.ContainsAny(tok, "\r\n\x00") {
		return "", time.Time{}, errors.New("auth: credential helper access_token contains control character")
	}
	if tt := strings.TrimSpace(parsed.TokenType); tt != "" && !strings.EqualFold(tt, "Bearer") {
		return "", time.Time{}, fmt.Errorf("auth: credential helper returned unsupported token_type %q", tt)
	}
	expRaw := strings.TrimSpace(parsed.ExpiresAt)
	if expRaw == "" {
		return "", time.Time{}, errors.New("auth: credential helper response missing expires_at")
	}
	expiresAt, err := time.Parse(time.RFC3339Nano, expRaw)
	if err != nil {
		return "", time.Time{}, errors.New("auth: credential helper expires_at must be valid RFC3339")
	}
	if !expiresAt.After(s.clock()) {
		return "", time.Time{}, errors.New("auth: credential helper returned expired token")
	}
	return tok, expiresAt.UTC(), nil
}

type cappedBuffer struct {
	buf      bytes.Buffer
	limit    int64
	overflow bool
}

func (b *cappedBuffer) Write(p []byte) (int, error) {
	remaining := b.limit - int64(b.buf.Len())
	if remaining <= 0 {
		b.overflow = true
		return len(p), nil
	}
	if int64(len(p)) > remaining {
		_, _ = b.buf.Write(p[:remaining])
		b.overflow = true
		return len(p), nil
	}
	return b.buf.Write(p)
}

func (b *cappedBuffer) Bytes() []byte { return b.buf.Bytes() }
