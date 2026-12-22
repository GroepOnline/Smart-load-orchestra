package auth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

const (
	sessionDirName  = "chef-cli"
	sessionFileName = "session.json"
	sessionDirMode  = 0o700
	sessionFileMode = 0o600
	maxSessionBytes = 1 << 20
)

// ErrSessionExpired reports that a cached local CLI session has expired.
var ErrSessionExpired = errors.New("auth: cached session has expired; run 'chef-cli login' to sign in again")

// Session stores a locally cached operator OAuth session issued via RFC 8628.
type Session struct {
	AccessToken        string    `json:"access_token"`
	TokenType          string    `json:"token_type,omitempty"`
	ExpiresAt          time.Time `json:"expires_at"`
	Issuer             string    `json:"issuer,omitempty"`
	ClientID           string    `json:"client_id,omitempty"`
	Resource           string    `json:"resource,omitempty"`
	Scope              string    `json:"scope,omitempty"`
	RevocationEndpoint string    `json:"revocation_endpoint,omitempty"`
}

// DefaultSessionPath returns os.UserConfigDir()/chef-cli/session.json.
func DefaultSessionPath() (string, error) {
	base, err := os.UserConfigDir()
	if err != nil {
		return "", fmt.Errorf("auth: resolve user config dir: %w", err)
	}
	return filepath.Join(base, sessionDirName, sessionFileName), nil
}

// SaveSession atomically writes sess to path with 0600 permissions inside a
// 0700 parent directory.
func SaveSession(path string, sess Session) error {
	if strings.TrimSpace(path) == "" {
		return errors.New("auth: session path is required")
	}
	tok := strings.TrimSpace(sess.AccessToken)
	if tok == "" {
		return errors.New("auth: session access_token is required")
	}
	if strings.ContainsAny(tok, "\r\n\x00") {
		return errors.New("auth: session access_token contains control character")
	}
	if sess.ExpiresAt.IsZero() {
		return errors.New("auth: session expires_at is required")
	}
	sess.AccessToken = tok

	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, sessionDirMode); err != nil {
		return fmt.Errorf("auth: create session directory: %w", err)
	}
	data, err := json.MarshalIndent(sess, "", "  ")
	if err != nil {
		return fmt.Errorf("auth: encode session: %w", err)
	}
	data = append(data, '\n')

	tmp, err := os.CreateTemp(dir, ".session-*.tmp")
	if err != nil {
		return fmt.Errorf("auth: create temp session file: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if err := writeTempSession(tmp, data); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return fmt.Errorf("auth: commit session file: %w", err)
	}
	cleanup = false
	return nil
}

func writeTempSession(tmp *os.File, data []byte) error {
	if err := tmp.Chmod(sessionFileMode); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("auth: chmod session file: %w", err)
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("auth: write session file: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("auth: sync session file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("auth: close session file: %w", err)
	}
	return nil
}

// LoadSession reads and parses a cached session file.
func LoadSession(path string) (Session, error) {
	f, err := os.Open(path)
	if err != nil {
		return Session{}, err
	}
	defer func() { _ = f.Close() }()

	raw, err := io.ReadAll(io.LimitReader(f, maxSessionBytes+1))
	if err != nil {
		return Session{}, fmt.Errorf("auth: read session file: %w", err)
	}
	if len(raw) > maxSessionBytes {
		return Session{}, errors.New("auth: session file exceeds size limit")
	}
	var sess Session
	if err := json.Unmarshal(raw, &sess); err != nil {
		return Session{}, errors.New("auth: invalid cached session file; run 'chef-cli logout' and 'chef-cli login'")
	}
	if strings.ContainsAny(sess.AccessToken, "\r\n\x00") {
		return Session{}, errors.New("auth: cached session contains invalid access token; run 'chef-cli login'")
	}
	sess.AccessToken = strings.TrimSpace(sess.AccessToken)
	return sess, nil
}

// DeleteSession removes the cached session file if it exists.
func DeleteSession(path string) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("auth: remove session file: %w", err)
	}
	return nil
}

// CachedTokenSource reads a locally cached RFC 8628 device-flow access token
// from disk and implements TokenSource and SecretRedactor.
type CachedTokenSource struct {
	path  string
	clock func() time.Time

	mu           sync.Mutex
	recentTokens []string
}

// NewCachedTokenSource returns a TokenSource backed by the session file at path.
// When clock is nil, time.Now is used.
func NewCachedTokenSource(path string, clock func() time.Time) *CachedTokenSource {
	if clock == nil {
		clock = time.Now
	}
	return &CachedTokenSource{
		path:  path,
		clock: clock,
	}
}

// Token returns the cached access token when present and unexpired. If no
// session file exists, it returns ("", nil) so unauthenticated endpoints remain
// usable. If a session file exists but is expired, it fails closed with
// ErrSessionExpired.
func (s *CachedTokenSource) Token(_ context.Context) (string, error) {
	if strings.TrimSpace(s.path) == "" {
		return "", nil
	}
	sess, err := LoadSession(s.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", nil
		}
		return "", err
	}
	if sess.AccessToken != "" {
		s.recordToken(sess.AccessToken)
	}
	if sess.AccessToken == "" || sess.ExpiresAt.IsZero() || !s.clock().Before(sess.ExpiresAt) {
		return "", ErrSessionExpired
	}
	return sess.AccessToken, nil
}

// Invalidate returns false because cached device-flow JWTs cannot be refreshed
// automatically without re-running login.
func (s *CachedTokenSource) Invalidate(_ string) bool {
	return false
}

// Redact replaces any cached access tokens observed by this source with [redacted].
func (s *CachedTokenSource) Redact(text string) string {
	s.mu.Lock()
	tokens := append([]string(nil), s.recentTokens...)
	s.mu.Unlock()
	return redactValues(text, tokens...)
}

func (s *CachedTokenSource) recordToken(tok string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, existing := range s.recentTokens {
		if existing == tok {
			return
		}
	}
	const maxRemembered = 4
	if len(s.recentTokens) >= maxRemembered {
		s.recentTokens = append(s.recentTokens[1:], tok)
		return
	}
	s.recentTokens = append(s.recentTokens, tok)
}
