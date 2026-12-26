package auth

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const (
	sessionFileVersion     = 1
	sessionDirName         = "chef-cli"
	sessionFileName        = "session.json"
	sessionDirPerm         = 0o700
	sessionFilePerm        = 0o600
	defaultLockWaitTimeout = 10 * time.Second
	defaultLockRetryDelay  = 10 * time.Millisecond
	defaultStaleLockAge    = 30 * time.Second
)

// ErrSessionNotFound reports that no cached interactive session exists for the
// requested issuer, resource, and client ID.
var ErrSessionNotFound = errors.New("auth: cached session not found")

// ErrCorruptSessionFile reports that an existing session cache file on disk
// cannot be parsed as valid JSON.
var ErrCorruptSessionFile = errors.New("auth: parse session file")

// SessionKey uniquely identifies a cached interactive OAuth session.
type SessionKey struct {
	Issuer   string
	Resource string
	ClientID string
}

// Normalize returns a canonical copy of k with whitespace and trailing issuer
// slashes removed.
func (k SessionKey) Normalize() SessionKey {
	return SessionKey{
		Issuer:   strings.TrimRight(strings.TrimSpace(k.Issuer), "/"),
		Resource: strings.TrimSpace(k.Resource),
		ClientID: strings.TrimSpace(k.ClientID),
	}
}

// MapKey returns a deterministic, collision-free map key for JSON persistence.
func (k SessionKey) MapKey() string {
	n := k.Normalize()
	raw, _ := json.Marshal([3]string{n.Issuer, n.Resource, n.ClientID})
	return string(raw)
}

// SessionRecord stores one cached interactive OAuth session on disk.
type SessionRecord struct {
	Issuer             string    `json:"issuer"`
	Resource           string    `json:"resource,omitempty"`
	ClientID           string    `json:"client_id"`
	TokenEndpoint      string    `json:"token_endpoint"`
	RevocationEndpoint string    `json:"revocation_endpoint,omitempty"`
	AccessToken        string    `json:"access_token"`
	RefreshToken       string    `json:"refresh_token,omitempty"`
	TokenType          string    `json:"token_type,omitempty"`
	Scope              string    `json:"scope,omitempty"`
	ExpiresAt          time.Time `json:"expires_at"`
	ObtainedAt         time.Time `json:"obtained_at"`
	Flow               string    `json:"flow,omitempty"`
}

// Key returns the normalized SessionKey for r.
func (r SessionRecord) Key() SessionKey {
	return SessionKey{
		Issuer:   r.Issuer,
		Resource: r.Resource,
		ClientID: r.ClientID,
	}.Normalize()
}

type sessionFile struct {
	Version  int                      `json:"version"`
	Sessions map[string]SessionRecord `json:"sessions"`
}

// SessionStore reads and writes cached interactive OAuth sessions atomically
// with 0600 file permissions.
type SessionStore struct {
	Path string
}

// DefaultSessionPath returns os.UserConfigDir()/chef-cli/session.json.
func DefaultSessionPath() (string, error) {
	dir, err := os.UserConfigDir()
	if err != nil {
		return "", fmt.Errorf("auth: resolve user config dir: %w", err)
	}
	return filepath.Join(dir, sessionDirName, sessionFileName), nil
}

// DefaultSessionStore returns a SessionStore backed by DefaultSessionPath.
func DefaultSessionStore() (*SessionStore, error) {
	path, err := DefaultSessionPath()
	if err != nil {
		return nil, err
	}
	return &SessionStore{Path: path}, nil
}

// Load returns the cached SessionRecord matching key, or ErrSessionNotFound.
func (s *SessionStore) Load(key SessionKey) (SessionRecord, error) {
	sf, err := s.readFile()
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return SessionRecord{}, ErrSessionNotFound
		}
		return SessionRecord{}, err
	}
	rec, ok := sf.Sessions[key.MapKey()]
	if !ok {
		return SessionRecord{}, ErrSessionNotFound
	}
	return rec, nil
}

// Save atomically persists rec under its (issuer, resource, client_id) key
// with 0600 file permissions.
func (s *SessionStore) Save(rec SessionRecord) error {
	if strings.TrimSpace(s.Path) == "" {
		return errors.New("auth: session store path is required")
	}
	normKey := rec.Key()
	if normKey.Issuer == "" || normKey.ClientID == "" {
		return errors.New("auth: session record requires issuer and client_id")
	}
	rec.Issuer = normKey.Issuer
	rec.Resource = normKey.Resource
	rec.ClientID = normKey.ClientID

	return s.withLock(func() error {
		sf, err := s.readFile()
		if err != nil && !errors.Is(err, os.ErrNotExist) && !errors.Is(err, ErrCorruptSessionFile) {
			return err
		}
		if sf.Sessions == nil {
			sf.Sessions = make(map[string]SessionRecord)
		}
		sf.Version = sessionFileVersion
		sf.Sessions[normKey.MapKey()] = rec
		return s.writeFileAtomic(sf)
	})
}

// Delete removes the cached session matching key. When the last session entry
// is removed, or when the session file is corrupt JSON, Delete removes the
// session file from disk.
func (s *SessionStore) Delete(key SessionKey) error {
	return s.deleteLocked(key, nil)
}

// DeleteIfMatch removes the cached session matching key only if the currently
// stored record matches expected. This prevents a concurrent login from being
// clobbered by an in-flight logout.
func (s *SessionStore) DeleteIfMatch(key SessionKey, expected SessionRecord) error {
	return s.deleteLocked(key, &expected)
}

func (s *SessionStore) deleteLocked(key SessionKey, expected *SessionRecord) error {
	if strings.TrimSpace(s.Path) == "" {
		return errors.New("auth: session store path is required")
	}
	return s.withLock(func() error {
		sf, err := s.readFile()
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return nil
			}
			if errors.Is(err, ErrCorruptSessionFile) {
				if rmErr := os.Remove(s.Path); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
					return fmt.Errorf("auth: remove corrupt session file: %w", rmErr)
				}
				return nil
			}
			return err
		}
		mapKey := key.MapKey()
		if expected != nil {
			current, ok := sf.Sessions[mapKey]
			if !ok || !sessionRecordsMatch(current, *expected) {
				return nil
			}
		}
		delete(sf.Sessions, mapKey)
		if len(sf.Sessions) == 0 {
			if rmErr := os.Remove(s.Path); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
				return fmt.Errorf("auth: remove session file: %w", rmErr)
			}
			return nil
		}
		return s.writeFileAtomic(sf)
	})
}

func sessionRecordsMatch(a, b SessionRecord) bool {
	return a.AccessToken == b.AccessToken &&
		a.RefreshToken == b.RefreshToken &&
		a.ObtainedAt.Equal(b.ObtainedAt)
}

func (s *SessionStore) withLock(fn func() error) error {
	dir := filepath.Dir(s.Path)
	if err := os.MkdirAll(dir, sessionDirPerm); err != nil {
		return fmt.Errorf("auth: create session directory: %w", err)
	}
	unlock, err := acquireSessionLock(s.Path + ".lock")
	if err != nil {
		return err
	}
	defer unlock()
	return fn()
}

func acquireExclusiveLockFile(lockPath string, waitTimeout, staleAge time.Duration) (func(), error) {
	deadline := time.Now().Add(waitTimeout)
	for {
		f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, sessionFilePerm)
		if err == nil {
			_ = f.Chmod(sessionFilePerm)
			_ = f.Close()
			return func() {
				_ = os.Remove(lockPath)
			}, nil
		}
		if !errors.Is(err, os.ErrExist) {
			return nil, fmt.Errorf("auth: create session lockfile: %w", err)
		}
		if staleAge > 0 {
			if info, statErr := os.Stat(lockPath); statErr == nil && time.Since(info.ModTime()) > staleAge {
				_ = os.Remove(lockPath)
				continue
			}
		}
		if !time.Now().Before(deadline) {
			return nil, fmt.Errorf("auth: timed out waiting for session lockfile %s", lockPath)
		}
		time.Sleep(defaultLockRetryDelay)
	}
}

func (s *SessionStore) readFile() (sessionFile, error) {
	if strings.TrimSpace(s.Path) == "" {
		return sessionFile{}, errors.New("auth: session store path is required")
	}
	raw, err := os.ReadFile(s.Path)
	if err != nil {
		return sessionFile{}, err
	}
	var sf sessionFile
	if err := json.Unmarshal(raw, &sf); err != nil {
		return sessionFile{}, fmt.Errorf("%w: %w", ErrCorruptSessionFile, err)
	}
	if sf.Sessions == nil {
		sf.Sessions = make(map[string]SessionRecord)
	}
	return sf, nil
}

func (s *SessionStore) writeFileAtomic(sf sessionFile) error {
	dir := filepath.Dir(s.Path)
	if err := os.MkdirAll(dir, sessionDirPerm); err != nil {
		return fmt.Errorf("auth: create session directory: %w", err)
	}
	data, err := json.MarshalIndent(sf, "", "  ")
	if err != nil {
		return fmt.Errorf("auth: marshal session file: %w", err)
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

	if err := tmp.Chmod(sessionFilePerm); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("auth: chmod temp session file: %w", err)
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("auth: write temp session file: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("auth: sync temp session file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("auth: close temp session file: %w", err)
	}
	if err := os.Rename(tmpPath, s.Path); err != nil {
		return fmt.Errorf("auth: replace session file: %w", err)
	}
	cleanup = false
	if err := os.Chmod(s.Path, sessionFilePerm); err != nil {
		return fmt.Errorf("auth: chmod session file: %w", err)
	}
	return nil
}
