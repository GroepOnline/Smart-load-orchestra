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
	sessionFileVersion = 1
	sessionDirName     = "chef-cli"
	sessionFileName    = "session.json"
	sessionDirPerm     = 0o700
	sessionFilePerm    = 0o600
)

// ErrSessionNotFound reports that no cached interactive session exists for the
// requested issuer, resource, and client ID.
var ErrSessionNotFound = errors.New("auth: cached session not found")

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
		if err != nil && !errors.Is(err, os.ErrNotExist) {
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
// is removed, Delete removes the session file from disk.
func (s *SessionStore) Delete(key SessionKey) error {
	if strings.TrimSpace(s.Path) == "" {
		return errors.New("auth: session store path is required")
	}
	return s.withLock(func() error {
		sf, err := s.readFile()
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return nil
			}
			return err
		}
		delete(sf.Sessions, key.MapKey())
		if len(sf.Sessions) == 0 {
			if rmErr := os.Remove(s.Path); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
				return fmt.Errorf("auth: remove session file: %w", rmErr)
			}
			return nil
		}
		return s.writeFileAtomic(sf)
	})
}

func (s *SessionStore) withLock(fn func() error) error {
	dir := filepath.Dir(s.Path)
	if err := os.MkdirAll(dir, sessionDirPerm); err != nil {
		return fmt.Errorf("auth: create session directory: %w", err)
	}
	lockPath := s.Path + ".lock"
	lockFile, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, sessionFilePerm)
	if err != nil {
		return fmt.Errorf("auth: open session lockfile: %w", err)
	}
	if err := lockFile.Chmod(sessionFilePerm); err != nil {
		_ = lockFile.Close()
		return fmt.Errorf("auth: chmod session lockfile: %w", err)
	}
	if err := lockSessionFile(lockFile); err != nil {
		_ = lockFile.Close()
		return fmt.Errorf("auth: lock session file: %w", err)
	}
	defer func() {
		_ = unlockSessionFile(lockFile)
		_ = lockFile.Close()
	}()
	return fn()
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
		return sessionFile{}, fmt.Errorf("auth: parse session file: %w", err)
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
