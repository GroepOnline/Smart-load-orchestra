package credstore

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

	"github.com/GroepOnline/Smart-load-orchestra/internal/tokenlifecycle"
)

const (
	// EnvAuthCredentialStore selects the interactive credential storage backend:
	// "auto" (default: OS keychain only), "keychain", or "file" (explicit opt-in
	// for headless hosts without an OS keychain).
	EnvAuthCredentialStore = "CHEF_AUTH_CREDENTIAL_STORE" //nolint:gosec // constant names an environment variable or OAuth URN, not a secret
	// EnvAuthCredentialFile overrides the path used by the opt-in file store.
	EnvAuthCredentialFile = "CHEF_AUTH_CREDENTIAL_FILE" //nolint:gosec // constant names an environment variable or OAuth URN, not a secret

	// CredentialStoreModeAuto uses the OS keychain and does not silently fall
	// back to plaintext disk storage.
	CredentialStoreModeAuto = "auto"
	// CredentialStoreModeKeychain requires the OS keychain backend.
	CredentialStoreModeKeychain = "keychain"
	// CredentialStoreModeFile explicitly opts in to the 0600 file store for
	// headless hosts.
	CredentialStoreModeFile = "file"

	defaultKeychainService     = "online.chefgroep.chef-cli"
	defaultKeychainTimeout     = 5 * time.Second
	defaultCredentialFileBytes = 64 << 10
	defaultCredentialDirName   = "chef-cli"
	defaultCredentialFileName  = "credentials.json"
	credentialStoreSchemaVer   = 1
)

var (
	// ErrCredentialsNotFound reports that no interactive session is stored for
	// the requested key.
	ErrCredentialsNotFound = errors.New("auth: credentials not found")
	// ErrKeychainUnavailable reports that the OS keychain backend is unavailable
	// on this host (for example, a headless Linux machine without Secret Service).
	ErrKeychainUnavailable = errors.New("auth: OS keychain unavailable")
)

// SessionCredentials holds an interactive OAuth 2.1 user session.
type SessionCredentials struct {
	Issuer         string    `json:"issuer"`
	ClientID       string    `json:"client_id"`
	AccessToken    string    `json:"access_token"`
	RefreshToken   string    `json:"refresh_token,omitempty"`
	TokenType      string    `json:"token_type,omitempty"`
	ExpiresAt      time.Time `json:"expires_at"`
	Scope          string    `json:"scope,omitempty"`
	Resource       string    `json:"resource,omitempty"`
	DPoPPrivateKey string    `json:"dpop_private_key,omitempty"`
	DPoPThumbprint string    `json:"dpop_thumbprint,omitempty"`
	DPoPKeySource  string    `json:"dpop_key_source,omitempty"`
}

// Validate checks that required fields are present and free of control characters.
func (c *SessionCredentials) Validate() error {
	if c == nil {
		return errors.New("auth: session credentials are nil")
	}
	if strings.TrimSpace(c.Issuer) == "" {
		return errors.New("auth: session credentials missing issuer")
	}
	if strings.TrimSpace(c.ClientID) == "" {
		return errors.New("auth: session credentials missing client_id")
	}
	if strings.TrimSpace(c.AccessToken) == "" {
		return errors.New("auth: session credentials missing access_token")
	}
	if strings.ContainsAny(c.AccessToken, "\r\n\x00") ||
		strings.ContainsAny(c.RefreshToken, "\r\n\x00") ||
		strings.ContainsAny(c.DPoPPrivateKey, "\r\n\x00") ||
		strings.ContainsAny(c.DPoPThumbprint, "\r\n\x00") ||
		strings.ContainsAny(c.DPoPKeySource, "\r\n\x00") {
		return errors.New("auth: session credentials contain control character")
	}
	return nil
}

// CredentialStore persists interactive OAuth session credentials.
type CredentialStore interface {
	// Backend identifies the active storage implementation (e.g. "macos-keychain",
	// "linux-secret-service", "windows-credman", "file").
	Backend() string
	// Load retrieves stored session credentials for key or returns ErrCredentialsNotFound.
	Load(ctx context.Context, key string) (*SessionCredentials, error)
	// Save stores or replaces session credentials for key.
	Save(ctx context.Context, key string, creds *SessionCredentials) error
	// Delete removes stored session credentials for key. Deleting a missing key
	// returns ErrCredentialsNotFound.
	Delete(ctx context.Context, key string) error
}

// CredentialStoreOptions configures OpenCredentialStore.
type CredentialStoreOptions struct {
	// Mode selects "auto", "keychain", or "file". When empty, it reads
	// CHEF_AUTH_CREDENTIAL_STORE and defaults to "auto".
	Mode string
	// AllowFileFallback enables falling back to FileCredentialStore when Mode is
	// "auto" and the OS keychain is unavailable.
	AllowFileFallback bool
	// FilePath overrides the file path for FileCredentialStore. When empty, it
	// reads CHEF_AUTH_CREDENTIAL_FILE or defaults to the user config directory.
	FilePath string
	// Service overrides the OS keychain service name (defaults to
	// "online.chefgroep.chef-cli").
	Service string
}

// OpenCredentialStore opens the configured CredentialStore backend.
// By default ("auto") it uses the OS keychain and returns ErrKeychainUnavailable
// when no keychain is available, unless AllowFileFallback is explicitly enabled
// or Mode is "file".
func OpenCredentialStore(opts CredentialStoreOptions) (CredentialStore, error) {
	mode := strings.ToLower(strings.TrimSpace(firstTrimmed(opts.Mode, os.Getenv(EnvAuthCredentialStore))))
	if mode == "" {
		mode = CredentialStoreModeAuto
	}
	service := strings.TrimSpace(opts.Service)
	if service == "" {
		service = defaultKeychainService
	}
	switch mode {
	case CredentialStoreModeFile:
		return NewFileCredentialStore(firstTrimmed(opts.FilePath, os.Getenv(EnvAuthCredentialFile)))
	case CredentialStoreModeKeychain:
		return newOSKeychainStore(service)
	case CredentialStoreModeAuto:
		store, err := newOSKeychainStore(service)
		if err == nil {
			return store, nil
		}
		if errors.Is(err, ErrKeychainUnavailable) && opts.AllowFileFallback {
			return NewFileCredentialStore(firstTrimmed(opts.FilePath, os.Getenv(EnvAuthCredentialFile)))
		}
		return nil, err
	default:
		return nil, fmt.Errorf("auth: unsupported credential store mode %q (want auto, keychain, or file)", mode)
	}
}

// NormalizeCredentialKey canonicalizes an issuer URL into a stable store key.
func NormalizeCredentialKey(raw string) (string, error) {
	if strings.ContainsAny(raw, "\r\n\x00") {
		return "", errors.New("auth: credential key contains control character")
	}
	key := strings.TrimRight(strings.TrimSpace(raw), "/")
	if key == "" {
		return "", errors.New("auth: credential key is required")
	}
	return key, nil
}

type fileCredentialBundle struct {
	Version  int                            `json:"version"`
	Sessions map[string]*SessionCredentials `json:"sessions"`
}

// FileCredentialStore is an explicit opt-in CredentialStore for headless hosts
// without an OS keychain. Files are written atomically with 0600 permissions.
type FileCredentialStore struct {
	mu       sync.Mutex
	path     string
	maxBytes int64
}

// NewFileCredentialStore creates a file-backed CredentialStore at path. When
// path is empty it resolves to <UserConfigDir>/chef-cli/credentials.json.
func NewFileCredentialStore(path string) (*FileCredentialStore, error) {
	resolved := strings.TrimSpace(path)
	if resolved == "" {
		cfgDir, err := os.UserConfigDir()
		if err != nil {
			return nil, fmt.Errorf("auth: resolve user config dir: %w", err)
		}
		resolved = filepath.Join(cfgDir, defaultCredentialDirName, defaultCredentialFileName)
	}
	if strings.ContainsRune(resolved, '\x00') {
		return nil, errors.New("auth: credential file path contains NUL byte")
	}
	return &FileCredentialStore{
		path:     resolved,
		maxBytes: defaultCredentialFileBytes,
	}, nil
}

// Backend returns "file".
func (f *FileCredentialStore) Backend() string { return "file" }

// Path returns the resolved credential file path.
func (f *FileCredentialStore) Path() string { return f.path }

// Load reads the session stored under key.
func (f *FileCredentialStore) Load(ctx context.Context, key string) (*SessionCredentials, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	normKey, err := NormalizeCredentialKey(key)
	if err != nil {
		return nil, err
	}
	bundle, err := f.readBundle()
	if err != nil {
		return nil, err
	}
	creds, ok := bundle.Sessions[normKey]
	if !ok || creds == nil {
		return nil, ErrCredentialsNotFound
	}
	if err := creds.Validate(); err != nil {
		return nil, err
	}
	clone := *creds
	return &clone, nil
}

// Save persists creds under key using an atomic 0600 file write.
func (f *FileCredentialStore) Save(ctx context.Context, key string, creds *SessionCredentials) error {
	normKey, err := NormalizeCredentialKey(key)
	if err != nil {
		return err
	}
	if err := creds.Validate(); err != nil {
		return err
	}
	return f.withLock(ctx, func() error {
		bundle, err := f.readBundle()
		if err != nil && !errors.Is(err, ErrCredentialsNotFound) {
			return err
		}
		if bundle == nil {
			bundle = &fileCredentialBundle{
				Version:  credentialStoreSchemaVer,
				Sessions: map[string]*SessionCredentials{},
			}
		}
		clone := *creds
		bundle.Sessions[normKey] = &clone
		return f.writeBundle(bundle)
	})
}

// Delete removes the session stored under key.
func (f *FileCredentialStore) Delete(ctx context.Context, key string) error {
	normKey, err := NormalizeCredentialKey(key)
	if err != nil {
		return err
	}
	return f.withLock(ctx, func() error {
		bundle, err := f.readBundle()
		if err != nil {
			return err
		}
		if _, ok := bundle.Sessions[normKey]; !ok {
			return ErrCredentialsNotFound
		}
		delete(bundle.Sessions, normKey)
		if len(bundle.Sessions) == 0 {
			if err := os.Remove(f.path); err != nil && !errors.Is(err, os.ErrNotExist) {
				return fmt.Errorf("auth: remove empty credential file: %w", err)
			}
			return nil
		}
		return f.writeBundle(bundle)
	})
}

func (f *FileCredentialStore) withLock(ctx context.Context, fn func() error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()

	dir := filepath.Dir(f.path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("auth: create credential directory: %w", err)
	}
	lockPath := f.path + ".lock"
	if info, err := os.Lstat(lockPath); err == nil {
		if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
			return errors.New("auth: credential lock file must be a regular non-symlink file")
		}
	}
	lockFile, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600) //nolint:gosec // reads operator-configured credential or token file path
	if err != nil {
		return fmt.Errorf("auth: open credential lock file: %w", err)
	}
	defer func() { _ = lockFile.Close() }()

	unlock, err := acquireFileLock(ctx, lockFile)
	if err != nil {
		return err
	}
	defer unlock()
	return fn()
}

func (f *FileCredentialStore) readBundle() (*fileCredentialBundle, error) {
	info, err := os.Lstat(f.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, ErrCredentialsNotFound
		}
		return nil, fmt.Errorf("auth: stat credential file: %w", err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return nil, errors.New("auth: credential file must be a regular non-symlink file")
	}
	file, err := os.Open(f.path)
	if err != nil {
		return nil, fmt.Errorf("auth: open credential file: %w", err)
	}
	defer func() { _ = file.Close() }()
	raw, err := io.ReadAll(io.LimitReader(file, f.maxBytes+1))
	if err != nil {
		return nil, fmt.Errorf("auth: read credential file: %w", err)
	}
	if int64(len(raw)) > f.maxBytes {
		return nil, errors.New("auth: credential file exceeds maximum size")
	}
	var bundle fileCredentialBundle
	if err := json.Unmarshal(raw, &bundle); err != nil {
		return nil, errors.New("auth: malformed credential file")
	}
	if bundle.Sessions == nil {
		bundle.Sessions = map[string]*SessionCredentials{}
	}
	return &bundle, nil
}

func (f *FileCredentialStore) writeBundle(bundle *fileCredentialBundle) error {
	dir := filepath.Dir(f.path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("auth: create credential directory: %w", err)
	}
	if info, err := os.Lstat(f.path); err == nil {
		if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
			return errors.New("auth: credential file must be a regular non-symlink file")
		}
	}
	payload, err := json.MarshalIndent(bundle, "", "  ")
	if err != nil {
		return fmt.Errorf("auth: encode credential bundle: %w", err)
	}
	payload = append(payload, '\n')
	if int64(len(payload)) > f.maxBytes {
		return errors.New("auth: credential bundle exceeds maximum size")
	}
	tmp, err := os.CreateTemp(dir, ".chef-cli-creds-*")
	if err != nil {
		return fmt.Errorf("auth: create temporary credential file: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("auth: chmod temporary credential file: %w", err)
	}
	if _, err := tmp.Write(payload); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("auth: write temporary credential file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("auth: close temporary credential file: %w", err)
	}
	if err := os.Rename(tmpPath, f.path); err != nil {
		return fmt.Errorf("auth: commit credential file: %w", err)
	}
	cleanup = false
	return nil
}

func encodeSessionPayload(creds *SessionCredentials) ([]byte, error) {
	if err := creds.Validate(); err != nil {
		return nil, err
	}
	return json.Marshal(creds) //nolint:gosec // persisting local session credentials to 0600 file
}

func decodeSessionPayload(raw []byte) (*SessionCredentials, error) {
	var creds SessionCredentials
	if err := json.Unmarshal(raw, &creds); err != nil {
		return nil, errors.New("auth: malformed stored session credentials")
	}
	if err := creds.Validate(); err != nil {
		return nil, err
	}
	return &creds, nil
}

func formatKeychainCmdError(op string, err error, stderr string, secrets ...string) error {
	detail := strings.TrimSpace(tokenlifecycle.RedactValues(stderr, secrets...))
	if detail != "" {
		return fmt.Errorf("auth: %s (%s): %w", op, detail, err)
	}
	return fmt.Errorf("auth: %s: %w", op, err)
}

const exclusiveFileLockPollInterval = 5 * time.Millisecond

// acquireExclusiveFileLock provides portable cross-process mutual exclusion
// using atomic O_CREATE|O_EXCL lockfile creation for platforms without flock
// or LockFileEx. It never expires or removes an existing lockfile by age;
// callers rely on context cancellation/timeout if a lock is held indefinitely.
func acquireExclusiveFileLock(ctx context.Context, lockPath string) (func(), error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600) //nolint:gosec // reads operator-configured credential or token file path
		if err == nil {
			_ = f.Close()
			return func() {
				_ = os.Remove(lockPath)
			}, nil
		}
		if !errors.Is(err, os.ErrExist) {
			return nil, fmt.Errorf("auth: acquire credential file lock: %w", err)
		}
		if err := sleepWithContext(ctx, exclusiveFileLockPollInterval); err != nil {
			return nil, err
		}
	}
}
