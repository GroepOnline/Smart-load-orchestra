package auth

import "github.com/GroepOnline/Smart-load-orchestra/internal/auth/credstore"

const (
	// EnvAuthCredentialStore selects the interactive credential storage backend.
	EnvAuthCredentialStore = credstore.EnvAuthCredentialStore //nolint:gosec // constant names an environment variable or OAuth URN, not a secret
	// EnvAuthCredentialFile overrides the path used by the opt-in file store.
	EnvAuthCredentialFile = credstore.EnvAuthCredentialFile //nolint:gosec // constant names an environment variable or OAuth URN, not a secret

	// CredentialStoreModeAuto uses the OS keychain and does not silently fall
	// back to plaintext disk storage.
	CredentialStoreModeAuto = credstore.CredentialStoreModeAuto
	// CredentialStoreModeKeychain requires the OS keychain backend.
	CredentialStoreModeKeychain = credstore.CredentialStoreModeKeychain
	// CredentialStoreModeFile explicitly opts in to the 0600 file store for
	// headless hosts.
	CredentialStoreModeFile = credstore.CredentialStoreModeFile
)

var (
	// ErrCredentialsNotFound reports that no interactive session is stored for
	// the requested key.
	ErrCredentialsNotFound = credstore.ErrCredentialsNotFound
	// ErrKeychainUnavailable reports that the OS keychain backend is unavailable
	// on this host.
	ErrKeychainUnavailable = credstore.ErrKeychainUnavailable
)

// SessionCredentials holds an interactive OAuth 2.1 user session.
type SessionCredentials = credstore.SessionCredentials

// CredentialStore persists interactive OAuth session credentials.
type CredentialStore = credstore.CredentialStore

// CredentialStoreOptions configures OpenCredentialStore.
type CredentialStoreOptions = credstore.CredentialStoreOptions

// FileCredentialStore persists interactive OAuth sessions in a 0600 JSON file.
type FileCredentialStore = credstore.FileCredentialStore

// OpenCredentialStore opens the configured interactive credential store backend.
func OpenCredentialStore(opts CredentialStoreOptions) (CredentialStore, error) {
	return credstore.OpenCredentialStore(opts)
}

// NormalizeCredentialKey validates and canonicalizes a credential lookup key.
func NormalizeCredentialKey(raw string) (string, error) {
	return credstore.NormalizeCredentialKey(raw)
}

// NewFileCredentialStore opens or creates a 0600 file-backed credential store.
func NewFileCredentialStore(path string) (*FileCredentialStore, error) {
	return credstore.NewFileCredentialStore(path)
}

// OpenExistingFileCredentialStore opens an existing regular non-symlink
// credential file without creating one.
func OpenExistingFileCredentialStore(filePath string) (*FileCredentialStore, bool, error) {
	return credstore.OpenExistingFileCredentialStore(filePath)
}
