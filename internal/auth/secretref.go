package auth

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// SecretRef identifies one externally held secret. It mirrors
// schemas/secret-ref.schema.json: provider picks the backend, external_uri
// the provider-specific key, allowed_bindings the callers allowed to use it.
type SecretRef struct {
	Provider        string
	ExternalURI     string
	AllowedBindings []string
}

// Secret carries resolved secret material. The value can never be rendered
// through formatting or serialization; only the explicit Reveal methods
// expose it.
type Secret struct {
	value []byte
}

const redacted = "[REDACTED]"

// String redacts the secret for fmt rendering.
func (s Secret) String() string { return redacted }

// GoString redacts the secret for %#v rendering.
func (s Secret) GoString() string { return redacted }

// MarshalText redacts the secret in text encoding.
func (s Secret) MarshalText() ([]byte, error) { return []byte(redacted), nil }

// MarshalJSON redacts the secret in JSON encoding.
func (s Secret) MarshalJSON() ([]byte, error) { return []byte(`"` + redacted + `"`), nil }

// Reveal returns the secret material as a string.
func (s Secret) Reveal() string { return string(s.value) }

// RevealBytes returns a copy of the secret material.
func (s Secret) RevealBytes() []byte { return slices.Clone(s.value) }

// Backend resolves one provider's external URIs to secret material.
// Implementations must be read-only and safe for concurrent use.
type Backend interface {
	// Provider is the SecretRef provider this backend handles.
	Provider() string
	// Resolve returns the secret bytes for ref.ExternalURI.
	Resolve(ctx context.Context, uri string) ([]byte, error)
}

// BackendFunc adapts a function to Backend for custom providers.
type BackendFunc struct {
	Name string
	Fn   func(ctx context.Context, uri string) ([]byte, error)
}

// Provider implements Backend.
func (b BackendFunc) Provider() string { return b.Name }

// Resolve implements Backend.
func (b BackendFunc) Resolve(ctx context.Context, uri string) ([]byte, error) {
	return b.Fn(ctx, uri)
}

type envBackend struct {
	lookup func(string) (string, bool)
}

// NewEnvBackend resolves external_uri as an environment variable name. A nil
// lookup reads os.LookupEnv; tests inject a map-backed lookup.
func NewEnvBackend(lookup func(string) (string, bool)) Backend {
	if lookup == nil {
		lookup = os.LookupEnv
	}
	return envBackend{lookup: lookup}
}

func (envBackend) Provider() string { return "env" }

func (b envBackend) Resolve(_ context.Context, uri string) ([]byte, error) {
	if uri == "" || strings.ContainsAny(uri, "=\x00") {
		return nil, fmt.Errorf("%w: invalid environment name", ErrInvalidSecretRef)
	}
	value, ok := b.lookup(uri)
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrSecretNotFound, uri)
	}
	return []byte(value), nil
}

type fileBackend struct {
	root *os.Root
}

// NewFileBackend resolves external_uri as a relative path inside rootDir,
// opened read-only through os.Root: ".." segments, absolute paths and
// symlinks can never escape the root.
func NewFileBackend(rootDir string) (Backend, error) {
	if rootDir == "" {
		return nil, fmt.Errorf("%w: file backend root is required", ErrInvalidSecretRef)
	}
	root, err := os.OpenRoot(rootDir)
	if err != nil {
		return nil, fmt.Errorf("auth: open secret root: %w", err)
	}
	return fileBackend{root: root}, nil
}

func (fileBackend) Provider() string { return "file" }

func (b fileBackend) Resolve(_ context.Context, uri string) ([]byte, error) {
	if uri == "" || filepath.IsAbs(uri) || filepath.Clean(uri) == "." || strings.ContainsRune(uri, 0) {
		return nil, fmt.Errorf("%w: invalid secret file path", ErrInvalidSecretRef)
	}
	data, err := b.root.ReadFile(uri)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, fmt.Errorf("%w: %s", ErrSecretNotFound, uri)
		}
		return nil, fmt.Errorf("auth: read secret file: %w", err)
	}
	return data, nil
}

// Resolver dispatches SecretRefs to the first backend claiming their
// provider. Custom backends register before the built-ins, so they take
// explicit precedence — including shadowing a built-in provider name.
type Resolver struct {
	backends []Backend
}

// NewResolver wires custom backends first (explicit precedence), then the
// built-in env backend, and — when fileRoot is non-empty — the built-in file
// backend rooted read-only at fileRoot.
func NewResolver(fileRoot string, custom ...Backend) (*Resolver, error) {
	backends := slices.Clone(custom)
	backends = append(backends, NewEnvBackend(nil))
	if fileRoot != "" {
		file, err := NewFileBackend(fileRoot)
		if err != nil {
			return nil, err
		}
		backends = append(backends, file)
	}
	return &Resolver{backends: backends}, nil
}

// Resolve validates the binding, selects the provider backend, and returns a
// redacted Secret. An empty allowed_bindings list permits every binding.
func (r *Resolver) Resolve(ctx context.Context, ref SecretRef, binding string) (Secret, error) {
	if ref.Provider == "" || ref.ExternalURI == "" {
		return Secret{}, fmt.Errorf("%w: provider and external_uri are required", ErrInvalidSecretRef)
	}
	if len(ref.AllowedBindings) > 0 && !slices.Contains(ref.AllowedBindings, binding) {
		return Secret{}, fmt.Errorf("%w: %q", ErrSecretBindingDenied, binding)
	}
	for _, backend := range r.backends {
		if backend.Provider() != ref.Provider {
			continue
		}
		value, err := backend.Resolve(ctx, ref.ExternalURI)
		if err != nil {
			return Secret{}, err
		}
		return Secret{value: value}, nil
	}
	return Secret{}, fmt.Errorf("%w: %q", ErrUnknownSecretProvider, ref.Provider)
}
