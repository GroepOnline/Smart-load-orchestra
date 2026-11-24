package auth

import (
	"context"
	"errors"
	"fmt"
	"io"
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
	if b.Fn == nil {
		return nil, fmt.Errorf("%w: nil secret backend resolver", ErrInvalidSecretRef)
	}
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
	root     *os.Root
	maxBytes int64
}

// NewFileBackend resolves external_uri as a relative path inside rootDir,
// opened read-only through os.Root: ".." segments, absolute paths and
// symlinks can never escape the root. maxSecretBytes caps the bytes read per
// secret (Class-C policy, required > 0). The returned backend implements
// io.Closer to release the underlying directory descriptor. Platforms without
// confined nonblocking opens do not support the file backend.
func NewFileBackend(rootDir string, maxSecretBytes int64) (Backend, error) {
	if rootDir == "" {
		return nil, fmt.Errorf("%w: file backend root is required", ErrInvalidSecretRef)
	}
	if maxSecretBytes <= 0 {
		return nil, fmt.Errorf("%w: file backend max secret bytes must be positive (Class-C policy)", ErrInvalidSecretRef)
	}
	if !confinedSecretOpenSupported {
		return nil, fmt.Errorf("%w: confined nonblocking secret file opens unavailable", errors.ErrUnsupported)
	}
	root, err := os.OpenRoot(rootDir)
	if err != nil {
		return nil, fmt.Errorf("auth: open secret root: %w", err)
	}
	return &fileBackend{root: root, maxBytes: maxSecretBytes}, nil
}

func (*fileBackend) Provider() string { return "file" }

func (b *fileBackend) Resolve(_ context.Context, uri string) ([]byte, error) {
	if uri == "" || filepath.IsAbs(uri) || filepath.Clean(uri) == "." || strings.ContainsRune(uri, 0) {
		return nil, fmt.Errorf("%w: invalid secret file path", ErrInvalidSecretRef)
	}
	f, err := openSecretFile(b.root, uri)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, fmt.Errorf("%w: %s", ErrSecretNotFound, uri)
		}
		return nil, fmt.Errorf("auth: open secret file: %w", err)
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		return nil, fmt.Errorf("auth: stat secret file: %w", err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%w: secret path is not a regular file", ErrInvalidSecretRef)
	}
	data, err := io.ReadAll(io.LimitReader(f, b.maxBytes+1))
	if err != nil {
		return nil, fmt.Errorf("auth: read secret file: %w", err)
	}
	if int64(len(data)) > b.maxBytes {
		return nil, fmt.Errorf("%w: secret exceeds configured byte limit", ErrInvalidSecretRef)
	}
	return data, nil
}

// Close releases the underlying root directory file descriptor.
func (b *fileBackend) Close() error {
	if b == nil || b.root == nil {
		return nil
	}
	return b.root.Close()
}

// ResolverConfig carries the built-in file backend settings and any custom
// provider backends. Limits are Class-C data injected by the caller.
type ResolverConfig struct {
	// FileRoot, when non-empty, mounts the read-only root-confined file backend.
	FileRoot string
	// MaxSecretBytes caps the bytes read per secret file (Class-C policy;
	// required > 0 whenever FileRoot is non-empty).
	MaxSecretBytes int64
	// Custom registers provider backends ahead of the built-ins (explicit
	// precedence, including shadowing a built-in provider name).
	Custom []Backend
}

// Resolver dispatches SecretRefs to the first backend claiming their
// provider. Custom backends register before the built-ins, so they take
// explicit precedence — including shadowing a built-in provider name.
type Resolver struct {
	backends []Backend
}

// NewResolver wires custom backends first (explicit precedence), then the
// built-in env backend, and — when cfg.FileRoot is non-empty — the built-in
// file backend rooted read-only at cfg.FileRoot with cfg.MaxSecretBytes.
func NewResolver(cfg ResolverConfig) (*Resolver, error) {
	backends := make([]Backend, 0, len(cfg.Custom)+2)
	for _, b := range cfg.Custom {
		if b == nil {
			return nil, fmt.Errorf("%w: nil secret backend", ErrInvalidSecretRef)
		}
		if b.Provider() == "" {
			return nil, fmt.Errorf("%w: secret backend provider is required", ErrInvalidSecretRef)
		}
		backends = append(backends, b)
	}
	backends = append(backends, NewEnvBackend(nil))
	if cfg.FileRoot != "" {
		file, err := NewFileBackend(cfg.FileRoot, cfg.MaxSecretBytes)
		if err != nil {
			return nil, err
		}
		backends = append(backends, file)
	}
	return &Resolver{backends: backends}, nil
}

// Close closes every backend implementing io.Closer (such as the root-confined
// file backend) and returns any errors joined via errors.Join.
func (r *Resolver) Close() error {
	if r == nil {
		return nil
	}
	var errs []error
	for _, backend := range r.backends {
		if closer, ok := backend.(io.Closer); ok {
			if err := closer.Close(); err != nil {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}

// Resolve validates the binding, selects the provider backend, and returns a
// redacted Secret. Empty allowed_bindings or empty caller binding fail closed
// (deny all) per schemas/secret-ref.schema.json.
func (r *Resolver) Resolve(ctx context.Context, ref SecretRef, binding string) (Secret, error) {
	if ref.Provider == "" || ref.ExternalURI == "" {
		return Secret{}, fmt.Errorf("%w: provider and external_uri are required", ErrInvalidSecretRef)
	}
	if binding == "" || len(ref.AllowedBindings) == 0 || !slices.Contains(ref.AllowedBindings, binding) {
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
		return Secret{value: slices.Clone(value)}, nil
	}
	return Secret{}, fmt.Errorf("%w: %q", ErrUnknownSecretProvider, ref.Provider)
}
