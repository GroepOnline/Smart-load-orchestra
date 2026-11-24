package auth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

const testMaxSecretBytes = 4096

func TestEnvBackend(t *testing.T) {
	lookup := func(name string) (string, bool) {
		if name == "DB_PASS" {
			return "s3cret", true
		}
		return "", false
	}
	r, err := NewResolver(ResolverConfig{Custom: []Backend{NewEnvBackend(lookup)}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close() })

	s, err := r.Resolve(t.Context(), SecretRef{
		Provider:        "env",
		ExternalURI:     "DB_PASS",
		AllowedBindings: []string{"server"},
	}, "server")
	if err != nil {
		t.Fatal(err)
	}
	if s.Reveal() != "s3cret" {
		t.Errorf("secret = %q", s.Reveal())
	}
	if _, err := r.Resolve(t.Context(), SecretRef{
		Provider:        "env",
		ExternalURI:     "MISSING",
		AllowedBindings: []string{"server"},
	}, "server"); !errors.Is(err, ErrSecretNotFound) {
		t.Fatalf("missing err = %v; want ErrSecretNotFound", err)
	}
	if _, err := r.Resolve(t.Context(), SecretRef{
		Provider:        "env",
		ExternalURI:     "A=B",
		AllowedBindings: []string{"server"},
	}, "server"); !errors.Is(err, ErrInvalidSecretRef) {
		t.Fatalf("invalid name err = %v; want ErrInvalidSecretRef", err)
	}
}

func TestEnvBackendDefaultLookup(t *testing.T) {
	t.Setenv("CHEF_TEST_SECRET", "from-env")
	b := NewEnvBackend(nil)
	got, err := b.Resolve(t.Context(), "CHEF_TEST_SECRET")
	if err != nil || string(got) != "from-env" {
		t.Fatalf("resolve = %q, %v", got, err)
	}
}

func TestFileBackend(t *testing.T) {
	root := t.TempDir()
	if !confinedSecretOpenSupported {
		if _, err := NewFileBackend(root, testMaxSecretBytes); !errors.Is(err, errors.ErrUnsupported) {
			t.Fatalf("unsupported file backend: got %v; want ErrUnsupported", err)
		}
		return
	}
	if err := os.WriteFile(filepath.Join(root, "keystore"), []byte("file-secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(root, "nested"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "nested", "deep"), []byte("deep-secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	outside := t.TempDir()
	if err := os.WriteFile(filepath.Join(outside, "outside"), []byte("outside-secret"), 0o600); err != nil {
		t.Fatal(err)
	}

	r, err := NewResolver(ResolverConfig{FileRoot: root, MaxSecretBytes: testMaxSecretBytes})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close() })

	allow := []string{"runner"}
	s, err := r.Resolve(t.Context(), SecretRef{Provider: "file", ExternalURI: "keystore", AllowedBindings: allow}, "runner")
	if err != nil || s.Reveal() != "file-secret" {
		t.Fatalf("file secret = %q, %v", s.Reveal(), err)
	}
	s, err = r.Resolve(t.Context(), SecretRef{Provider: "file", ExternalURI: "nested/deep", AllowedBindings: allow}, "runner")
	if err != nil || s.Reveal() != "deep-secret" {
		t.Fatalf("nested secret = %q, %v", s.Reveal(), err)
	}
	// Directory (non-regular file) must be rejected.
	if _, err := r.Resolve(t.Context(), SecretRef{Provider: "file", ExternalURI: "nested", AllowedBindings: allow}, "runner"); !errors.Is(err, ErrInvalidSecretRef) {
		t.Fatalf("directory err = %v; want ErrInvalidSecretRef", err)
	}
	// Traversal attempts are all rejected or jailed by os.Root.
	for _, uri := range []string{"../outside", "../../etc/hostname", "/etc/hostname", "", ".", "keystore\x00"} {
		if _, err := r.Resolve(t.Context(), SecretRef{Provider: "file", ExternalURI: uri, AllowedBindings: allow}, "runner"); err == nil {
			t.Errorf("uri %q resolved — traversal guard failed", uri)
		}
	}
	if _, err := r.Resolve(t.Context(), SecretRef{Provider: "file", ExternalURI: "nope", AllowedBindings: allow}, "runner"); !errors.Is(err, ErrSecretNotFound) {
		t.Fatalf("missing file err = %v; want ErrSecretNotFound", err)
	}
	// Symlink escape: os.Root refuses links resolving outside the root.
	if err := os.Symlink(filepath.Join(outside, "outside"), filepath.Join(root, "link")); err == nil {
		if _, err := r.Resolve(t.Context(), SecretRef{Provider: "file", ExternalURI: "link", AllowedBindings: allow}, "runner"); err == nil {
			t.Error("symlink escape resolved")
		}
	}
}

func TestFileBackendMaxBytesAndClose(t *testing.T) {
	if !confinedSecretOpenSupported {
		t.Skip("file backend unavailable on this platform")
	}
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "exact"), []byte("12345678"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "too-big"), []byte("123456789"), 0o600); err != nil {
		t.Fatal(err)
	}
	var customClosed atomic.Bool
	closerBackend := &closableBackend{
		name:   "vault",
		closed: &customClosed,
	}
	r, err := NewResolver(ResolverConfig{
		FileRoot:       root,
		MaxSecretBytes: 8,
		Custom:         []Backend{closerBackend},
	})
	if err != nil {
		t.Fatal(err)
	}
	allow := []string{"runner"}
	s, err := r.Resolve(t.Context(), SecretRef{Provider: "file", ExternalURI: "exact", AllowedBindings: allow}, "runner")
	if err != nil || s.Reveal() != "12345678" {
		t.Fatalf("exact-limit secret = %q, %v", s.Reveal(), err)
	}
	if _, err := r.Resolve(t.Context(), SecretRef{Provider: "file", ExternalURI: "too-big", AllowedBindings: allow}, "runner"); !errors.Is(err, ErrInvalidSecretRef) {
		t.Fatalf("oversize secret err = %v; want ErrInvalidSecretRef", err)
	}

	// Closing Resolver must close both fileBackend (*os.Root) and custom io.Closer backends.
	if err := r.Close(); err != nil {
		t.Fatalf("Resolver.Close: %v", err)
	}
	if !customClosed.Load() {
		t.Error("custom io.Closer backend was not closed")
	}
	if _, err := r.Resolve(t.Context(), SecretRef{Provider: "file", ExternalURI: "exact", AllowedBindings: allow}, "runner"); err == nil {
		t.Error("fileBackend resolved after Resolver.Close")
	}
}

type closableBackend struct {
	name   string
	closed *atomic.Bool
}

func (b *closableBackend) Provider() string { return b.name }
func (b *closableBackend) Resolve(_ context.Context, _ string) ([]byte, error) {
	return []byte("v"), nil
}
func (b *closableBackend) Close() error {
	b.closed.Store(true)
	return nil
}

func TestFileBackendBadRootAndLimit(t *testing.T) {
	if _, err := NewFileBackend("", testMaxSecretBytes); err == nil {
		t.Error("empty root accepted")
	}
	if _, err := NewFileBackend(t.TempDir(), 0); err == nil {
		t.Error("zero MaxSecretBytes accepted")
	}
	if _, err := NewFileBackend(filepath.Join(t.TempDir(), "nonexistent"), testMaxSecretBytes); err == nil {
		t.Error("nonexistent root accepted")
	}
}

func TestResolverBindingsAndProviders(t *testing.T) {
	r, err := NewResolver(ResolverConfig{Custom: []Backend{
		NewEnvBackend(func(n string) (string, bool) { return "v", true }),
	}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close() })

	ref := SecretRef{Provider: "env", ExternalURI: "X", AllowedBindings: []string{"runner", "server"}}
	if _, err := r.Resolve(t.Context(), ref, "runner"); err != nil {
		t.Fatalf("allowed binding rejected: %v", err)
	}
	if _, err := r.Resolve(t.Context(), ref, "bridge"); !errors.Is(err, ErrSecretBindingDenied) {
		t.Fatalf("denied binding err = %v; want ErrSecretBindingDenied", err)
	}
	if StatusCode(ErrSecretBindingDenied) != 403 {
		t.Error("binding denial must map to 403")
	}
	// Empty AllowedBindings MUST fail closed (deny all) per schemas/secret-ref.schema.json.
	for name, emptyRef := range map[string]SecretRef{
		"nil allowed_bindings":   {Provider: "env", ExternalURI: "X", AllowedBindings: nil},
		"empty allowed_bindings": {Provider: "env", ExternalURI: "X", AllowedBindings: []string{}},
	} {
		for _, binding := range []string{"", "runner"} {
			if _, err := r.Resolve(t.Context(), emptyRef, binding); !errors.Is(err, ErrSecretBindingDenied) {
				t.Errorf("%s (binding=%q): err = %v; want ErrSecretBindingDenied", name, binding, err)
			}
		}
	}
	if _, err := r.Resolve(t.Context(), SecretRef{Provider: "vault", ExternalURI: "x", AllowedBindings: []string{"runner"}}, "runner"); !errors.Is(err, ErrUnknownSecretProvider) {
		t.Fatalf("unknown provider err = %v; want ErrUnknownSecretProvider", err)
	}
	if _, err := r.Resolve(t.Context(), SecretRef{Provider: "", ExternalURI: "x", AllowedBindings: []string{"runner"}}, "runner"); !errors.Is(err, ErrInvalidSecretRef) {
		t.Fatalf("empty provider err = %v; want ErrInvalidSecretRef", err)
	}
	if _, err := r.Resolve(t.Context(), SecretRef{Provider: "env", ExternalURI: "", AllowedBindings: []string{"runner"}}, "runner"); !errors.Is(err, ErrInvalidSecretRef) {
		t.Fatalf("empty uri err = %v; want ErrInvalidSecretRef", err)
	}
}

func TestResolverNilBackendAndSliceIsolation(t *testing.T) {
	if _, err := NewResolver(ResolverConfig{Custom: []Backend{nil}}); !errors.Is(err, ErrInvalidSecretRef) {
		t.Fatalf("nil backend err = %v; want ErrInvalidSecretRef", err)
	}
	if _, err := NewResolver(ResolverConfig{Custom: []Backend{BackendFunc{Name: ""}}}); !errors.Is(err, ErrInvalidSecretRef) {
		t.Fatalf("empty backend provider err = %v; want ErrInvalidSecretRef", err)
	}

	shared := []byte("original-secret")
	custom := BackendFunc{
		Name: "vault",
		Fn:   func(_ context.Context, _ string) ([]byte, error) { return shared, nil },
	}
	r, err := NewResolver(ResolverConfig{Custom: []Backend{custom}})
	if err != nil {
		t.Fatal(err)
	}
	s, err := r.Resolve(t.Context(), SecretRef{Provider: "vault", ExternalURI: "k", AllowedBindings: []string{"runner"}}, "runner")
	if err != nil {
		t.Fatal(err)
	}
	// Mutating backend's slice after Resolve must not affect Secret.
	shared[0] = 'X'
	if s.Reveal() != "original-secret" {
		t.Fatalf("Secret aliased backend buffer: got %q", s.Reveal())
	}
}

func TestResolverCustomPrecedence(t *testing.T) {
	custom := BackendFunc{
		Name: "env",
		Fn:   func(_ context.Context, _ string) ([]byte, error) { return []byte("custom"), nil },
	}
	r, err := NewResolver(ResolverConfig{Custom: []Backend{custom}})
	if err != nil {
		t.Fatal(err)
	}
	allow := []string{"runner"}
	s, err := r.Resolve(t.Context(), SecretRef{Provider: "env", ExternalURI: "WHATEVER", AllowedBindings: allow}, "runner")
	if err != nil {
		t.Fatal(err)
	}
	if s.Reveal() != "custom" {
		t.Error("custom backend did not take precedence over built-in env")
	}
	vault := BackendFunc{
		Name: "vault",
		Fn:   func(_ context.Context, uri string) ([]byte, error) { return []byte("vault:" + uri), nil },
	}
	r, err = NewResolver(ResolverConfig{Custom: []Backend{vault}})
	if err != nil {
		t.Fatal(err)
	}
	s, err = r.Resolve(t.Context(), SecretRef{Provider: "vault", ExternalURI: "k/path", AllowedBindings: allow}, "runner")
	if err != nil || s.Reveal() != "vault:k/path" {
		t.Fatalf("custom provider = %q, %v", s.Reveal(), err)
	}
}

func TestSecretRedaction(t *testing.T) {
	s := Secret{value: []byte("ultra-secret-value")}
	for _, rendered := range []string{
		s.String(),
		string(fmt.Appendf(nil, "%s", s)),
		fmt.Sprintf("%v", s),
		fmt.Sprintf("%#v", s),
	} {
		if strings.Contains(rendered, "ultra-secret-value") {
			t.Errorf("secret leaked via render: %q", rendered)
		}
	}
	data, err := json.Marshal(s)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), "ultra-secret-value") {
		t.Errorf("secret leaked via JSON: %s", data)
	}
	text, err := s.MarshalText()
	if err != nil || strings.Contains(string(text), "ultra-secret-value") {
		t.Errorf("secret leaked via MarshalText: %q", text)
	}
	if s.Reveal() != "ultra-secret-value" || string(s.RevealBytes()) != "ultra-secret-value" {
		t.Error("Reveal does not return secret material")
	}
}
