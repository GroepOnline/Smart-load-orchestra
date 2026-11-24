package auth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestEnvBackend(t *testing.T) {
	lookup := func(name string) (string, bool) {
		if name == "DB_PASS" {
			return "s3cret", true
		}
		return "", false
	}
	r, err := NewResolver("", NewEnvBackend(lookup))
	if err != nil {
		t.Fatal(err)
	}
	s, err := r.Resolve(t.Context(), SecretRef{Provider: "env", ExternalURI: "DB_PASS"}, "")
	if err != nil {
		t.Fatal(err)
	}
	if s.Reveal() != "s3cret" {
		t.Errorf("secret = %q", s.Reveal())
	}
	if _, err := r.Resolve(t.Context(), SecretRef{Provider: "env", ExternalURI: "MISSING"}, ""); !errors.Is(err, ErrSecretNotFound) {
		t.Fatalf("missing err = %v; want ErrSecretNotFound", err)
	}
	if _, err := r.Resolve(t.Context(), SecretRef{Provider: "env", ExternalURI: "A=B"}, ""); !errors.Is(err, ErrInvalidSecretRef) {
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

	r, err := NewResolver(root)
	if err != nil {
		t.Fatal(err)
	}
	s, err := r.Resolve(t.Context(), SecretRef{Provider: "file", ExternalURI: "keystore"}, "")
	if err != nil || s.Reveal() != "file-secret" {
		t.Fatalf("file secret = %q, %v", s.Reveal(), err)
	}
	s, err = r.Resolve(t.Context(), SecretRef{Provider: "file", ExternalURI: "nested/deep"}, "")
	if err != nil || s.Reveal() != "deep-secret" {
		t.Fatalf("nested secret = %q, %v", s.Reveal(), err)
	}
	// Traversal attempts are all rejected or jailed by os.Root.
	for _, uri := range []string{"../outside", "../../etc/hostname", "/etc/hostname", "", ".", "keystore\x00"} {
		if _, err := r.Resolve(t.Context(), SecretRef{Provider: "file", ExternalURI: uri}, ""); err == nil {
			t.Errorf("uri %q resolved — traversal guard failed", uri)
		}
	}
	if _, err := r.Resolve(t.Context(), SecretRef{Provider: "file", ExternalURI: "nope"}, ""); !errors.Is(err, ErrSecretNotFound) {
		t.Fatalf("missing file err = %v; want ErrSecretNotFound", err)
	}
	// Symlink escape: os.Root refuses links resolving outside the root.
	if err := os.Symlink(filepath.Join(outside, "outside"), filepath.Join(root, "link")); err == nil {
		if _, err := r.Resolve(t.Context(), SecretRef{Provider: "file", ExternalURI: "link"}, ""); err == nil {
			t.Error("symlink escape resolved")
		}
	}
}

func TestFileBackendBadRoot(t *testing.T) {
	if _, err := NewFileBackend(""); err == nil {
		t.Error("empty root accepted")
	}
	if _, err := NewFileBackend(filepath.Join(t.TempDir(), "nonexistent")); err == nil {
		t.Error("nonexistent root accepted")
	}
}

func TestResolverBindingsAndProviders(t *testing.T) {
	r, err := NewResolver("", NewEnvBackend(func(n string) (string, bool) { return "v", true }))
	if err != nil {
		t.Fatal(err)
	}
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
	if _, err := r.Resolve(t.Context(), SecretRef{Provider: "vault", ExternalURI: "x"}, ""); !errors.Is(err, ErrUnknownSecretProvider) {
		t.Fatalf("unknown provider err = %v; want ErrUnknownSecretProvider", err)
	}
	if _, err := r.Resolve(t.Context(), SecretRef{Provider: "", ExternalURI: "x"}, ""); !errors.Is(err, ErrInvalidSecretRef) {
		t.Fatalf("empty provider err = %v; want ErrInvalidSecretRef", err)
	}
	if _, err := r.Resolve(t.Context(), SecretRef{Provider: "env", ExternalURI: ""}, ""); !errors.Is(err, ErrInvalidSecretRef) {
		t.Fatalf("empty uri err = %v; want ErrInvalidSecretRef", err)
	}
}

func TestResolverCustomPrecedence(t *testing.T) {
	custom := BackendFunc{
		Name: "env",
		Fn:   func(_ context.Context, _ string) ([]byte, error) { return []byte("custom"), nil },
	}
	r, err := NewResolver("", custom)
	if err != nil {
		t.Fatal(err)
	}
	s, err := r.Resolve(t.Context(), SecretRef{Provider: "env", ExternalURI: "WHATEVER"}, "")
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
	r, err = NewResolver("", vault)
	if err != nil {
		t.Fatal(err)
	}
	s, err = r.Resolve(t.Context(), SecretRef{Provider: "vault", ExternalURI: "k/path"}, "")
	if err != nil || s.Reveal() != "vault:k/path" {
		t.Fatalf("custom provider = %q, %v", s.Reveal(), err)
	}
}

func TestSecretRedaction(t *testing.T) {
	s := Secret{value: []byte("ultra-secret-value")}
	for _, rendered := range []string{
		s.String(),
		fmt.Sprintf("%s", s),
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
