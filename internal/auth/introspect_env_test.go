package auth

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func clearIntrospectAuthEnv(t *testing.T) {
	t.Helper()
	for _, name := range []string{
		"CHEF_AUTH_INTROSPECT_CLIENT_ID",
		"CHEF_AUTH_INTROSPECT_AUTH_METHOD",
		"CHEF_AUTH_INTROSPECT_CLIENT_SECRET",
		"CHEF_AUTH_INTROSPECT_CLIENT_SECRET_FILE",
		"CHEF_AUTH_INTROSPECT_PRIVATE_KEY_PEM",
		"CHEF_AUTH_INTROSPECT_PRIVATE_KEY_FILE",
		"CHEF_AUTH_INTROSPECT_KEY_ID",
		"CHEF_AUTH_INTROSPECT_ASSERTION_AUDIENCE",
		"CHEF_AUTH_INTROSPECT_ASSERTION_TTL_SEC",
	} {
		t.Setenv(name, "")
	}
}

func TestReadIntrospectAuthConfigFromEnv(t *testing.T) {
	dir := t.TempDir()
	secretPath := filepath.Join(dir, "secret")
	keyPath := filepath.Join(dir, "key.pem")
	emptyPath := filepath.Join(dir, "empty")
	if err := os.WriteFile(secretPath, []byte("file-sec\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, []byte("-----BEGIN PRIVATE KEY-----\ndummy\n-----END PRIVATE KEY-----\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(emptyPath, []byte(" \t\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	clearIntrospectAuthEnv(t)
	t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_ID", "cid")
	t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_SECRET_FILE", secretPath)
	t.Setenv("CHEF_AUTH_INTROSPECT_PRIVATE_KEY_FILE", keyPath)
	t.Setenv("CHEF_AUTH_INTROSPECT_KEY_ID", "kid-1")
	t.Setenv("CHEF_AUTH_INTROSPECT_ASSERTION_AUDIENCE", "https://auth.example")
	t.Setenv("CHEF_AUTH_INTROSPECT_ASSERTION_TTL_SEC", "90")
	cfg, err := ReadIntrospectAuthConfigFromEnv()
	if err != nil {
		t.Fatalf("valid file config: %v", err)
	}
	if cfg.ClientSecret != "file-sec" || len(cfg.PrivateKeyPEM) == 0 || cfg.AssertionTTL != 90*time.Second {
		t.Fatalf("unexpected config: %+v", cfg)
	}

	clearIntrospectAuthEnv(t)
	t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_SECRET", "inline-sec")
	t.Setenv("CHEF_AUTH_INTROSPECT_PRIVATE_KEY_PEM", "inline-pem")
	cfg, err = ReadIntrospectAuthConfigFromEnv()
	if err != nil {
		t.Fatalf("valid inline config: %v", err)
	}
	if cfg.ClientSecret != "inline-sec" || string(cfg.PrivateKeyPEM) != "inline-pem" {
		t.Fatalf("unexpected inline config: %+v", cfg)
	}

	errCases := []struct {
		name       string
		env        map[string]string
		wantSubstr string
	}{
		{
			name: "both_client_secrets",
			env: map[string]string{
				"CHEF_AUTH_INTROSPECT_CLIENT_SECRET":      "inline",
				"CHEF_AUTH_INTROSPECT_CLIENT_SECRET_FILE": secretPath,
			},
			wantSubstr: "set only one of CHEF_AUTH_INTROSPECT_CLIENT_SECRET",
		},
		{
			name:       "empty_client_secret_file",
			env:        map[string]string{"CHEF_AUTH_INTROSPECT_CLIENT_SECRET_FILE": emptyPath},
			wantSubstr: "CHEF_AUTH_INTROSPECT_CLIENT_SECRET_FILE is empty",
		},
		{
			name:       "traversal_client_secret_file",
			env:        map[string]string{"CHEF_AUTH_INTROSPECT_CLIENT_SECRET_FILE": "../secret"},
			wantSubstr: "path traversal",
		},
		{
			name:       "directory_client_secret_file",
			env:        map[string]string{"CHEF_AUTH_INTROSPECT_CLIENT_SECRET_FILE": dir},
			wantSubstr: "regular file",
		},
		{
			name: "both_private_keys",
			env: map[string]string{
				"CHEF_AUTH_INTROSPECT_PRIVATE_KEY_PEM":  "pem",
				"CHEF_AUTH_INTROSPECT_PRIVATE_KEY_FILE": keyPath,
			},
			wantSubstr: "set only one of CHEF_AUTH_INTROSPECT_PRIVATE_KEY_PEM",
		},
		{
			name:       "empty_private_key_file",
			env:        map[string]string{"CHEF_AUTH_INTROSPECT_PRIVATE_KEY_FILE": emptyPath},
			wantSubstr: "CHEF_AUTH_INTROSPECT_PRIVATE_KEY_FILE is empty",
		},
		{
			name:       "non_numeric_ttl",
			env:        map[string]string{"CHEF_AUTH_INTROSPECT_ASSERTION_TTL_SEC": "abc"},
			wantSubstr: "invalid CHEF_AUTH_INTROSPECT_ASSERTION_TTL_SEC",
		},
		{
			name:       "non_positive_ttl",
			env:        map[string]string{"CHEF_AUTH_INTROSPECT_ASSERTION_TTL_SEC": "0"},
			wantSubstr: "must be positive",
		},
	}
	for _, tc := range errCases {
		t.Run(tc.name, func(t *testing.T) {
			clearIntrospectAuthEnv(t)
			for k, v := range tc.env {
				t.Setenv(k, v)
			}
			if _, err := ReadIntrospectAuthConfigFromEnv(); err == nil || !strings.Contains(err.Error(), tc.wantSubstr) {
				t.Fatalf("expected error containing %q, got %v", tc.wantSubstr, err)
			}
		})
	}
}
