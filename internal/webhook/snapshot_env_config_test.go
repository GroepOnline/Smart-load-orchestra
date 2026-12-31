package webhook

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestLoadSnapshotPushHeadersFromEnvSuccess(t *testing.T) {
	t.Setenv("CHEF_STATUS_PUSH_HEADERS", "")
	t.Setenv("CHEF_STATUS_PUSH_HEADER_FILES", "")

	headers, headerFiles, err := LoadSnapshotPushHeadersFromEnv()
	if err != nil {
		t.Fatalf("unset env: %v", err)
	}
	if headers != nil || headerFiles != nil {
		t.Fatalf("expected nil maps when unset, got headers=%v files=%v", headers, headerFiles)
	}

	dir := t.TempDir()
	secretPath := filepath.Join(dir, "cf-secret")
	if err := os.WriteFile(secretPath, []byte("secret-value\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	t.Setenv("CHEF_STATUS_PUSH_HEADERS", "X-Region=eu-west-1, X-Env = prod ")
	t.Setenv("CHEF_STATUS_PUSH_HEADER_FILES", `{"CF-Access-Client-Secret":"`+filepath.ToSlash(secretPath)+`"}`)

	headers, headerFiles, err = LoadSnapshotPushHeadersFromEnv()
	if err != nil {
		t.Fatalf("valid env: %v", err)
	}
	if headers["X-Region"] != "eu-west-1" || headers["X-Env"] != "prod" {
		t.Fatalf("unexpected headers: %v", headers)
	}
	if headerFiles["CF-Access-Client-Secret"] != filepath.Clean(secretPath) {
		t.Fatalf("unexpected headerFiles: %v", headerFiles)
	}

	t.Setenv("CHEF_STATUS_PUSH_HEADERS", `{"X-JSON":"ok"}`)
	t.Setenv("CHEF_STATUS_PUSH_HEADER_FILES", "")
	headers, headerFiles, err = LoadSnapshotPushHeadersFromEnv()
	if err != nil {
		t.Fatalf("valid JSON headers: %v", err)
	}
	if headers["X-JSON"] != "ok" || headerFiles != nil {
		t.Fatalf("unexpected JSON parse result: headers=%v files=%v", headers, headerFiles)
	}
}

func TestLoadSnapshotPushHeadersFromEnvErrors(t *testing.T) {
	dir := t.TempDir()
	nulFile := filepath.Join(dir, "nul")
	multilineFile := filepath.Join(dir, "multiline")
	blankFile := filepath.Join(dir, "blank")
	if err := os.WriteFile(nulFile, []byte("abc\x00def"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(multilineFile, []byte("line1\nline2\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(blankFile, []byte("   \n\t "), 0o600); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name        string
		headers     string
		headerFiles string
		wantSubstr  string
	}{
		{name: "invalid_json", headers: "{bad", wantSubstr: "invalid CHEF_STATUS_PUSH_HEADERS JSON"},
		{name: "empty_json", headers: "{}", wantSubstr: "must not be an empty object"},
		{name: "json_empty_name", headers: `{"":"val"}`, wantSubstr: "non-empty header name and value"},
		{name: "json_empty_value", headers: `{"X-A":"   "}`, wantSubstr: "non-empty header name and value"},
		{name: "json_duplicate_trimmed", headers: `{"X-A":"1"," X-A ":"2"}`, wantSubstr: "duplicate header"},
		{name: "empty_csv_entry", headers: "X-A=1,", wantSubstr: "empty header entry"},
		{name: "missing_equals", headers: "X-NoEquals", wantSubstr: "Header=Value format"},
		{name: "empty_name", headers: "=val", wantSubstr: "non-empty header name and value"},
		{name: "empty_value", headers: "X-A=", wantSubstr: "non-empty header name and value"},
		{name: "duplicate_header", headers: "X-A=1,X-A=2", wantSubstr: "duplicate header"},
		{name: "invalid_files_map", headerFiles: "{bad", wantSubstr: "invalid CHEF_STATUS_PUSH_HEADER_FILES JSON"},
		{name: "blank_file_path", headerFiles: `{"X-Sec":"   "}`, wantSubstr: "non-empty header name and value"},
		{name: "traversal_path", headerFiles: "X-Sec=../secret", wantSubstr: "path traversal"},
		{name: "missing_file", headerFiles: "X-Sec=" + filepath.Join(dir, "does-not-exist"), wantSubstr: "read CHEF_STATUS_PUSH_HEADER_FILES[X-Sec]"},
		{name: "directory_not_file", headerFiles: "X-Sec=" + dir, wantSubstr: "regular file"},
		{name: "nul_in_file", headerFiles: "X-Sec=" + nulFile, wantSubstr: "NUL bytes"},
		{name: "multiline_file", headerFiles: "X-Sec=" + multilineFile, wantSubstr: "single-line value"},
		{name: "blank_file", headerFiles: "X-Sec=" + blankFile, wantSubstr: "single-line value"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("CHEF_STATUS_PUSH_HEADERS", tc.headers)
			t.Setenv("CHEF_STATUS_PUSH_HEADER_FILES", tc.headerFiles)
			_, _, err := LoadSnapshotPushHeadersFromEnv()
			if err == nil || !strings.Contains(err.Error(), tc.wantSubstr) {
				t.Fatalf("expected error containing %q, got %v", tc.wantSubstr, err)
			}
		})
	}

	if _, err := readSnapshotSecretFileChecked("TEST_ENV", "   "); err == nil || !strings.Contains(err.Error(), "must not be blank") {
		t.Fatalf("expected blank path error, got %v", err)
	}
	if _, err := readSnapshotSecretFileChecked("TEST_ENV", "bad\x00path"); err == nil || !strings.Contains(err.Error(), "NUL byte") {
		t.Fatalf("expected NUL path error, got %v", err)
	}
}

func clearSnapshotOAuthEnv(t *testing.T) {
	t.Helper()
	for _, name := range []string{
		"CHEF_STATUS_PUSH_OAUTH_TOKEN_URL",
		"CHEF_STATUS_PUSH_OAUTH_CLIENT_ID",
		"CHEF_STATUS_PUSH_OAUTH_AUTH_METHOD",
		"CHEF_STATUS_PUSH_OAUTH_CLIENT_SECRET",
		"CHEF_STATUS_PUSH_OAUTH_CLIENT_SECRET_FILE",
		"CHEF_STATUS_PUSH_OAUTH_CLIENT_SECRET_AUTH_METHOD",
		"CHEF_STATUS_PUSH_OAUTH_PRIVATE_KEY_FILE",
		"CHEF_STATUS_PUSH_OAUTH_PRIVATE_KEY_PEM",
		"CHEF_STATUS_PUSH_OAUTH_KEY_ID",
		"CHEF_STATUS_PUSH_OAUTH_AUDIENCE",
		"CHEF_STATUS_PUSH_OAUTH_RESOURCE",
		"CHEF_STATUS_PUSH_OAUTH_SCOPE",
	} {
		t.Setenv(name, "")
	}
}

func TestLoadSnapshotPushOAuthFromEnvSuccess(t *testing.T) {
	clearSnapshotOAuthEnv(t)

	cfg, err := LoadSnapshotPushOAuthFromEnv()
	if err != nil || cfg != nil {
		t.Fatalf("expected nil config when unset, got cfg=%+v err=%v", cfg, err)
	}

	dir := t.TempDir()
	secretPath := filepath.Join(dir, "oauth-secret")
	keyPath := filepath.Join(dir, "oauth-key.pem")
	keyPEM := generateTestECKeyPEM(t)
	if err := os.WriteFile(secretPath, []byte("client-sec-123\r\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, []byte(keyPEM), 0o600); err != nil {
		t.Fatal(err)
	}

	t.Setenv("CHEF_STATUS_PUSH_OAUTH_TOKEN_URL", "https://auth.example/oauth/token")
	t.Setenv("CHEF_STATUS_PUSH_OAUTH_CLIENT_ID", "client-1")
	t.Setenv("CHEF_STATUS_PUSH_OAUTH_AUTH_METHOD", "client_secret")
	t.Setenv("CHEF_STATUS_PUSH_OAUTH_CLIENT_SECRET_FILE", secretPath)
	t.Setenv("CHEF_STATUS_PUSH_OAUTH_SCOPE", "status:push")
	cfg, err = LoadSnapshotPushOAuthFromEnv()
	if err != nil {
		t.Fatalf("file secret config: %v", err)
	}
	if cfg.TokenURL != "https://auth.example/oauth/token" || cfg.ClientSecret != "client-sec-123" || cfg.Scope != "status:push" {
		t.Fatalf("unexpected oauth config: %+v", cfg)
	}

	clearSnapshotOAuthEnv(t)
	t.Setenv("CHEF_STATUS_PUSH_OAUTH_TOKEN_URL", "https://auth.example/oauth/token")
	t.Setenv("CHEF_STATUS_PUSH_OAUTH_CLIENT_ID", "client-jwt")
	t.Setenv("CHEF_STATUS_PUSH_OAUTH_AUTH_METHOD", "private_key_jwt")
	t.Setenv("CHEF_STATUS_PUSH_OAUTH_PRIVATE_KEY_FILE", keyPath)
	t.Setenv("CHEF_STATUS_PUSH_OAUTH_KEY_ID", "kid-1")
	cfg, err = LoadSnapshotPushOAuthFromEnv()
	if err != nil {
		t.Fatalf("file key config: %v", err)
	}
	if len(cfg.PrivateKeyPEM) == 0 || cfg.KeyID != "kid-1" {
		t.Fatalf("unexpected jwt oauth config: %+v", cfg)
	}

	clearSnapshotOAuthEnv(t)
	t.Setenv("CHEF_STATUS_PUSH_OAUTH_TOKEN_URL", "https://auth.example/oauth/token")
	t.Setenv("CHEF_STATUS_PUSH_OAUTH_PRIVATE_KEY_PEM", keyPEM)
	cfg, err = LoadSnapshotPushOAuthFromEnv()
	if err != nil {
		t.Fatalf("inline key config: %v", err)
	}
	if string(cfg.PrivateKeyPEM) != keyPEM {
		t.Fatal("expected inline PEM preserved")
	}
}

func TestLoadSnapshotPushOAuthFromEnvErrors(t *testing.T) {
	dir := t.TempDir()
	emptyFile := filepath.Join(dir, "empty")
	if err := os.WriteFile(emptyFile, []byte("  \n"), 0o600); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name       string
		env        map[string]string
		wantSubstr string
	}{
		{
			name:       "extra_env_without_token_url",
			env:        map[string]string{"CHEF_STATUS_PUSH_OAUTH_CLIENT_ID": "client-1"},
			wantSubstr: "CHEF_STATUS_PUSH_OAUTH_TOKEN_URL is required",
		},
		{
			name: "both_inline_and_file_secret",
			env: map[string]string{
				"CHEF_STATUS_PUSH_OAUTH_TOKEN_URL":          "https://auth.example/oauth/token",
				"CHEF_STATUS_PUSH_OAUTH_CLIENT_SECRET":      "inline",
				"CHEF_STATUS_PUSH_OAUTH_CLIENT_SECRET_FILE": emptyFile,
			},
			wantSubstr: "set only one of CHEF_STATUS_PUSH_OAUTH_CLIENT_SECRET",
		},
		{
			name: "missing_secret_file",
			env: map[string]string{
				"CHEF_STATUS_PUSH_OAUTH_TOKEN_URL":          "https://auth.example/oauth/token",
				"CHEF_STATUS_PUSH_OAUTH_CLIENT_SECRET_FILE": filepath.Join(dir, "missing"),
			},
			wantSubstr: "read CHEF_STATUS_PUSH_OAUTH_CLIENT_SECRET_FILE",
		},
		{
			name: "empty_secret_file",
			env: map[string]string{
				"CHEF_STATUS_PUSH_OAUTH_TOKEN_URL":          "https://auth.example/oauth/token",
				"CHEF_STATUS_PUSH_OAUTH_CLIENT_SECRET_FILE": emptyFile,
			},
			wantSubstr: "CHEF_STATUS_PUSH_OAUTH_CLIENT_SECRET_FILE is empty",
		},
		{
			name: "both_inline_and_file_key",
			env: map[string]string{
				"CHEF_STATUS_PUSH_OAUTH_TOKEN_URL":        "https://auth.example/oauth/token",
				"CHEF_STATUS_PUSH_OAUTH_PRIVATE_KEY_PEM":  "pem-data",
				"CHEF_STATUS_PUSH_OAUTH_PRIVATE_KEY_FILE": emptyFile,
			},
			wantSubstr: "set only one of CHEF_STATUS_PUSH_OAUTH_PRIVATE_KEY_PEM",
		},
		{
			name: "missing_key_file",
			env: map[string]string{
				"CHEF_STATUS_PUSH_OAUTH_TOKEN_URL":        "https://auth.example/oauth/token",
				"CHEF_STATUS_PUSH_OAUTH_PRIVATE_KEY_FILE": filepath.Join(dir, "missing.pem"),
			},
			wantSubstr: "read CHEF_STATUS_PUSH_OAUTH_PRIVATE_KEY_FILE",
		},
		{
			name: "empty_key_file",
			env: map[string]string{
				"CHEF_STATUS_PUSH_OAUTH_TOKEN_URL":        "https://auth.example/oauth/token",
				"CHEF_STATUS_PUSH_OAUTH_PRIVATE_KEY_FILE": emptyFile,
			},
			wantSubstr: "CHEF_STATUS_PUSH_OAUTH_PRIVATE_KEY_FILE is empty",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clearSnapshotOAuthEnv(t)
			for k, v := range tc.env {
				t.Setenv(k, v)
			}
			_, err := LoadSnapshotPushOAuthFromEnv()
			if err == nil || !strings.Contains(err.Error(), tc.wantSubstr) {
				t.Fatalf("expected error containing %q, got %v", tc.wantSubstr, err)
			}
		})
	}
}

func TestBuildSnapshotPushTokenSource(t *testing.T) {
	t.Parallel()

	ts, err := BuildSnapshotPushTokenSource(nil, "1.0.0", time.Second)
	if err != nil || ts != nil {
		t.Fatalf("expected nil token source for nil config, got ts=%v err=%v", ts, err)
	}

	ts, err = BuildSnapshotPushTokenSource(&SnapshotPushOAuthConfig{
		TokenURL:     "https://auth.example/oauth/token",
		ClientID:     "client-1",
		ClientSecret: "secret-1",
	}, "", 2*time.Second)
	if err != nil || ts == nil {
		t.Fatalf("expected valid token source, got ts=%v err=%v", ts, err)
	}

	if _, err := BuildSnapshotPushTokenSource(&SnapshotPushOAuthConfig{
		TokenURL: "://bad-url",
		ClientID: "client-1",
	}, "1.2.3", time.Second); err == nil || !strings.Contains(err.Error(), "snapshot push oauth token source") {
		t.Fatalf("expected wrapped token source error, got %v", err)
	}
}
