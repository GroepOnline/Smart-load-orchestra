package authcmd

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	pkgauth "github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
)

func TestAuthStatusModesAndRedaction(t *testing.T) {
	t.Run("help and missing subcommand", func(t *testing.T) {
		var out, errBuf bytes.Buffer
		if err := run([]string{"auth"}, strings.NewReader(""), &out, &errBuf); err == nil {
			t.Fatal("expected error for missing auth subcommand")
		}
		if out.Len() != 0 {
			t.Fatalf("expected missing subcommand stdout to be empty, got %q", out.String())
		}
		if !strings.Contains(errBuf.String(), "auth status") {
			t.Fatalf("expected missing subcommand usage on stderr, got %q", errBuf.String())
		}

		for _, flag := range []string{"--help", "-h", "help"} {
			out.Reset()
			errBuf.Reset()
			if err := run([]string{"auth", flag}, strings.NewReader(""), &out, &errBuf); err != nil {
				t.Fatalf("auth %s: %v", flag, err)
			}
			if !strings.Contains(out.String(), "auth status") {
				t.Fatalf("auth %s: expected usage on stdout, got %q", flag, out.String())
			}
			if errBuf.Len() != 0 {
				t.Fatalf("auth %s: expected empty stderr, got %q", flag, errBuf.String())
			}
		}

		if err := run([]string{"auth", "unknown"}, strings.NewReader(""), &out, &errBuf); err == nil {
			t.Fatal("expected error for unknown auth subcommand")
		}
	})

	t.Run("static token env", func(t *testing.T) {
		isolateAuthEnv(t)
		t.Setenv(envAuthToken, "super-secret-static-bearer")
		var out, errBuf bytes.Buffer
		if err := run([]string{"auth", "status", "--json"}, strings.NewReader(""), &out, &errBuf); err != nil {
			t.Fatalf("auth status: %v", err)
		}
		if strings.Contains(out.String(), "super-secret-static-bearer") {
			t.Fatal("auth status leaked static token")
		}
		var rep authStatusReport
		if err := json.Unmarshal(out.Bytes(), &rep); err != nil {
			t.Fatalf("decode json: %v", err)
		}
		if rep.Source != "static_token_env" || !rep.Authenticated {
			t.Fatalf("unexpected report: %+v", rep)
		}
	})

	t.Run("cached session in file store", func(t *testing.T) {
		isolateAuthEnv(t)
		credPath := filepath.Join(t.TempDir(), "creds.json")
		store, err := auth.OpenCredentialStore(auth.CredentialStoreOptions{
			Mode:              auth.CredentialStoreModeFile,
			AllowFileFallback: true,
			FilePath:          credPath,
		})
		if err != nil {
			t.Fatalf("open store: %v", err)
		}
		issuer := "https://auth.example.test"
		if err := store.Save(t.Context(), issuer, &auth.SessionCredentials{
			Issuer:       issuer,
			ClientID:     "chef-cli",
			AccessToken:  "secret-access-token-value",
			RefreshToken: "secret-refresh-token-value",
			ExpiresAt:    time.Now().Add(time.Hour).UTC(),
			Scope:        "control:read",
		}); err != nil {
			t.Fatalf("save creds: %v", err)
		}
		var out, errBuf bytes.Buffer
		args := []string{
			"auth", "status",
			"--issuer", issuer,
			"--credential-store", auth.CredentialStoreModeFile,
			"--allow-file-store",
			"--credential-file", credPath,
		}
		if err := run(args, strings.NewReader(""), &out, &errBuf); err != nil {
			t.Fatalf("auth status: %v", err)
		}
		text := out.String()
		if strings.Contains(text, "secret-access-token-value") || strings.Contains(text, "secret-refresh-token-value") {
			t.Fatal("auth status leaked session tokens")
		}
		if !strings.Contains(text, "source: cached_session") || !strings.Contains(text, "authenticated: true") {
			t.Fatalf("unexpected status text:\n%s", text)
		}
	})

	t.Run("cached session with zero expires_at omits bogus timestamp", func(t *testing.T) {
		isolateAuthEnv(t)
		credPath := filepath.Join(t.TempDir(), "creds-no-expiry.json")
		store, err := auth.OpenCredentialStore(auth.CredentialStoreOptions{
			Mode:              auth.CredentialStoreModeFile,
			AllowFileFallback: true,
			FilePath:          credPath,
		})
		if err != nil {
			t.Fatalf("open store: %v", err)
		}
		issuer := "https://auth.example.test"
		if err := store.Save(t.Context(), issuer, &auth.SessionCredentials{
			Issuer:      issuer,
			ClientID:    "chef-cli",
			AccessToken: "secret-no-expiry-token",
		}); err != nil {
			t.Fatalf("save creds: %v", err)
		}
		baseArgs := []string{
			"auth", "status",
			"--issuer", issuer,
			"--credential-store", auth.CredentialStoreModeFile,
			"--allow-file-store",
			"--credential-file", credPath,
		}
		var jsonOut, textOut, errBuf bytes.Buffer
		if err := run(append(baseArgs, "--json"), strings.NewReader(""), &jsonOut, &errBuf); err != nil {
			t.Fatalf("auth status --json: %v", err)
		}
		if err := run(baseArgs, strings.NewReader(""), &textOut, &errBuf); err != nil {
			t.Fatalf("auth status text: %v", err)
		}
		if strings.Contains(jsonOut.String(), "expires_at") || strings.Contains(jsonOut.String(), "0001-01-01") {
			t.Fatalf("json output must omit zero expires_at, got:\n%s", jsonOut.String())
		}
		var rep authStatusReport
		if err := json.Unmarshal(jsonOut.Bytes(), &rep); err != nil {
			t.Fatalf("decode json: %v", err)
		}
		if rep.Source != "cached_session" || !rep.Authenticated || rep.ExpiresAt != "" {
			t.Fatalf("unexpected report: %+v", rep)
		}
		if strings.Contains(textOut.String(), "expires_at:") || strings.Contains(textOut.String(), "0001-01-01") {
			t.Fatalf("text output must omit zero expires_at, got:\n%s", textOut.String())
		}
	})
}

func TestAuthStatusErrorsAndHints(t *testing.T) {
	t.Run("invalid M2M env config", func(t *testing.T) {
		isolateAuthEnv(t)
		t.Setenv(pkgauth.EnvAuthTokenURL, "https://auth.example.test/oauth/token")
		t.Setenv(pkgauth.EnvAuthClientSecret, "top-secret-client-secret")

		var jsonOut, textOut, errBuf bytes.Buffer
		if err := run([]string{"auth", "status", "--json"}, strings.NewReader(""), &jsonOut, &errBuf); err != nil {
			t.Fatalf("auth status --json: %v", err)
		}
		if err := run([]string{"auth", "status"}, strings.NewReader(""), &textOut, &errBuf); err != nil {
			t.Fatalf("auth status text: %v", err)
		}
		for _, out := range []string{jsonOut.String(), textOut.String()} {
			if strings.Contains(out, "top-secret-client-secret") {
				t.Fatalf("auth status leaked client secret: %s", out)
			}
		}
		var rep authStatusReport
		if err := json.Unmarshal(jsonOut.Bytes(), &rep); err != nil {
			t.Fatalf("decode json: %v", err)
		}
		if rep.Source != "oauth_m2m_env" || rep.Authenticated || rep.Error == "" || rep.Hint == "" {
			t.Fatalf("expected error and hint for invalid M2M config, got: %+v", rep)
		}
		if !strings.Contains(textOut.String(), "error: ") || !strings.Contains(textOut.String(), "hint: ") {
			t.Fatalf("expected text output to include error and hint:\n%s", textOut.String())
		}
	})

	t.Run("failing credential helper config", func(t *testing.T) {
		isolateAuthEnv(t)
		t.Setenv(auth.EnvAuthCredentialHelper, "relative/helper-bin")

		var jsonOut, textOut, errBuf bytes.Buffer
		if err := run([]string{"auth", "status", "--json"}, strings.NewReader(""), &jsonOut, &errBuf); err != nil {
			t.Fatalf("auth status --json: %v", err)
		}
		if err := run([]string{"auth", "status"}, strings.NewReader(""), &textOut, &errBuf); err != nil {
			t.Fatalf("auth status text: %v", err)
		}
		var rep authStatusReport
		if err := json.Unmarshal(jsonOut.Bytes(), &rep); err != nil {
			t.Fatalf("decode json: %v", err)
		}
		if rep.Source != "credential_helper" || rep.Authenticated || rep.Error == "" || rep.Hint == "" {
			t.Fatalf("expected error and hint for bad helper, got: %+v", rep)
		}
		if !strings.Contains(textOut.String(), "error: ") || !strings.Contains(textOut.String(), "hint: ") {
			t.Fatalf("expected text output to include error and hint:\n%s", textOut.String())
		}
	})

	t.Run("invalid credential store mode", func(t *testing.T) {
		isolateAuthEnv(t)
		var jsonOut, textOut, errBuf bytes.Buffer
		if err := run([]string{"auth", "status", "--credential-store", "invalid-mode", "--json"}, strings.NewReader(""), &jsonOut, &errBuf); err != nil {
			t.Fatalf("auth status --json: %v", err)
		}
		if err := run([]string{"auth", "status", "--credential-store", "invalid-mode"}, strings.NewReader(""), &textOut, &errBuf); err != nil {
			t.Fatalf("auth status text: %v", err)
		}
		var rep authStatusReport
		if err := json.Unmarshal(jsonOut.Bytes(), &rep); err != nil {
			t.Fatalf("decode json: %v", err)
		}
		if rep.Source != "unauthenticated" || rep.Authenticated || !strings.Contains(rep.Error, "unsupported credential store mode") || !strings.Contains(rep.Hint, "auto, keychain, or file") {
			t.Fatalf("unexpected report for invalid store mode: %+v", rep)
		}
		if !strings.Contains(textOut.String(), "error: ") || !strings.Contains(textOut.String(), "hint: ") {
			t.Fatalf("expected text output to include error and hint:\n%s", textOut.String())
		}
	})

	t.Run("unavailable keychain in auto mode with no file", func(t *testing.T) {
		isolateAuthEnv(t)
		missingFile := filepath.Join(t.TempDir(), "missing.json")
		t.Setenv(auth.EnvAuthCredentialFile, missingFile)

		origOpener := credentialStoreOpener
		t.Cleanup(func() { credentialStoreOpener = origOpener })
		credentialStoreOpener = func(auth.CredentialStoreOptions) (auth.CredentialStore, error) {
			return nil, auth.ErrKeychainUnavailable
		}

		var jsonOut, textOut, errBuf bytes.Buffer
		if err := run([]string{"auth", "status", "--json"}, strings.NewReader(""), &jsonOut, &errBuf); err != nil {
			t.Fatalf("auth status --json: %v", err)
		}
		if err := run([]string{"auth", "status"}, strings.NewReader(""), &textOut, &errBuf); err != nil {
			t.Fatalf("auth status text: %v", err)
		}
		var rep authStatusReport
		if err := json.Unmarshal(jsonOut.Bytes(), &rep); err != nil {
			t.Fatalf("decode json: %v", err)
		}
		if rep.Source != "unauthenticated" || rep.Authenticated || rep.Error == "" {
			t.Fatalf("unexpected report: %+v", rep)
		}
		if !strings.Contains(rep.Hint, "--allow-file-store") || !strings.Contains(rep.Hint, auth.EnvAuthCredentialStore+"="+auth.CredentialStoreModeFile) {
			t.Fatalf("hint = %q; want --allow-file-store and CHEF_AUTH_CREDENTIAL_STORE=file", rep.Hint)
		}
		if !strings.Contains(textOut.String(), "source: unauthenticated") || !strings.Contains(textOut.String(), "hint: ") {
			t.Fatalf("unexpected text output:\n%s", textOut.String())
		}
		if _, statErr := os.Stat(missingFile); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("auth status must not create credential file, stat err = %v", statErr)
		}
	})

	t.Run("symlinked credential file", func(t *testing.T) {
		isolateAuthEnv(t)
		dir := t.TempDir()
		realFile := filepath.Join(dir, "real.json")
		if err := os.WriteFile(realFile, []byte(`{"version":1,"sessions":{}}`), 0o600); err != nil {
			t.Fatal(err)
		}
		linkPath := filepath.Join(dir, "link.json")
		if err := os.Symlink(realFile, linkPath); err != nil {
			t.Skip("symlinks not supported:", err)
		}

		origOpener := credentialStoreOpener
		t.Cleanup(func() { credentialStoreOpener = origOpener })
		credentialStoreOpener = func(opts auth.CredentialStoreOptions) (auth.CredentialStore, error) {
			if resolveCredentialStoreMode(opts.Mode) == auth.CredentialStoreModeFile {
				return auth.NewFileCredentialStore(opts.FilePath)
			}
			return nil, auth.ErrKeychainUnavailable
		}

		for _, mode := range []string{auth.CredentialStoreModeFile, auth.CredentialStoreModeAuto} {
			var jsonOut, errBuf bytes.Buffer
			args := []string{"auth", "status", "--credential-store", mode, "--credential-file", linkPath, "--json"}
			if err := run(args, strings.NewReader(""), &jsonOut, &errBuf); err != nil {
				t.Fatalf("mode %s auth status: %v", mode, err)
			}
			var rep authStatusReport
			if err := json.Unmarshal(jsonOut.Bytes(), &rep); err != nil {
				t.Fatalf("mode %s decode json: %v", mode, err)
			}
			if rep.Source != "unauthenticated" || rep.Authenticated || rep.Backend != "file" || !strings.Contains(rep.Error, "non-symlink") || rep.Hint == "" {
				t.Fatalf("mode %s unexpected symlink report: %+v", mode, rep)
			}
		}
	})

	t.Run("malformed JSON credential file", func(t *testing.T) {
		isolateAuthEnv(t)
		badFile := filepath.Join(t.TempDir(), "bad.json")
		if err := os.WriteFile(badFile, []byte(`{"access_token":"raw-secret-in-corrupt-file"`), 0o600); err != nil {
			t.Fatal(err)
		}

		origOpener := credentialStoreOpener
		t.Cleanup(func() { credentialStoreOpener = origOpener })
		credentialStoreOpener = func(opts auth.CredentialStoreOptions) (auth.CredentialStore, error) {
			if resolveCredentialStoreMode(opts.Mode) == auth.CredentialStoreModeFile {
				return auth.NewFileCredentialStore(opts.FilePath)
			}
			return nil, auth.ErrKeychainUnavailable
		}

		for _, mode := range []string{auth.CredentialStoreModeFile, auth.CredentialStoreModeAuto} {
			var jsonOut, textOut, errBuf bytes.Buffer
			args := []string{"auth", "status", "--credential-store", mode, "--credential-file", badFile}
			if err := run(append(args, "--json"), strings.NewReader(""), &jsonOut, &errBuf); err != nil {
				t.Fatalf("mode %s auth status --json: %v", mode, err)
			}
			if err := run(args, strings.NewReader(""), &textOut, &errBuf); err != nil {
				t.Fatalf("mode %s auth status text: %v", mode, err)
			}
			for _, out := range []string{jsonOut.String(), textOut.String()} {
				if strings.Contains(out, "raw-secret-in-corrupt-file") {
					t.Fatalf("mode %s leaked raw credential file contents: %s", mode, out)
				}
			}
			var rep authStatusReport
			if err := json.Unmarshal(jsonOut.Bytes(), &rep); err != nil {
				t.Fatalf("mode %s decode json: %v", mode, err)
			}
			if rep.Source != "unauthenticated" || rep.Authenticated || rep.Backend != "file" || !strings.Contains(rep.Error, "malformed") || rep.Hint == "" {
				t.Fatalf("mode %s unexpected malformed report: %+v", mode, rep)
			}
		}
	})
}
