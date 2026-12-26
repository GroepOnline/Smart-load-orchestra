package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"time"

	"github.com/spf13/pflag"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
)

const defaultInteractiveLoginTimeout = 5 * time.Minute

var (
	openBrowserFunc       = openSystemBrowser
	credentialStoreOpener = auth.OpenCredentialStore
)

func resolveAuthIssuer(flagValue string) string {
	if v := strings.TrimSpace(flagValue); v != "" {
		return strings.TrimRight(v, "/")
	}
	if v := strings.TrimSpace(os.Getenv(auth.EnvAuthIssuer)); v != "" {
		return strings.TrimRight(v, "/")
	}
	return auth.DefaultAuthIssuer
}

func resolveAuthClientID(flagValue string) string {
	if v := strings.TrimSpace(flagValue); v != "" {
		return v
	}
	if v := strings.TrimSpace(os.Getenv(auth.EnvAuthClientID)); v != "" {
		return v
	}
	return auth.DefaultAuthClientID
}

func resolveAuthResource(flagValue string) string {
	if v := strings.TrimSpace(flagValue); v != "" {
		return v
	}
	if v := strings.TrimSpace(os.Getenv(auth.EnvAuthResource)); v != "" {
		return v
	}
	return auth.DefaultAuthResource
}

func resolveAuthScope(flagValue string) string {
	if v := strings.TrimSpace(flagValue); v != "" {
		return v
	}
	return strings.TrimSpace(os.Getenv(auth.EnvAuthScope))
}

func openCredentialStoreForCLI(mode, filePath string, allowFileFallback bool) (auth.CredentialStore, error) {
	store, err := credentialStoreOpener(auth.CredentialStoreOptions{
		Mode:              mode,
		AllowFileFallback: allowFileFallback,
		FilePath:          filePath,
	})
	if err != nil {
		if errors.Is(err, auth.ErrKeychainUnavailable) {
			return nil, fmt.Errorf("%w (on headless hosts, pass --allow-file-store or set %s=%s)", err, auth.EnvAuthCredentialStore, auth.CredentialStoreModeFile)
		}
		return nil, err
	}
	return store, nil
}

func loginCmd(ctx context.Context, args []string, _ io.Reader, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet("login", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	issuerFlag := fs.String("issuer", "", "OAuth 2.1 issuer URL (env "+auth.EnvAuthIssuer+", default "+auth.DefaultAuthIssuer+")")
	clientIDFlag := fs.String("client-id", "", "OAuth client ID (env "+auth.EnvAuthClientID+", default "+auth.DefaultAuthClientID+")")
	resourceFlag := fs.String("resource", "", "RFC 8707 resource audience (env "+auth.EnvAuthResource+", default "+auth.DefaultAuthResource+")")
	scopeFlag := fs.String("scope", "", "OAuth scope string (env "+auth.EnvAuthScope+")")
	deviceFlow := fs.Bool("device", false, "use OAuth 2.0 Device Authorization Grant instead of browser PKCE")
	noBrowser := fs.Bool("no-browser", false, "print the authorization URL without opening a browser")
	storeMode := fs.String("credential-store", "", "credential store backend: auto, keychain, or file (env "+auth.EnvAuthCredentialStore+")")
	allowFileStore := fs.Bool("allow-file-store", false, "explicitly allow 0600 file fallback on headless hosts without an OS keychain")
	credFile := fs.String("credential-file", "", "override file path when using the file credential store (env "+auth.EnvAuthCredentialFile+")")
	jsonOut := fs.Bool("json", false, "emit login metadata as JSON (never prints tokens)")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("login does not accept positional arguments: %v", fs.Args())
	}

	store, err := openCredentialStoreForCLI(*storeMode, *credFile, *allowFileStore)
	if err != nil {
		return err
	}

	issuer := resolveAuthIssuer(*issuerFlag)
	oauthCfg := auth.InteractiveOAuthConfig{
		Issuer:    issuer,
		ClientID:  resolveAuthClientID(*clientIDFlag),
		Resource:  resolveAuthResource(*resourceFlag),
		Scope:     resolveAuthScope(*scopeFlag),
		Component: "cli",
		Version:   cliVersion(),
		OnAuthURL: func(authURL string) error {
			_, _ = fmt.Fprintf(stderr, "Open this URL in your browser to authenticate:\n  %s\n", authURL)
			if !*noBrowser {
				if openErr := openBrowserFunc(authURL); openErr != nil {
					_, _ = fmt.Fprintf(stderr, "Could not open browser automatically (%v); open the URL manually.\n", openErr)
				}
			}
			return nil
		},
		OnDevicePrompt: func(prompt auth.DevicePrompt) error {
			_, _ = fmt.Fprintf(stderr, "To sign in, visit:\n  %s\nEnter user code:\n  %s\n", prompt.VerificationURI, prompt.UserCode)
			if prompt.VerificationURIComplete != "" {
				_, _ = fmt.Fprintf(stderr, "Or open directly:\n  %s\n", prompt.VerificationURIComplete)
			}
			return nil
		},
	}

	loginCtx, cancel := context.WithTimeout(ctx, defaultInteractiveLoginTimeout)
	defer cancel()

	var creds *auth.SessionCredentials
	if *deviceFlow {
		creds, err = auth.LoginDevice(loginCtx, oauthCfg)
	} else {
		creds, err = auth.LoginPKCE(loginCtx, oauthCfg)
	}
	if err != nil {
		return err
	}
	if err := store.Save(ctx, issuer, creds); err != nil {
		return fmt.Errorf("save credentials to %s store: %w", store.Backend(), err)
	}
	resetCLITokenCache()
	return writeLoginOutput(stdout, *jsonOut, store.Backend(), creds)
}

func writeLoginOutput(stdout io.Writer, asJSON bool, backend string, creds *auth.SessionCredentials) error {
	if asJSON {
		summary := struct {
			Issuer    string    `json:"issuer"`
			ClientID  string    `json:"client_id"`
			Backend   string    `json:"backend"`
			ExpiresAt time.Time `json:"expires_at"`
			Scope     string    `json:"scope,omitempty"`
		}{
			Issuer:    creds.Issuer,
			ClientID:  creds.ClientID,
			Backend:   backend,
			ExpiresAt: creds.ExpiresAt.UTC(),
			Scope:     creds.Scope,
		}
		raw, err := json.MarshalIndent(summary, "", "  ")
		if err != nil {
			return err
		}
		return writeBody(stdout, raw)
	}
	_, err := fmt.Fprintf(stdout, "Logged in to %s (stored in %s, expires %s)\n",
		creds.Issuer, backend, creds.ExpiresAt.UTC().Format(time.RFC3339))
	return err
}

func logoutCmd(ctx context.Context, args []string, _ io.Reader, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet("logout", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	issuerFlag := fs.String("issuer", "", "OAuth 2.1 issuer URL (env "+auth.EnvAuthIssuer+", default "+auth.DefaultAuthIssuer+")")
	storeMode := fs.String("credential-store", "", "credential store backend: auto, keychain, or file (env "+auth.EnvAuthCredentialStore+")")
	allowFileStore := fs.Bool("allow-file-store", false, "explicitly allow 0600 file fallback on headless hosts without an OS keychain")
	credFile := fs.String("credential-file", "", "override file path when using the file credential store (env "+auth.EnvAuthCredentialFile+")")
	localOnly := fs.Bool("local-only", false, "delete local credentials without calling /oauth/revoke")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("logout does not accept positional arguments: %v", fs.Args())
	}

	store, err := openCredentialStoreForCLI(*storeMode, *credFile, *allowFileStore)
	if err != nil {
		return err
	}
	issuer := resolveAuthIssuer(*issuerFlag)
	creds, loadErr := store.Load(ctx, issuer)
	if errors.Is(loadErr, auth.ErrCredentialsNotFound) {
		_, err := fmt.Fprintf(stdout, "No active session found for %s in %s.\n", issuer, store.Backend())
		return err
	}
	if loadErr != nil {
		return fmt.Errorf("load credentials from %s store: %w", store.Backend(), loadErr)
	}

	var revokeErr error
	if !*localOnly {
		revokeErr = auth.RevokeSession(ctx, auth.InteractiveOAuthConfig{
			Issuer:    creds.Issuer,
			ClientID:  creds.ClientID,
			Component: "cli",
			Version:   cliVersion(),
		}, creds)
	}

	delErr := store.Delete(ctx, issuer)
	resetCLITokenCache()
	if delErr != nil && !errors.Is(delErr, auth.ErrCredentialsNotFound) {
		return fmt.Errorf("delete credentials from %s store: %w", store.Backend(), delErr)
	}
	if revokeErr != nil {
		return fmt.Errorf("local credentials removed from %s, but token revocation failed: %w", store.Backend(), revokeErr)
	}
	_, err = fmt.Fprintf(stdout, "Logged out of %s (cleared %s).\n", issuer, store.Backend())
	return err
}

func openSystemBrowser(targetURL string) error {
	var name string
	var args []string
	switch runtime.GOOS {
	case "darwin":
		name = "open"
		args = []string{targetURL}
	case "windows":
		name = "rundll32"
		args = []string{"url.dll,FileProtocolHandler", targetURL}
	default:
		name = "xdg-open"
		args = []string{targetURL}
	}
	cmd := exec.Command(name, args...)
	if err := cmd.Start(); err != nil {
		return err
	}
	go func() { _ = cmd.Wait() }()
	return nil
}
