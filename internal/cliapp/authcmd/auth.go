package authcmd

import (
	"context"
	"crypto"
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
	"github.com/GroepOnline/Smart-load-orchestra/internal/cli/cluster"
	pkgauth "github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
)

const defaultInteractiveLoginTimeout = 5 * time.Minute

var (
	openBrowserFunc       = openSystemBrowser
	credentialStoreOpener = auth.OpenCredentialStore
)

func resolveAuthIssuer(flagValue string) string {
	return cluster.ResolveAuthIssuer(flagValue, "")
}

func resolveAuthScope(flagValue string) string {
	if v := strings.TrimSpace(flagValue); v != "" {
		return v
	}
	return strings.TrimSpace(os.Getenv(pkgauth.EnvAuthScope))
}

func resolveCredentialStoreMode(modeFlag string) string {
	if v := strings.TrimSpace(modeFlag); v != "" {
		return strings.ToLower(v)
	}
	if v := strings.TrimSpace(os.Getenv(auth.EnvAuthCredentialStore)); v != "" {
		return strings.ToLower(v)
	}
	return auth.CredentialStoreModeAuto
}

func credentialStorePath(store auth.CredentialStore) string {
	if fs, ok := store.(interface{ Path() string }); ok {
		return fs.Path()
	}
	return ""
}

func openExistingFileCredentialStore(filePath string) (*auth.FileCredentialStore, bool, error) {
	return auth.OpenExistingFileCredentialStore(filePath)
}

// loadSessionWithAutoFileFallback opens the configured credential store and loads
// the session for issuer. In "auto" mode without explicit file fallback, if the
// OS keychain is unavailable, it auto-detects an existing regular non-symlink
// credential file on disk without ever creating one.
func loadSessionWithAutoFileFallback(
	ctx context.Context,
	issuer, mode, filePath string,
	allowFileFallback bool,
) (auth.CredentialStore, *auth.SessionCredentials, error) {
	isAuto := resolveCredentialStoreMode(mode) == auth.CredentialStoreModeAuto
	store, err := credentialStoreOpener(auth.CredentialStoreOptions{
		Mode:              mode,
		AllowFileFallback: allowFileFallback,
		FilePath:          filePath,
	})
	if err != nil {
		if isAuto && !allowFileFallback && errors.Is(err, auth.ErrKeychainUnavailable) {
			fileStore, found, fileErr := openExistingFileCredentialStore(filePath)
			if fileErr != nil {
				return nil, nil, fileErr
			}
			if found {
				store = fileStore
				err = nil
			}
		}
		if err != nil {
			return nil, nil, err
		}
	}
	creds, loadErr := store.Load(ctx, issuer)
	if loadErr != nil && isAuto && errors.Is(loadErr, auth.ErrKeychainUnavailable) {
		fileStore, found, fileErr := openExistingFileCredentialStore(filePath)
		if fileErr != nil {
			return nil, nil, fileErr
		}
		if found {
			store = fileStore
			creds, loadErr = store.Load(ctx, issuer)
		}
	}
	return store, creds, loadErr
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
	endpointFlag := fs.String("endpoint", "", "control plane base URL for RFC 9728 OAuth discovery and context profile")
	telemetryFlag := fs.String("telemetry-endpoint", "", "optional telemetry plane base URL to save in the context profile")
	contextFlag := fs.String("context", "", "named cluster context to create/update and activate")
	issuerFlag := fs.String("issuer", "", "OAuth 2.1 issuer URL (env "+auth.EnvAuthIssuer+", default "+auth.DefaultAuthIssuer+")")
	clientIDFlag := fs.String("client-id", "", "OAuth client ID (env "+pkgauth.EnvAuthClientID+", default "+auth.DefaultAuthClientID+")")
	resourceFlag := fs.String("resource", "", "RFC 8707 resource audience (env "+pkgauth.EnvAuthResource+", default "+auth.DefaultAuthResource+")")
	scopeFlag := fs.String("scope", "", "OAuth scope string (env "+pkgauth.EnvAuthScope+")")
	deviceFlow := fs.Bool("device", false, "use OAuth 2.0 Device Authorization Grant instead of browser PKCE")
	noBrowser := fs.Bool("no-browser", false, "print the authorization URL without opening a browser")
	storeMode := fs.String("credential-store", "", "credential store backend: auto, keychain, or file (env "+auth.EnvAuthCredentialStore+")")
	allowFileStore := fs.Bool("allow-file-store", false, "explicitly allow 0600 file fallback on headless hosts without an OS keychain")
	credFile := fs.String("credential-file", "", "override file path when using the file credential store (env "+auth.EnvAuthCredentialFile+")")
	dpopKeyFile := fs.String("dpop-key-file", "", "PEM file containing an ES256 or Ed25519 private key for DPoP binding (env "+pkgauth.EnvAuthDPoPKeyFile+")")
	noDPoP := fs.Bool("no-dpop", false, "disable DPoP proof-of-possession binding for legacy Bearer-only issuers")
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

	target, err := cluster.PrepareLoginTarget(ctx, cluster.LoginTargetInput{
		Endpoint:          *endpointFlag,
		TelemetryEndpoint: *telemetryFlag,
		ContextName:       *contextFlag,
		Issuer:            *issuerFlag,
		Resource:          *resourceFlag,
		ClientID:          *clientIDFlag,
		Version:           cliVersion(),
	})
	if err != nil {
		return err
	}

	dpopSigner, dpopKeySource, err := auth.ResolveLoginDPoPSigner(*dpopKeyFile, *noDPoP)
	if err != nil {
		return err
	}

	store, err := openCredentialStoreForCLI(*storeMode, *credFile, *allowFileStore)
	if err != nil {
		return err
	}

	oauthCfg := buildInteractiveOAuthConfig(target, resolveAuthScope(*scopeFlag), dpopSigner, dpopKeySource, *noBrowser, stderr)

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
	if err := store.Save(ctx, target.Issuer, creds); err != nil {
		return fmt.Errorf("save credentials to %s store: %w", store.Backend(), err)
	}
	savedCtx := ""
	if target.ControlEndpoint != "" {
		savedCtx, err = cluster.SaveLoginContext(target.ContextName, cluster.ContextProfile{
			ControlEndpoint:   target.ControlEndpoint,
			TelemetryEndpoint: target.TelemetryEndpoint,
			Issuer:            target.Issuer,
			Resource:          target.Resource,
			ClientID:          target.ClientID,
		})
		if err != nil {
			return fmt.Errorf("save cluster context: %w", err)
		}
	}
	resetCLITokenCache()
	return cluster.WriteLoginOutput(stdout, *jsonOut, store.Backend(), credentialStorePath(store), savedCtx, target.ControlEndpoint, creds)
}

func buildInteractiveOAuthConfig(
	target *cluster.LoginTarget,
	scope string,
	dpopSigner crypto.Signer,
	dpopKeySource string,
	noBrowser bool,
	stderr io.Writer,
) auth.InteractiveOAuthConfig {
	return auth.InteractiveOAuthConfig{
		Issuer:        target.Issuer,
		ClientID:      target.ClientID,
		Resource:      target.Resource,
		Scope:         scope,
		Component:     "cli",
		Version:       cliVersion(),
		DPoPSigner:    dpopSigner,
		DPoPKeySource: dpopKeySource,
		OnAuthURL: func(authURL string) error {
			_, _ = fmt.Fprintf(stderr, "Open this URL in your browser to authenticate:\n  %s\n", authURL)
			if !noBrowser {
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
}

func logoutCmd(ctx context.Context, args []string, _ io.Reader, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet("logout", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	contextFlag := fs.String("context", "", "named cluster context to resolve issuer from (env "+cluster.EnvContext+")")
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

	issuer := cluster.ResolveAuthIssuer(*issuerFlag, *contextFlag)
	store, creds, loadErr := loadSessionWithAutoFileFallback(ctx, issuer, *storeMode, *credFile, *allowFileStore)
	if loadErr != nil && (store == nil || errors.Is(loadErr, auth.ErrKeychainUnavailable)) {
		if errors.Is(loadErr, auth.ErrKeychainUnavailable) {
			return fmt.Errorf("%w (on headless hosts, pass --allow-file-store or set %s=%s)", loadErr, auth.EnvAuthCredentialStore, auth.CredentialStoreModeFile)
		}
		return loadErr
	}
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
	_, err := fmt.Fprintf(stdout, "Logged out of %s (cleared %s).\n", issuer, store.Backend())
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
	cmd := exec.CommandContext(context.Background(), name, args...) //nolint:gosec // CLI launches operator-requested subprocess
	if err := cmd.Start(); err != nil {
		return err
	}
	go func() { _ = cmd.Wait() }()
	return nil
}
