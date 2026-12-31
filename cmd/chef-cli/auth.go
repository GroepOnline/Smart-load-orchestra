package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/spf13/pflag"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	pkgauth "github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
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
	if v := strings.TrimSpace(os.Getenv(pkgauth.EnvAuthClientID)); v != "" {
		return v
	}
	return auth.DefaultAuthClientID
}

func resolveAuthResource(flagValue string) string {
	if v := strings.TrimSpace(flagValue); v != "" {
		return v
	}
	if v := strings.TrimSpace(os.Getenv(pkgauth.EnvAuthResource)); v != "" {
		return v
	}
	return auth.DefaultAuthResource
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

func resolveCredentialFilePath(fileFlag string) string {
	if v := strings.TrimSpace(fileFlag); v != "" {
		return v
	}
	return strings.TrimSpace(os.Getenv(auth.EnvAuthCredentialFile))
}

func credentialStorePath(store auth.CredentialStore) string {
	if fs, ok := store.(interface{ Path() string }); ok {
		return fs.Path()
	}
	return ""
}

var errCredentialFileSymlinkOrNonRegular = errors.New("auth: credential file must be a regular non-symlink file")

func isOSRootSymlink(path string) bool {
	if runtime.GOOS != "darwin" {
		return false
	}
	return path == "/var" || path == "/tmp" || path == "/etc"
}

func lstatNoSymlinkPath(absPath string) (os.FileInfo, bool, error) {
	vol := filepath.VolumeName(absPath)
	rest := strings.TrimPrefix(absPath, vol)
	parts := strings.Split(rest, string(filepath.Separator))
	cur := vol + string(filepath.Separator)
	var lastInfo os.FileInfo
	for i, part := range parts {
		if part == "" {
			continue
		}
		cur = filepath.Join(cur, part)
		info, err := os.Lstat(cur) //nolint:gosec // CLI inspects user-configured credential store path
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return nil, false, nil
			}
			return nil, false, fmt.Errorf("auth: stat credential file: %w", err)
		}
		isLast := i == len(parts)-1
		if info.Mode()&os.ModeSymlink != 0 {
			if !isLast && isOSRootSymlink(cur) {
				continue
			}
			return nil, true, errCredentialFileSymlinkOrNonRegular
		}
		if !isLast {
			if !info.IsDir() {
				return nil, false, nil
			}
			continue
		}
		if !info.Mode().IsRegular() {
			return nil, true, errCredentialFileSymlinkOrNonRegular
		}
		lastInfo = info
	}
	if lastInfo == nil {
		return nil, true, errCredentialFileSymlinkOrNonRegular
	}
	return lastInfo, true, nil
}

func expectedCanonicalPath(absPath string) string {
	if runtime.GOOS != "darwin" {
		return absPath
	}
	for _, pfx := range []string{"/var", "/tmp", "/etc"} {
		if strings.HasPrefix(absPath, pfx+"/") {
			return "/private" + absPath
		}
	}
	return absPath
}

func verifyOpenedCredentialFile(absPath string, lastInfo os.FileInfo) (bool, error) {
	root, err := os.OpenRoot(filepath.Dir(absPath))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, fmt.Errorf("auth: open credential directory: %w", err)
	}
	defer func() { _ = root.Close() }()

	f, err := root.Open(filepath.Base(absPath))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return true, errCredentialFileSymlinkOrNonRegular
	}
	defer func() { _ = f.Close() }()

	fdInfo, err := f.Stat()
	if err != nil {
		return false, fmt.Errorf("auth: stat credential file descriptor: %w", err)
	}
	if !fdInfo.Mode().IsRegular() || !os.SameFile(lastInfo, fdInfo) {
		return true, errCredentialFileSymlinkOrNonRegular
	}

	resolved, err := filepath.EvalSymlinks(absPath)
	if err != nil {
		return false, fmt.Errorf("auth: resolve credential file symlinks: %w", err)
	}
	if resolved != expectedCanonicalPath(absPath) {
		return true, errCredentialFileSymlinkOrNonRegular
	}
	resolvedInfo, err := os.Stat(resolved) //nolint:gosec // CLI inspects user-configured credential store path
	if err != nil || !os.SameFile(resolvedInfo, fdInfo) {
		return true, errCredentialFileSymlinkOrNonRegular
	}
	return true, nil
}

func openExistingFileCredentialStore(filePath string) (*auth.FileCredentialStore, bool, error) {
	resolvedPath := resolveCredentialFilePath(filePath)
	store, err := auth.NewFileCredentialStore(resolvedPath)
	if err != nil {
		if resolvedPath == "" {
			return nil, false, nil
		}
		return nil, false, err
	}
	absPath, err := filepath.Abs(store.Path())
	if err != nil {
		return nil, false, fmt.Errorf("auth: resolve credential file path: %w", err)
	}
	absPath = filepath.Clean(absPath)

	lastInfo, found, err := lstatNoSymlinkPath(absPath)
	if err != nil || !found {
		return nil, found, err
	}
	found, err = verifyOpenedCredentialFile(absPath, lastInfo)
	if err != nil || !found {
		return nil, found, err
	}
	return store, true, nil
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
	issuerFlag := fs.String("issuer", "", "OAuth 2.1 issuer URL (env "+auth.EnvAuthIssuer+", default "+auth.DefaultAuthIssuer+")")
	clientIDFlag := fs.String("client-id", "", "OAuth client ID (env "+pkgauth.EnvAuthClientID+", default "+auth.DefaultAuthClientID+")")
	resourceFlag := fs.String("resource", "", "RFC 8707 resource audience (env "+pkgauth.EnvAuthResource+", default "+auth.DefaultAuthResource+")")
	scopeFlag := fs.String("scope", "", "OAuth scope string (env "+pkgauth.EnvAuthScope+")")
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
	return writeLoginOutput(stdout, *jsonOut, store.Backend(), credentialStorePath(store), creds)
}

func writeLoginOutput(stdout io.Writer, asJSON bool, backend, credPath string, creds *auth.SessionCredentials) error {
	if asJSON {
		summary := struct {
			Issuer         string    `json:"issuer"`
			ClientID       string    `json:"client_id"`
			Backend        string    `json:"backend"`
			CredentialFile string    `json:"credential_file,omitempty"`
			ExpiresAt      time.Time `json:"expires_at"`
			Scope          string    `json:"scope,omitempty"`
		}{
			Issuer:         creds.Issuer,
			ClientID:       creds.ClientID,
			Backend:        backend,
			CredentialFile: credPath,
			ExpiresAt:      creds.ExpiresAt.UTC(),
			Scope:          creds.Scope,
		}
		raw, err := json.MarshalIndent(summary, "", "  ")
		if err != nil {
			return err
		}
		return writeBody(stdout, raw)
	}
	if credPath != "" {
		_, err := fmt.Fprintf(stdout, "Logged in to %s (stored in %s at %s, expires %s)\n",
			creds.Issuer, backend, credPath, creds.ExpiresAt.UTC().Format(time.RFC3339))
		return err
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

	issuer := resolveAuthIssuer(*issuerFlag)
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
