package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"time"

	"github.com/spf13/pflag"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
)

const defaultLoginTimeout = 5 * time.Minute

var (
	errBrowserLaunchFailed = errors.New("failed to launch local browser")
	browserOpener          = openBrowserOS
	headlessCheck          = isHeadlessEnv
	deviceSleepFunc        func(context.Context, time.Duration) error
)

type loginOptions struct {
	issuer    string
	resource  string
	clientID  string
	scope     string
	device    bool
	noBrowser bool
	timeout   time.Duration
	asJSON    bool
}

type loginSummary struct {
	Status          string `json:"status"`
	Flow            string `json:"flow"`
	Issuer          string `json:"issuer"`
	Resource        string `json:"resource,omitempty"`
	ClientID        string `json:"client_id"`
	Scope           string `json:"scope,omitempty"`
	ExpiresAt       string `json:"expires_at"`
	HasRefreshToken bool   `json:"has_refresh_token"`
	SessionFile     string `json:"session_file"`
}

type logoutSummary struct {
	Status      string `json:"status"`
	Issuer      string `json:"issuer"`
	Resource    string `json:"resource,omitempty"`
	ClientID    string `json:"client_id"`
	Revoked     bool   `json:"revoked"`
	SessionFile string `json:"session_file"`
}

type authStatusReport struct {
	Source          string `json:"source"`
	Authenticated   bool   `json:"authenticated"`
	Issuer          string `json:"issuer,omitempty"`
	Resource        string `json:"resource,omitempty"`
	ClientID        string `json:"client_id,omitempty"`
	Flow            string `json:"flow,omitempty"`
	Scope           string `json:"scope,omitempty"`
	ExpiresAt       string `json:"expires_at,omitempty"`
	Expired         bool   `json:"expired,omitempty"`
	HasRefreshToken bool   `json:"has_refresh_token,omitempty"`
	SessionFile     string `json:"session_file,omitempty"`
}

func resolveInteractiveSessionKey(issuerFlag, resourceFlag, clientIDFlag string) auth.SessionKey {
	return auth.SessionKey{
		Issuer:   firstNonEmpty(issuerFlag, os.Getenv(auth.EnvAuthIssuer), auth.DefaultAuthIssuer),
		Resource: firstNonEmpty(resourceFlag, os.Getenv(auth.EnvAuthResource), auth.DefaultAuthResource),
		ClientID: firstNonEmpty(clientIDFlag, os.Getenv(auth.EnvAuthClientID), auth.DefaultAuthClientID),
	}.Normalize()
}

func bindAuthTargetFlags(fs *pflag.FlagSet) (issuer, resource, clientID *string, asJSON *bool) {
	issuer = fs.String("issuer", "", "OAuth issuer URL (env "+auth.EnvAuthIssuer+", default "+auth.DefaultAuthIssuer+")")
	resource = fs.String("resource", "", "RFC 8707 resource URI (env "+auth.EnvAuthResource+", default "+auth.DefaultAuthResource+")")
	clientID = fs.String("client-id", "", "OAuth public client ID (env "+auth.EnvAuthClientID+", default "+auth.DefaultAuthClientID+")")
	asJSON = fs.Bool("json", false, "Emit result as JSON")
	return issuer, resource, clientID, asJSON
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

func newOAuthHTTPClient() (*httpclient.Client, error) {
	hc, err := httpclient.New("cli", cliVersion())
	if err != nil {
		return nil, fmt.Errorf("init http client: %w", err)
	}
	hc.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return hc, nil
}

func loginCmd(ctx context.Context, args []string, _ io.Reader, stdout, stderr io.Writer) error {
	opts, err := parseLoginFlags(args, stderr)
	if errors.Is(err, errHelpShown) {
		return nil
	}
	if err != nil {
		return err
	}
	loginCtx, cancel := context.WithTimeout(ctx, opts.timeout)
	defer cancel()

	hc, err := newOAuthHTTPClient()
	if err != nil {
		return err
	}
	meta, err := auth.DiscoverAuthorizationServer(loginCtx, auth.DiscoveryConfig{Issuer: opts.issuer, Component: "cli", Version: cliVersion(), Client: hc})
	if err != nil {
		return err
	}
	rec, err := executeLoginFlow(loginCtx, opts, meta, hc, stderr)
	if err != nil {
		return err
	}
	store, err := auth.DefaultSessionStore()
	if err != nil {
		return err
	}
	if err := store.Save(rec); err != nil {
		return err
	}
	resetCLITokenCache()
	return writeLoginSummary(stdout, opts.asJSON, loginSummary{
		Status:          "authenticated",
		Flow:            rec.Flow,
		Issuer:          rec.Issuer,
		Resource:        rec.Resource,
		ClientID:        rec.ClientID,
		Scope:           rec.Scope,
		ExpiresAt:       rec.ExpiresAt.UTC().Format(time.RFC3339),
		HasRefreshToken: rec.RefreshToken != "",
		SessionFile:     store.Path,
	})
}

func parseLoginFlags(args []string, stderr io.Writer) (loginOptions, error) {
	fs := pflag.NewFlagSet("login", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	issuer, resource, clientID, asJSON := bindAuthTargetFlags(fs)
	scope := fs.String("scope", "", "Requested OAuth scopes (env "+auth.EnvAuthScope+")")
	device := fs.Bool("device", false, "Use RFC 8628 device authorization flow")
	noBrowser := fs.Bool("no-browser", false, "Do not open a local browser automatically")
	timeout := fs.Duration("timeout", defaultLoginTimeout, "Overall login timeout")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return loginOptions{}, errHelpShown
		}
		return loginOptions{}, err
	}
	if fs.NArg() != 0 {
		return loginOptions{}, fmt.Errorf("unexpected arguments: %v", fs.Args())
	}
	if *timeout <= 0 {
		return loginOptions{}, errors.New("--timeout must be positive")
	}
	key := resolveInteractiveSessionKey(*issuer, *resource, *clientID)
	return loginOptions{
		issuer:    key.Issuer,
		resource:  key.Resource,
		clientID:  key.ClientID,
		scope:     firstNonEmpty(*scope, os.Getenv(auth.EnvAuthScope)),
		device:    *device,
		noBrowser: *noBrowser,
		timeout:   *timeout,
		asJSON:    *asJSON,
	}, nil
}

func executeLoginFlow(ctx context.Context, opts loginOptions, meta auth.AuthorizationServerMetadata, hc *httpclient.Client, stderr io.Writer) (auth.SessionRecord, error) {
	if opts.device {
		return runDeviceLogin(ctx, opts, meta, hc, stderr)
	}
	headless := opts.noBrowser || headlessCheck()
	if headless && meta.DeviceAuthorizationEndpoint != "" {
		_, _ = fmt.Fprintln(stderr, "No interactive browser detected; falling back to device authorization flow.")
		return runDeviceLogin(ctx, opts, meta, hc, stderr)
	}
	rec, err := auth.LoginPKCE(ctx, auth.PKCELoginConfig{
		Metadata:  meta,
		ClientID:  opts.clientID,
		Resource:  opts.resource,
		Scope:     opts.scope,
		Component: "cli",
		Version:   cliVersion(),
		Client:    hc,
		OnAuthorizeURL: func(authURL string) error {
			if headless {
				_, _ = fmt.Fprintf(stderr, "Open the following URL in your browser to sign in:\n  %s\n", authURL)
				return nil
			}
			if openErr := browserOpener(authURL); openErr != nil {
				return fmt.Errorf("%w: %w", errBrowserLaunchFailed, openErr)
			}
			_, _ = fmt.Fprintf(stderr, "Opened browser for sign-in. Waiting for callback...\n")
			return nil
		},
	})
	if err != nil && errors.Is(err, errBrowserLaunchFailed) && meta.DeviceAuthorizationEndpoint != "" {
		_, _ = fmt.Fprintln(stderr, "Unable to launch browser; falling back to device authorization flow.")
		return runDeviceLogin(ctx, opts, meta, hc, stderr)
	}
	return rec, err
}

func runDeviceLogin(ctx context.Context, opts loginOptions, meta auth.AuthorizationServerMetadata, hc *httpclient.Client, stderr io.Writer) (auth.SessionRecord, error) {
	return auth.LoginDevice(ctx, auth.DeviceLoginConfig{
		Metadata:  meta,
		ClientID:  opts.clientID,
		Resource:  opts.resource,
		Scope:     opts.scope,
		Component: "cli",
		Version:   cliVersion(),
		Client:    hc,
		Sleep:     deviceSleepFunc,
		OnDevicePrompt: func(resp auth.DeviceAuthorizationResponse) error {
			_, _ = fmt.Fprintf(stderr, "To sign in, open: %s\n", resp.VerificationURI)
			_, _ = fmt.Fprintf(stderr, "Enter code: %s\n", resp.UserCode)
			if resp.VerificationURIComplete != "" {
				_, _ = fmt.Fprintf(stderr, "Or open directly: %s\n", resp.VerificationURIComplete)
			}
			_, _ = fmt.Fprintln(stderr, "Waiting for approval...")
			return nil
		},
	})
}

func writeJSONIndented(w io.Writer, v any) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

func writeLoginSummary(w io.Writer, asJSON bool, s loginSummary) error {
	if asJSON {
		return writeJSONIndented(w, s)
	}
	_, err := fmt.Fprintf(w, "Logged in (%s) to %s for %s (expires %s)\n", s.Flow, s.Issuer, s.Resource, s.ExpiresAt)
	return err
}

type authTargetFlags struct {
	key    auth.SessionKey
	asJSON bool
}

func parseAuthTargetFlags(name string, args []string, stderr io.Writer) (authTargetFlags, error) {
	fs := pflag.NewFlagSet(name, pflag.ContinueOnError)
	fs.SetOutput(stderr)
	issuer, resource, clientID, asJSON := bindAuthTargetFlags(fs)
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return authTargetFlags{}, errHelpShown
		}
		return authTargetFlags{}, err
	}
	if fs.NArg() != 0 {
		return authTargetFlags{}, fmt.Errorf("unexpected arguments: %v", fs.Args())
	}
	return authTargetFlags{
		key:    resolveInteractiveSessionKey(*issuer, *resource, *clientID),
		asJSON: *asJSON,
	}, nil
}

func logoutCmd(ctx context.Context, args []string, _ io.Reader, stdout, stderr io.Writer) error {
	target, err := parseAuthTargetFlags("logout", args, stderr)
	if errors.Is(err, errHelpShown) {
		return nil
	}
	if err != nil {
		return err
	}
	key := target.key
	store, err := auth.DefaultSessionStore()
	if err != nil {
		return err
	}
	rec, loadErr := store.Load(key)
	if errors.Is(loadErr, auth.ErrSessionNotFound) {
		resetCLITokenCache()
		return writeLogoutSummary(stdout, target.asJSON, logoutSummary{
			Status:      "not_logged_in",
			Issuer:      key.Issuer,
			Resource:    key.Resource,
			ClientID:    key.ClientID,
			SessionFile: store.Path,
		})
	}
	corrupt := errors.Is(loadErr, auth.ErrCorruptSessionFile)
	if loadErr != nil && !corrupt {
		return loadErr
	}

	revoked := !corrupt && revokeSessionBestEffort(ctx, rec, stderr)
	if corrupt {
		err = store.Delete(key)
	} else {
		err = store.DeleteIfMatch(key, rec)
	}
	if err != nil {
		return err
	}
	resetCLITokenCache()
	return writeLogoutSummary(stdout, target.asJSON, logoutSummary{
		Status:      "logged_out",
		Issuer:      key.Issuer,
		Resource:    key.Resource,
		ClientID:    key.ClientID,
		Revoked:     revoked,
		SessionFile: store.Path,
	})
}

func revokeSessionBestEffort(ctx context.Context, rec auth.SessionRecord, stderr io.Writer) bool {
	hc, err := newOAuthHTTPClient()
	if err != nil {
		return false
	}
	endpoint := strings.TrimSpace(rec.RevocationEndpoint)
	if endpoint == "" && rec.Issuer != "" {
		if meta, discErr := auth.DiscoverAuthorizationServer(ctx, auth.DiscoveryConfig{Issuer: rec.Issuer, Component: "cli", Version: cliVersion(), Client: hc}); discErr == nil {
			endpoint = strings.TrimSpace(meta.RevocationEndpoint)
		}
	}
	if endpoint == "" {
		return false
	}
	revokedAny := false
	for _, pair := range [][2]string{
		{rec.RefreshToken, "refresh_token"},
		{rec.AccessToken, "access_token"},
	} {
		tok, hint := pair[0], pair[1]
		if tok == "" {
			continue
		}
		if err := auth.RevokeToken(ctx, auth.RevokeConfig{Endpoint: endpoint, ClientID: rec.ClientID, Token: tok, TokenTypeHint: hint, Component: "cli", Version: cliVersion(), Client: hc}); err != nil {
			_, _ = fmt.Fprintf(stderr, "warning: best-effort %s revocation failed: %v\n", hint, err)
			continue
		}
		revokedAny = true
	}
	return revokedAny
}

func writeLogoutSummary(w io.Writer, asJSON bool, summary logoutSummary) error {
	if asJSON {
		return writeJSONIndented(w, summary)
	}
	if summary.Status == "not_logged_in" {
		_, err := fmt.Fprintf(w, "No cached session found for %s (%s)\n", summary.Issuer, summary.Resource)
		return err
	}
	_, err := fmt.Fprintf(w, "Logged out from %s (%s)\n", summary.Issuer, summary.Resource)
	return err
}

func authCmd(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" || args[0] == "help" {
		_, _ = fmt.Fprint(stderr, "Usage:\n  chef-cli auth status [--issuer URL] [--resource URI] [--client-id ID] [--json]\n")
		if len(args) == 0 {
			return errors.New("auth requires a subcommand (status)")
		}
		return nil
	}
	switch args[0] {
	case "status":
		return authStatusCmd(ctx, args[1:], stdin, stdout, stderr)
	default:
		return fmt.Errorf("unknown auth subcommand %q (expected status)", args[0])
	}
}

func authStatusCmd(_ context.Context, args []string, _ io.Reader, stdout, stderr io.Writer) error {
	target, err := parseAuthTargetFlags("auth status", args, stderr)
	if errors.Is(err, errHelpShown) {
		return nil
	}
	if err != nil {
		return err
	}

	report := collectAuthStatus(target.key)
	if target.asJSON {
		return writeJSONIndented(stdout, report)
	}
	return writeAuthStatusText(stdout, report)
}

func collectAuthStatus(key auth.SessionKey) authStatusReport {
	if strings.TrimSpace(os.Getenv(auth.EnvAuthTokenURL)) != "" {
		_, err := auth.NewTokenSourceFromEnv(auth.TokenSourceEnvOptions{Component: "cli", Version: cliVersion()})
		return authStatusReport{
			Source:        "oauth_m2m_env",
			Authenticated: err == nil,
			ClientID:      strings.TrimSpace(os.Getenv(auth.EnvAuthClientID)),
			Resource:      strings.TrimSpace(os.Getenv(auth.EnvAuthResource)),
			Scope:         strings.TrimSpace(os.Getenv(auth.EnvAuthScope)),
		}
	}
	if strings.TrimSpace(os.Getenv(envAuthToken)) != "" {
		return authStatusReport{Source: "static_token_env", Authenticated: true}
	}
	store, err := auth.DefaultSessionStore()
	if err != nil {
		return authStatusReport{Source: "unauthenticated", Authenticated: false}
	}
	rec, err := store.Load(key)
	if err != nil {
		return authStatusReport{
			Source:      "unauthenticated",
			Issuer:      key.Issuer,
			Resource:    key.Resource,
			ClientID:    key.ClientID,
			SessionFile: store.Path,
		}
	}
	expired := !rec.ExpiresAt.IsZero() && !time.Now().Before(rec.ExpiresAt)
	return authStatusReport{
		Source:          "cached_session",
		Authenticated:   !expired || rec.RefreshToken != "",
		Issuer:          rec.Issuer,
		Resource:        rec.Resource,
		ClientID:        rec.ClientID,
		Flow:            rec.Flow,
		Scope:           rec.Scope,
		ExpiresAt:       rec.ExpiresAt.UTC().Format(time.RFC3339),
		Expired:         expired,
		HasRefreshToken: rec.RefreshToken != "",
		SessionFile:     store.Path,
	}
}

func writeAuthStatusText(w io.Writer, r authStatusReport) error {
	fields := [][2]string{
		{"source", r.Source},
		{"authenticated", fmt.Sprintf("%t", r.Authenticated)},
		{"issuer", r.Issuer},
		{"resource", r.Resource},
		{"client_id", r.ClientID},
		{"flow", r.Flow},
		{"scope", r.Scope},
		{"expires_at", r.ExpiresAt},
	}
	if r.ExpiresAt != "" {
		fields = append(fields,
			[2]string{"expired", fmt.Sprintf("%t", r.Expired)},
			[2]string{"has_refresh_token", fmt.Sprintf("%t", r.HasRefreshToken)},
		)
	}
	fields = append(fields, [2]string{"session_file", r.SessionFile})
	for _, f := range fields {
		if f[1] == "" {
			continue
		}
		if _, err := fmt.Fprintf(w, "%s: %s\n", f[0], f[1]); err != nil {
			return err
		}
	}
	return nil
}

func openBrowserOS(rawURL string) error {
	switch runtime.GOOS {
	case "darwin":
		return exec.Command("open", rawURL).Start()
	case "windows":
		return exec.Command("rundll32", "url.dll,FileProtocolHandler", rawURL).Start()
	default:
		return exec.Command("xdg-open", rawURL).Start()
	}
}

func isHeadlessEnv() bool {
	noDisplay := os.Getenv("DISPLAY") == "" && os.Getenv("WAYLAND_DISPLAY") == ""
	if !noDisplay {
		return false
	}
	return runtime.GOOS == "linux" || os.Getenv("SSH_CONNECTION") != "" || os.Getenv("SSH_TTY") != ""
}
