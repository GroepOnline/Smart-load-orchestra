package authcmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"io"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/spf13/pflag"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/cli/cluster"
	pkgauth "github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
)

type cliTokenCacheKey struct {
	kind                                                                                         string
	tokenURL, clientID, secret, secretFile, keyFile, keyID, dpopKeyFile, method, resource, scope string
	helper, endpoint, issuer, storeMode, storeFile, storeBackend                                 string
}

var (
	cliTokenMu    sync.Mutex
	cliTokenKey   cliTokenCacheKey
	cliTokenCache pkgauth.TokenSource
)

func resetCLITokenCache() {
	cliTokenMu.Lock()
	cliTokenKey = cliTokenCacheKey{}
	cliTokenCache = nil
	cliTokenMu.Unlock()
}

// cliTokenSource resolves credentials in strict precedence order:
//  1. CHEF_AUTH_TOKEN_URL (M2M OAuth private_key_jwt or client_credentials)
//  2. CHEF_AUTH_CREDENTIAL_HELPER (external exec JSON helper)
//  3. CHEF_AUTH_TOKEN (static bearer token)
//  4. Keychain-backed interactive OAuth session (or empty static fallback if none)
func cliTokenSource(ctx context.Context) (pkgauth.TokenSource, error) {
	if tokenURL := strings.TrimSpace(os.Getenv(pkgauth.EnvAuthTokenURL)); tokenURL != "" {
		return cliOAuthTokenSource(tokenURL)
	}
	if helper := strings.TrimSpace(os.Getenv(auth.EnvAuthCredentialHelper)); helper != "" {
		return cliExecTokenSource(helper)
	}
	if tok := strings.TrimSpace(os.Getenv(envAuthToken)); tok != "" {
		return pkgauth.NewStaticTokenSource(tok), nil
	}
	return cliSessionTokenSource(ctx)
}

func cliOAuthTokenSource(tokenURL string) (pkgauth.TokenSource, error) {
	key := cliTokenCacheKey{
		kind:        "oauth",
		tokenURL:    tokenURL,
		clientID:    os.Getenv(pkgauth.EnvAuthClientID),
		secret:      os.Getenv(pkgauth.EnvAuthClientSecret),
		secretFile:  os.Getenv(pkgauth.EnvAuthClientSecretFile),
		keyFile:     os.Getenv(pkgauth.EnvAuthPrivateKeyFile),
		keyID:       os.Getenv(pkgauth.EnvAuthPrivateKeyID),
		dpopKeyFile: os.Getenv(pkgauth.EnvAuthDPoPKeyFile),
		method:      os.Getenv(pkgauth.EnvAuthMethod),
		resource:    os.Getenv(pkgauth.EnvAuthResource),
		scope:       os.Getenv(pkgauth.EnvAuthScope),
	}
	return getOrCreateCLITokenSource(key, func() (pkgauth.TokenSource, error) {
		return pkgauth.NewTokenSourceFromEnv(pkgauth.TokenSourceEnvOptions{
			Component: "cli",
			Version:   cliVersion(),
		})
	})
}

func cliExecTokenSource(helper string) (pkgauth.TokenSource, error) {
	ep, _ := cluster.ResolveControlEndpoint("", envControlEndpoint)
	key := cliTokenCacheKey{
		kind:     "exec",
		helper:   helper,
		resource: strings.TrimSpace(os.Getenv(pkgauth.EnvAuthResource)),
		scope:    strings.TrimSpace(os.Getenv(pkgauth.EnvAuthScope)),
		endpoint: ep,
	}
	return getOrCreateCLITokenSource(key, func() (pkgauth.TokenSource, error) {
		return auth.NewExecTokenSource(auth.ExecTokenSourceConfig{
			Executable: helper,
			Resource:   key.resource,
			Scope:      key.scope,
			Endpoint:   key.endpoint,
		})
	})
}

func cliSessionTokenSource(ctx context.Context) (pkgauth.TokenSource, error) {
	issuer := resolveAuthIssuer("")
	storeMode := strings.TrimSpace(os.Getenv(auth.EnvAuthCredentialStore))
	storeFile := strings.TrimSpace(os.Getenv(auth.EnvAuthCredentialFile))
	dpopKeyFile := strings.TrimSpace(os.Getenv(pkgauth.EnvAuthDPoPKeyFile))
	isAutoMode := resolveCredentialStoreMode(storeMode) == auth.CredentialStoreModeAuto
	store, _, err := loadSessionWithAutoFileFallback(ctx, issuer, storeMode, storeFile, false)
	if err != nil {
		if errors.Is(err, auth.ErrCredentialsNotFound) || (isAutoMode && errors.Is(err, auth.ErrKeychainUnavailable)) {
			return pkgauth.NewStaticTokenSource(""), nil
		}
		return nil, err
	}
	key := cliTokenCacheKey{
		kind:         "session",
		issuer:       issuer,
		storeMode:    storeMode,
		storeFile:    storeFile,
		storeBackend: store.Backend(),
		dpopKeyFile:  dpopKeyFile,
	}
	return getOrCreateCLITokenSource(key, func() (pkgauth.TokenSource, error) {
		return auth.NewSessionTokenSource(auth.SessionTokenSourceConfig{
			Store:       store,
			Key:         issuer,
			Component:   "cli",
			Version:     cliVersion(),
			DPoPKeyFile: dpopKeyFile,
		})
	})
}

func getOrCreateCLITokenSource(key cliTokenCacheKey, build func() (pkgauth.TokenSource, error)) (pkgauth.TokenSource, error) {
	cliTokenMu.Lock()
	defer cliTokenMu.Unlock()
	if cliTokenCache != nil && cliTokenKey == key {
		return cliTokenCache, nil
	}
	ts, err := build()
	if err != nil {
		return nil, err
	}
	cliTokenKey = key
	cliTokenCache = ts
	return ts, nil
}

func redactCredential(value string) string {
	cliTokenMu.Lock()
	cached := cliTokenCache
	cliTokenMu.Unlock()
	return redactCredentialWith(cached, value, strings.TrimSpace(os.Getenv(envAuthToken)))
}

func redactCredentialWith(ts pkgauth.TokenSource, value, token string) string {
	out := value
	if token != "" {
		encoded, _ := json.Marshal(token)
		escaped := string(encoded[1 : len(encoded)-1])
		out = strings.NewReplacer(token, "[REDACTED]", escaped, "[REDACTED]").Replace(out)
	}
	if ts == nil {
		return out
	}
	redacted := pkgauth.RedactTokenSource(ts, out, "")
	if redacted == out {
		return out
	}
	return strings.ReplaceAll(redacted, "[redacted]", "[REDACTED]")
}

const authUsageText = "Usage:\n  chef-cli auth status [--issuer URL] [--credential-store MODE] [--allow-file-store] [--credential-file PATH] [--json]\n"

type authStatusReport struct {
	Source          string `json:"source"`
	Authenticated   bool   `json:"authenticated"`
	Backend         string `json:"backend,omitempty"`
	Issuer          string `json:"issuer,omitempty"`
	ClientID        string `json:"client_id,omitempty"`
	Resource        string `json:"resource,omitempty"`
	Scope           string `json:"scope,omitempty"`
	TokenType       string `json:"token_type,omitempty"`
	DPoPEnabled     bool   `json:"dpop_enabled"`
	DPoPThumbprint  string `json:"dpop_thumbprint,omitempty"`
	DPoPKeySource   string `json:"dpop_key_source,omitempty"`
	ExpiresAt       string `json:"expires_at,omitempty"`
	Expired         bool   `json:"expired,omitempty"`
	HasRefreshToken bool   `json:"has_refresh_token,omitempty"`
	Error           string `json:"error,omitempty"`
	Hint            string `json:"hint,omitempty"`
}

func authCmd(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		_, _ = fmt.Fprint(stderr, authUsageText)
		return errors.New("auth requires a subcommand (status)")
	}
	if args[0] == "-h" || args[0] == "--help" || args[0] == "help" {
		_, _ = fmt.Fprint(stdout, authUsageText)
		return nil
	}
	switch args[0] {
	case "status":
		return authStatusCmd(ctx, args[1:], stdin, stdout, stderr)
	default:
		return fmt.Errorf("unknown auth subcommand %q (expected status)", args[0])
	}
}

func authStatusCmd(ctx context.Context, args []string, _ io.Reader, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet("auth status", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	contextFlag := fs.String("context", "", "named cluster context to inspect (env "+cluster.EnvContext+")")
	issuerFlag := fs.String("issuer", "", "OAuth 2.1 issuer URL (env "+auth.EnvAuthIssuer+", default "+auth.DefaultAuthIssuer+")")
	storeMode := fs.String("credential-store", "", "credential store backend: auto, keychain, or file (env "+auth.EnvAuthCredentialStore+")")
	allowFileStore := fs.Bool("allow-file-store", false, "explicitly allow 0600 file fallback on headless hosts without an OS keychain")
	credFile := fs.String("credential-file", "", "override file path when using the file credential store (env "+auth.EnvAuthCredentialFile+")")
	asJSON := fs.Bool("json", false, "emit auth status as JSON (never prints tokens)")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("auth status does not accept positional arguments: %v", fs.Args())
	}

	report := collectAuthStatus(ctx, cluster.ResolveAuthIssuer(*issuerFlag, *contextFlag), *storeMode, *credFile, *allowFileStore)
	if *asJSON {
		raw, err := json.MarshalIndent(report, "", "  ")
		if err != nil {
			return err
		}
		return writeBody(stdout, raw)
	}
	return writeAuthStatusText(stdout, report)
}

func redactAuthStatusError(err error) string {
	if err == nil {
		return ""
	}
	msg := strings.TrimSpace(redactCredential(err.Error()))
	if secret := strings.TrimSpace(os.Getenv(pkgauth.EnvAuthClientSecret)); secret != "" {
		encoded, _ := json.Marshal(secret)
		escaped := string(encoded[1 : len(encoded)-1])
		msg = strings.NewReplacer(secret, "[REDACTED]", escaped, "[REDACTED]").Replace(msg)
	}
	return msg
}

func authStoreErrorHint(err error, effectiveMode string) string {
	if errors.Is(err, auth.ErrKeychainUnavailable) {
		if effectiveMode == auth.CredentialStoreModeKeychain {
			return fmt.Sprintf("OS keychain is unavailable; configure an OS keychain backend or switch %s=%s.", auth.EnvAuthCredentialStore, auth.CredentialStoreModeFile)
		}
		return fmt.Sprintf("On headless hosts without an OS keychain, run 'chef-cli login --allow-file-store' or set %s=%s.", auth.EnvAuthCredentialStore, auth.CredentialStoreModeFile)
	}
	msg := err.Error()
	switch {
	case strings.Contains(msg, "unsupported credential store mode"):
		return fmt.Sprintf("Set --credential-store or %s to auto, keychain, or file.", auth.EnvAuthCredentialStore)
	case strings.Contains(msg, "non-symlink") || strings.Contains(msg, "regular"):
		return "Replace the credential file symlink with a regular 0600 file or remove it and run 'chef-cli login --allow-file-store'."
	case strings.Contains(msg, "malformed"):
		return "Remove or repair the corrupted credential file and re-authenticate with 'chef-cli login --allow-file-store'."
	default:
		return "Check credential store permissions and configuration, or re-authenticate with 'chef-cli login'."
	}
}

func populateM2MDPoPStatus(rep *authStatusReport, ts pkgauth.TokenSource) {
	rep.TokenType = "Bearer"
	dpopTS, ok := ts.(interface{ DPoPThumbprint() (string, error) })
	if !ok {
		return
	}
	jkt, err := dpopTS.DPoPThumbprint()
	if err != nil {
		return
	}
	rep.TokenType = "DPoP"
	rep.DPoPEnabled = true
	rep.DPoPThumbprint = jkt
	rep.DPoPKeySource = auth.DPoPKeySourceFile
}

func collectAuthStatus(ctx context.Context, issuer, storeMode, credFile string, allowFileStore bool) authStatusReport {
	if strings.TrimSpace(os.Getenv(pkgauth.EnvAuthTokenURL)) != "" {
		ts, err := pkgauth.NewTokenSourceFromEnv(pkgauth.TokenSourceEnvOptions{Component: "cli", Version: cliVersion()})
		rep := authStatusReport{
			Source:        "oauth_m2m_env",
			Authenticated: err == nil,
			ClientID:      strings.TrimSpace(os.Getenv(pkgauth.EnvAuthClientID)),
			Resource:      strings.TrimSpace(os.Getenv(pkgauth.EnvAuthResource)),
			Scope:         strings.TrimSpace(os.Getenv(pkgauth.EnvAuthScope)),
		}
		if err != nil {
			rep.Error = redactAuthStatusError(err)
			rep.Hint = "Check CHEF_AUTH_TOKEN_URL, CHEF_AUTH_CLIENT_ID, CHEF_AUTH_METHOD, and client secret or private key file settings."
		} else {
			populateM2MDPoPStatus(&rep, ts)
		}
		return rep
	}
	if helper := strings.TrimSpace(os.Getenv(auth.EnvAuthCredentialHelper)); helper != "" {
		_, err := auth.NewExecTokenSource(auth.ExecTokenSourceConfig{
			Executable: helper,
			Resource:   strings.TrimSpace(os.Getenv(pkgauth.EnvAuthResource)),
			Scope:      strings.TrimSpace(os.Getenv(pkgauth.EnvAuthScope)),
			Endpoint:   strings.TrimSpace(os.Getenv(envControlEndpoint)),
		})
		rep := authStatusReport{
			Source:        "credential_helper",
			Authenticated: err == nil,
			Resource:      strings.TrimSpace(os.Getenv(pkgauth.EnvAuthResource)),
			Scope:         strings.TrimSpace(os.Getenv(pkgauth.EnvAuthScope)),
		}
		if err != nil {
			rep.Error = redactAuthStatusError(err)
			rep.Hint = "Set CHEF_AUTH_CREDENTIAL_HELPER to an existing executable absolute path without shell arguments."
		}
		return rep
	}
	if strings.TrimSpace(os.Getenv(envAuthToken)) != "" {
		return authStatusReport{Source: "static_token_env", Authenticated: true}
	}
	store, creds, err := loadSessionWithAutoFileFallback(ctx, issuer, storeMode, credFile, allowFileStore)
	if err != nil {
		rep := authStatusReport{
			Source: "unauthenticated",
			Issuer: issuer,
		}
		if store != nil {
			rep.Backend = store.Backend()
		} else if strings.Contains(err.Error(), "credential file") {
			rep.Backend = auth.CredentialStoreModeFile
		}
		if errors.Is(err, auth.ErrCredentialsNotFound) {
			rep.Hint = "Run 'chef-cli login' to authenticate."
			return rep
		}
		rep.Error = redactAuthStatusError(err)
		rep.Hint = authStoreErrorHint(err, resolveCredentialStoreMode(storeMode))
		return rep
	}
	return buildCachedSessionAuthStatus(store, creds)
}

func buildCachedSessionAuthStatus(store auth.CredentialStore, creds *auth.SessionCredentials) authStatusReport {
	expired := !creds.ExpiresAt.IsZero() && !clock.Now().Before(creds.ExpiresAt)
	var expiresAt string
	if !creds.ExpiresAt.IsZero() {
		expiresAt = creds.ExpiresAt.UTC().Format(time.RFC3339)
	}
	tokenType := strings.TrimSpace(creds.TokenType)
	if tokenType == "" {
		tokenType = "Bearer"
	}
	dpopEnabled := strings.EqualFold(tokenType, "DPoP")
	rep := authStatusReport{
		Source:          "cached_session",
		Authenticated:   !expired || creds.RefreshToken != "",
		Backend:         store.Backend(),
		Issuer:          creds.Issuer,
		ClientID:        creds.ClientID,
		Scope:           creds.Scope,
		TokenType:       tokenType,
		DPoPEnabled:     dpopEnabled,
		ExpiresAt:       expiresAt,
		Expired:         expired,
		HasRefreshToken: creds.RefreshToken != "",
	}
	if dpopEnabled {
		rep.DPoPThumbprint = creds.DPoPThumbprint
		rep.DPoPKeySource = creds.DPoPKeySource
	}
	if !rep.Authenticated {
		rep.Hint = "Session has expired; run 'chef-cli login' to re-authenticate."
	}
	return rep
}

func writeAuthStatusText(w io.Writer, r authStatusReport) error {
	fields := [][2]string{
		{"source", r.Source},
		{"authenticated", fmt.Sprintf("%t", r.Authenticated)},
		{"backend", r.Backend},
		{"issuer", r.Issuer},
		{"client_id", r.ClientID},
		{"resource", r.Resource},
		{"scope", r.Scope},
		{"token_type", r.TokenType},
	}
	if r.TokenType != "" || r.DPoPEnabled {
		fields = append(fields, [2]string{"dpop_enabled", fmt.Sprintf("%t", r.DPoPEnabled)})
	}
	fields = append(fields,
		[2]string{"dpop_thumbprint", r.DPoPThumbprint},
		[2]string{"dpop_key_source", r.DPoPKeySource},
		[2]string{"expires_at", r.ExpiresAt},
	)
	if r.ExpiresAt != "" {
		fields = append(fields,
			[2]string{"expired", fmt.Sprintf("%t", r.Expired)},
			[2]string{"has_refresh_token", fmt.Sprintf("%t", r.HasRefreshToken)},
		)
	}
	fields = append(fields,
		[2]string{"error", r.Error},
		[2]string{"hint", r.Hint},
	)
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
