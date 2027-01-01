// Package cluster manages named chef-cli cluster contexts, RFC 9728 OAuth
// protected resource metadata discovery, and top-level CLI diagnostics.
package cluster

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	pkgauth "github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
)

const (
	// EnvConfigFile overrides the path to the chef-cli contexts.json file.
	EnvConfigFile = "CHEF_CONFIG_FILE"
	// EnvContext overrides the active context name for a single command
	// invocation without mutating current_context on disk.
	EnvContext = "CHEF_CONTEXT"

	// ContextsSchemaVersion is the current JSON schema version for contexts.json.
	ContextsSchemaVersion = 1

	defaultConfigDirName   = "chef-cli"
	defaultContextFileName = "contexts.json"
	maxContextsFileBytes   = 256 << 10
)

var (
	// ErrContextNotFound reports that the requested named context does not exist.
	ErrContextNotFound = errors.New("cluster: context not found")

	contextNamePattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)

	contextOverrideMu sync.RWMutex
	contextOverride   string
)

// ContextProfile holds non-secret connection and OAuth discovery metadata for
// one Orchestra cluster. Secrets (tokens, refresh tokens, DPoP keys) are never
// stored here; they live exclusively in internal/auth.CredentialStore.
type ContextProfile struct {
	ControlEndpoint   string `json:"control_endpoint"`
	TelemetryEndpoint string `json:"telemetry_endpoint,omitempty"`
	Issuer            string `json:"issuer,omitempty"`
	Resource          string `json:"resource,omitempty"`
	ClientID          string `json:"client_id,omitempty"`
}

// ContextsFile is the versioned on-disk representation of contexts.json.
type ContextsFile struct {
	Version        int                       `json:"version"`
	CurrentContext string                    `json:"current_context,omitempty"`
	Contexts       map[string]ContextProfile `json:"contexts"`
}

// ResolvedContext describes the active context profile and how it was selected.
type ResolvedContext struct {
	Name    string
	Source  string // "flag", "env", or "config"
	Profile ContextProfile
}

// SetContextOverride sets the process-scoped --context flag override for the
// current CLI invocation and returns a cleanup function that restores the
// previous value. It never mutates contexts.json on disk.
func SetContextOverride(name string) func() {
	contextOverrideMu.Lock()
	prev := contextOverride
	contextOverride = strings.TrimSpace(name)
	contextOverrideMu.Unlock()
	return func() {
		contextOverrideMu.Lock()
		contextOverride = prev
		contextOverrideMu.Unlock()
	}
}

// CurrentContextOverride returns the active --context flag override, if any.
func CurrentContextOverride() string {
	contextOverrideMu.RLock()
	defer contextOverrideMu.RUnlock()
	return contextOverride
}

// ExtractGlobalContextFlag strips a leading --context <name> or --context=<name>
// flag before the subcommand name in argv.
func ExtractGlobalContextFlag(args []string) (ctxName string, rest []string, err error) {
	if len(args) == 0 {
		return "", args, nil
	}
	arg := args[0]
	switch {
	case arg == "--context":
		if len(args) < 2 || strings.TrimSpace(args[1]) == "" {
			return "", nil, errors.New("--context requires a context name")
		}
		return strings.TrimSpace(args[1]), args[2:], nil
	case strings.HasPrefix(arg, "--context="):
		val := strings.TrimSpace(strings.TrimPrefix(arg, "--context="))
		if val == "" {
			return "", nil, errors.New("--context requires a context name")
		}
		return val, args[1:], nil
	default:
		return "", args, nil
	}
}

// ResolveContextsFilePath resolves the path to contexts.json using
// CHEF_CONFIG_FILE when set, or <UserConfigDir>/chef-cli/contexts.json.
func ResolveContextsFilePath() (string, error) {
	if raw := strings.TrimSpace(os.Getenv(EnvConfigFile)); raw != "" {
		if containsControlChar(raw) {
			return "", errors.New("cluster: config file path contains control character")
		}
		return raw, nil
	}
	cfgDir, err := os.UserConfigDir()
	if err != nil {
		return "", fmt.Errorf("cluster: resolve user config dir: %w", err)
	}
	return filepath.Join(cfgDir, defaultConfigDirName, defaultContextFileName), nil
}

// ValidateContextName validates a named cluster context identifier.
func ValidateContextName(name string) (string, error) {
	trimmed := strings.TrimSpace(name)
	if trimmed == "" {
		return "", errors.New("context name is required")
	}
	if containsControlChar(trimmed) || !contextNamePattern.MatchString(trimmed) {
		return "", fmt.Errorf("invalid context name %q: must match %s", trimmed, contextNamePattern.String())
	}
	return trimmed, nil
}

// ValidateURL validates an absolute http(s) URL without embedded credentials
// or control characters and trims trailing slashes.
func ValidateURL(kind, raw string) (string, error) {
	if containsControlChar(raw) {
		return "", fmt.Errorf("invalid %s URL: contains control character", kind)
	}
	trimmed := strings.TrimSpace(raw)
	u, err := url.Parse(trimmed)
	if err != nil || u.User != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return "", fmt.Errorf("invalid %s endpoint: want an absolute http(s) URL without credentials", kind)
	}
	return strings.TrimRight(trimmed, "/"), nil
}

// Validate validates and normalizes a ContextProfile.
func (p ContextProfile) Validate() (ContextProfile, error) {
	out := p
	var err error
	out.ControlEndpoint, err = ValidateURL("control", p.ControlEndpoint)
	if err != nil {
		return ContextProfile{}, err
	}
	if strings.TrimSpace(p.TelemetryEndpoint) != "" {
		out.TelemetryEndpoint, err = ValidateURL("telemetry", p.TelemetryEndpoint)
		if err != nil {
			return ContextProfile{}, err
		}
	} else {
		out.TelemetryEndpoint = ""
	}
	if strings.TrimSpace(p.Issuer) != "" {
		out.Issuer, err = ValidateURL("issuer", p.Issuer)
		if err != nil {
			return ContextProfile{}, err
		}
	} else {
		out.Issuer = ""
	}
	if strings.TrimSpace(p.Resource) != "" {
		out.Resource, err = ValidateURL("resource", p.Resource)
		if err != nil {
			return ContextProfile{}, err
		}
	} else {
		out.Resource = ""
	}
	out.ClientID = strings.TrimSpace(p.ClientID)
	if containsControlChar(out.ClientID) {
		return ContextProfile{}, errors.New("invalid client_id: contains control character")
	}
	return out, nil
}

// DeriveContextName derives a valid default context name from a control URL.
func DeriveContextName(controlEndpoint string) string {
	u, err := url.Parse(strings.TrimSpace(controlEndpoint))
	if err != nil || u.Host == "" {
		return "default"
	}
	var b strings.Builder
	for _, r := range u.Host {
		if isContextNameRune(r) {
			b.WriteRune(r)
		} else {
			b.WriteByte('-')
		}
	}
	name := strings.Trim(b.String(), ".-_")
	if len(name) > 64 {
		name = name[:64]
	}
	if name == "" || !contextNamePattern.MatchString(name) {
		return "default"
	}
	return name
}

func isContextNameRune(r rune) bool {
	return (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '.' || r == '-' || r == '_'
}

// LoadContexts reads contexts.json from disk. If the file does not exist, it
// returns an initialized empty ContextsFile with no error. Symlinks and
// non-regular files are rejected.
func LoadContexts() (*ContextsFile, error) {
	path, err := ResolveContextsFilePath()
	if err != nil {
		return nil, err
	}
	return LoadContextsFrom(path)
}

// LoadContextsFrom reads contexts.json from the given path.
func LoadContextsFrom(path string) (*ContextsFile, error) {
	info, err := os.Lstat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return &ContextsFile{
				Version:  ContextsSchemaVersion,
				Contexts: map[string]ContextProfile{},
			}, nil
		}
		return nil, fmt.Errorf("cluster: stat contexts file: %w", err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return nil, errors.New("cluster: contexts file must be a regular non-symlink file")
	}
	f, err := os.Open(path) //nolint:gosec // reads operator-configured CLI contexts file
	if err != nil {
		return nil, fmt.Errorf("cluster: open contexts file: %w", err)
	}
	defer func() { _ = f.Close() }()

	raw, err := io.ReadAll(io.LimitReader(f, maxContextsFileBytes+1))
	if err != nil {
		return nil, fmt.Errorf("cluster: read contexts file: %w", err)
	}
	if int64(len(raw)) > maxContextsFileBytes {
		return nil, errors.New("cluster: contexts file exceeds maximum size")
	}
	var cfg ContextsFile
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return nil, errors.New("cluster: malformed contexts file")
	}
	if cfg.Version == 0 {
		cfg.Version = ContextsSchemaVersion
	}
	if cfg.Contexts == nil {
		cfg.Contexts = map[string]ContextProfile{}
	}
	return &cfg, nil
}

// SaveContexts writes contexts.json atomically with 0600 permissions.
func SaveContexts(cfg *ContextsFile) error {
	path, err := ResolveContextsFilePath()
	if err != nil {
		return err
	}
	return SaveContextsTo(path, cfg)
}

// SaveContextsTo writes cfg atomically to path with 0600 permissions,
// rejecting symlinks and non-regular files.
func SaveContextsTo(path string, cfg *ContextsFile) error {
	if cfg == nil {
		return errors.New("cluster: contexts config is nil")
	}
	if containsControlChar(path) {
		return errors.New("cluster: config file path contains control character")
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("cluster: create config directory: %w", err)
	}
	if info, err := os.Lstat(path); err == nil {
		if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
			return errors.New("cluster: contexts file must be a regular non-symlink file")
		}
	}
	toWrite := *cfg
	if toWrite.Version == 0 {
		toWrite.Version = ContextsSchemaVersion
	}
	if toWrite.Contexts == nil {
		toWrite.Contexts = map[string]ContextProfile{}
	}
	payload, err := json.MarshalIndent(&toWrite, "", "  ")
	if err != nil {
		return fmt.Errorf("cluster: encode contexts file: %w", err)
	}
	payload = append(payload, '\n')
	if int64(len(payload)) > maxContextsFileBytes {
		return errors.New("cluster: contexts file exceeds maximum size")
	}
	return writeAtomicFile0600(dir, path, payload)
}

func writeAtomicFile0600(dir, targetPath string, payload []byte) error {
	tmp, err := os.CreateTemp(dir, ".chef-cli-contexts-*")
	if err != nil {
		return fmt.Errorf("cluster: create temporary contexts file: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("cluster: chmod temporary contexts file: %w", err)
	}
	if _, err := tmp.Write(payload); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("cluster: write temporary contexts file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("cluster: close temporary contexts file: %w", err)
	}
	if err := os.Rename(tmpPath, targetPath); err != nil {
		return fmt.Errorf("cluster: commit contexts file: %w", err)
	}
	cleanup = false
	return nil
}

// ResolveActiveContext resolves the active context profile using strict
// precedence: explicit override arg > process --context flag > CHEF_CONTEXT env
// > current_context in contexts.json. Returns (nil, nil) when no context is
// configured and no explicit override was requested.
func ResolveActiveContext(explicitOverride string) (*ResolvedContext, error) {
	name := strings.TrimSpace(explicitOverride)
	source := "flag"
	if name == "" {
		name = CurrentContextOverride()
	}
	if name == "" {
		name = strings.TrimSpace(os.Getenv(EnvContext))
		if name != "" {
			source = "env"
		}
	}
	cfg, err := LoadContexts()
	if err != nil {
		return nil, err
	}
	explicit := name != ""
	if !explicit {
		name = strings.TrimSpace(cfg.CurrentContext)
		source = "config"
	}
	if name == "" {
		return nil, nil
	}
	prof, ok := cfg.Contexts[name]
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrContextNotFound, name)
	}
	valid, err := prof.Validate()
	if err != nil {
		return nil, fmt.Errorf("invalid context %q: %w", name, err)
	}
	return &ResolvedContext{Name: name, Source: source, Profile: valid}, nil
}

// ResolveControlEndpoint resolves the control-plane base URL with strict
// precedence: explicit flag > CHEF_CONTROL_ENDPOINT > active context.
func ResolveControlEndpoint(flagValue, envControlName string) (string, error) {
	if v := strings.TrimSpace(flagValue); v != "" {
		return ValidateURL("control", v)
	}
	if v := strings.TrimSpace(os.Getenv(envControlName)); v != "" {
		return ValidateURL("control", v)
	}
	active, err := ResolveActiveContext("")
	if err != nil {
		return "", err
	}
	if active != nil && active.Profile.ControlEndpoint != "" {
		return ValidateURL("control", active.Profile.ControlEndpoint)
	}
	return "", fmt.Errorf("no control endpoint: pass --endpoint, set %s, or run 'chef-cli login --endpoint <url>'", envControlName)
}

// ResolveTelemetryEndpoint resolves the telemetry-plane base URL with strict
// precedence: explicit flag > CHEF_TELEMETRY_ENDPOINT > CHEF_CONTROL_ENDPOINT
// > active context telemetry_endpoint > active context control_endpoint.
func ResolveTelemetryEndpoint(flagValue, envTelemetryName, envControlName string) (baseURL string, controlFallback bool, err error) {
	if v := strings.TrimSpace(flagValue); v != "" {
		u, uErr := ValidateURL("telemetry", v)
		return u, false, uErr
	}
	if v := strings.TrimSpace(os.Getenv(envTelemetryName)); v != "" {
		u, uErr := ValidateURL("telemetry", v)
		return u, false, uErr
	}
	if v := strings.TrimSpace(os.Getenv(envControlName)); v != "" {
		u, uErr := ValidateURL("telemetry", v)
		return u, true, uErr
	}
	active, err := ResolveActiveContext("")
	if err != nil {
		return "", false, err
	}
	if active != nil {
		if active.Profile.TelemetryEndpoint != "" {
			u, uErr := ValidateURL("telemetry", active.Profile.TelemetryEndpoint)
			return u, false, uErr
		}
		if active.Profile.ControlEndpoint != "" {
			u, uErr := ValidateURL("telemetry", active.Profile.ControlEndpoint)
			return u, true, uErr
		}
	}
	return "", false, fmt.Errorf(
		"no telemetry endpoint: pass --endpoint, set %s, set %s, or run 'chef-cli login --endpoint <url>'",
		envTelemetryName,
		envControlName,
	)
}

// ActiveFallbackEndpoints returns the active context's control and telemetry
// endpoints for mcpadapter.CLIMCPConfig.FallbackEndpoints.
func ActiveFallbackEndpoints() (controlEP, telemetryEP string, err error) {
	active, err := ResolveActiveContext("")
	if err != nil || active == nil {
		return "", "", err
	}
	return active.Profile.ControlEndpoint, active.Profile.TelemetryEndpoint, nil
}

// ResolveAuthIssuer resolves the OAuth issuer with strict precedence:
// explicit flag > CHEF_AUTH_ISSUER > active context issuer > DefaultAuthIssuer.
func ResolveAuthIssuer(flagValue, contextOverrideName string) string {
	if v := strings.TrimSpace(flagValue); v != "" {
		return strings.TrimRight(v, "/")
	}
	if v := strings.TrimSpace(os.Getenv(auth.EnvAuthIssuer)); v != "" {
		return strings.TrimRight(v, "/")
	}
	if active, err := ResolveActiveContext(contextOverrideName); err == nil && active != nil && active.Profile.Issuer != "" {
		return strings.TrimRight(active.Profile.Issuer, "/")
	}
	return auth.DefaultAuthIssuer
}

// ResolveAuthClientID resolves the OAuth client ID with strict precedence:
// explicit flag > CHEF_AUTH_CLIENT_ID > active context client_id > DefaultAuthClientID.
func ResolveAuthClientID(flagValue, contextOverrideName string) string {
	if v := strings.TrimSpace(flagValue); v != "" {
		return v
	}
	if v := strings.TrimSpace(os.Getenv(pkgauth.EnvAuthClientID)); v != "" {
		return v
	}
	if active, err := ResolveActiveContext(contextOverrideName); err == nil && active != nil && active.Profile.ClientID != "" {
		return active.Profile.ClientID
	}
	return auth.DefaultAuthClientID
}

// ResolveAuthResource resolves the OAuth resource audience with strict precedence:
// explicit flag > CHEF_AUTH_RESOURCE > active context resource > DefaultAuthResource.
func ResolveAuthResource(flagValue, contextOverrideName string) string {
	if v := strings.TrimSpace(flagValue); v != "" {
		return v
	}
	if v := strings.TrimSpace(os.Getenv(pkgauth.EnvAuthResource)); v != "" {
		return v
	}
	if active, err := ResolveActiveContext(contextOverrideName); err == nil && active != nil && active.Profile.Resource != "" {
		return active.Profile.Resource
	}
	return auth.DefaultAuthResource
}

// SaveLoginContext saves or updates a named cluster context after successful
// login and marks it as current_context.
func SaveLoginContext(name string, profile ContextProfile) (string, error) {
	validProfile, err := profile.Validate()
	if err != nil {
		return "", err
	}
	ctxName := strings.TrimSpace(name)
	if ctxName == "" {
		ctxName = DeriveContextName(validProfile.ControlEndpoint)
	}
	ctxName, err = ValidateContextName(ctxName)
	if err != nil {
		return "", err
	}
	cfg, err := LoadContexts()
	if err != nil {
		return "", err
	}
	if existing, ok := cfg.Contexts[ctxName]; ok && validProfile.TelemetryEndpoint == "" && existing.TelemetryEndpoint != "" {
		validProfile.TelemetryEndpoint = existing.TelemetryEndpoint
	}
	cfg.Contexts[ctxName] = validProfile
	cfg.CurrentContext = ctxName
	if err := SaveContexts(cfg); err != nil {
		return "", err
	}
	return ctxName, nil
}

// SortedContextNames returns all context names in cfg sorted lexicographically.
func SortedContextNames(cfg *ContextsFile) []string {
	if cfg == nil || len(cfg.Contexts) == 0 {
		return nil
	}
	names := make([]string, 0, len(cfg.Contexts))
	for name := range cfg.Contexts {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

func containsControlChar(s string) bool {
	for _, r := range s {
		if r < 0x20 || r == 0x7f {
			return true
		}
	}
	return false
}
