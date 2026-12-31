package insight

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/pkg/httpclient"
)

// ConnectorType identifies the issue-tracker backend resolved by [NewTracker].
type ConnectorType string

const (
	ConnectorGitHub   ConnectorType = "github"
	ConnectorLinear   ConnectorType = "linear"
	ConnectorComposio ConnectorType = "composio"
)

// AuthMode selects how credentials are attached to tracker requests.
type AuthMode string

const (
	AuthModeOAuth2Bearer AuthMode = "oauth2_bearer" //nolint:gosec // G101: auth mode enum identifier, not a credential
	AuthModeAPIKey       AuthMode = "api_key"
)

const (
	defaultGitHubEndpoint   = "https://api.github.com"
	defaultLinearEndpoint   = "https://api.linear.app/graphql"
	defaultComposioEndpoint = "https://backend.composio.dev/api/v2/actions"
)

// TrackerConfig describes a declarative connector for insight synchronization.
// Secrets are never serialized into JSON; operators pass credentials via Token
// or TokenEnv at runtime.
type TrackerConfig struct {
	Type          ConnectorType `json:"type"`
	Endpoint      string        `json:"endpoint,omitempty"`
	Token         string        `json:"-"`
	TokenEnv      string        `json:"token_env,omitempty"`
	AuthMode      AuthMode      `json:"auth_mode,omitempty"`
	Repo          string        `json:"repo,omitempty"`
	TeamID        string        `json:"team_id,omitempty"`
	ProjectID     string        `json:"project_id,omitempty"`
	Toolkit       string        `json:"toolkit,omitempty"`
	Action        string        `json:"action,omitempty"`
	CommentAction string        `json:"comment_action,omitempty"`
	ListAction    string        `json:"list_action,omitempty"`
	EntityID      string        `json:"entity_id,omitempty"`
	Version       string        `json:"-"`
	Timeout       time.Duration `json:"-"`
}

// NormalizeConnectorType trims and validates a connector type string.
func NormalizeConnectorType(raw string) (ConnectorType, error) {
	t := ConnectorType(strings.ToLower(strings.TrimSpace(raw)))
	if t == "" {
		return ConnectorGitHub, nil
	}
	switch t {
	case ConnectorGitHub, ConnectorLinear, ConnectorComposio:
		return t, nil
	default:
		return "", fmt.Errorf("unsupported insight connector %q (expected github, linear, or composio)", raw)
	}
}

// DefaultTokenEnv returns the default credential environment variable for a connector.
func DefaultTokenEnv(kind ConnectorType) string {
	switch kind {
	case ConnectorLinear:
		return "LINEAR_API_TOKEN"
	case ConnectorComposio:
		return "COMPOSIO_API_KEY"
	default:
		return "GITHUB_TOKEN"
	}
}

// DefaultEndpoint returns the default HTTPS endpoint for a connector.
func DefaultEndpoint(kind ConnectorType) string {
	switch kind {
	case ConnectorLinear:
		return defaultLinearEndpoint
	case ConnectorComposio:
		return defaultComposioEndpoint
	default:
		return defaultGitHubEndpoint
	}
}

// LoadTrackerConfig reads a declarative JSON connector configuration from disk.
func LoadTrackerConfig(path string) (TrackerConfig, error) {
	data, err := os.ReadFile(path) //nolint:gosec // operator-specified config file
	if err != nil {
		return TrackerConfig{}, fmt.Errorf("read connector config: %w", err)
	}
	var cfg TrackerConfig
	if err := json.Unmarshal(data, &cfg); err != nil {
		return TrackerConfig{}, fmt.Errorf("decode connector config: %w", err)
	}
	kind, err := NormalizeConnectorType(string(cfg.Type))
	if err != nil {
		return TrackerConfig{}, err
	}
	cfg.Type = kind
	return cfg, nil
}

// TrackerConfigOverrides carries CLI/caller overrides layered onto a loaded or
// default [TrackerConfig].
type TrackerConfigOverrides struct {
	ConfigPath            string
	Connector             string
	ConnectorExplicit     bool
	Repo                  string
	RepoExplicit          bool
	APIBase               string
	Endpoint              string
	TokenEnv              string
	TokenEnvExplicit      bool
	AuthMode              string
	LinearTeamID          string
	LinearProjectID       string
	ComposioToolkit       string
	ComposioAction        string
	ComposioCommentAction string
	ComposioListAction    string
	ComposioEntityID      string
	Version               string
	Timeout               time.Duration
}

// ResolveConnectorKind determines the normalized connector type from a config
// file path or explicit connector name, rejecting conflicting explicit overrides.
func ResolveConnectorKind(opts TrackerConfigOverrides) (ConnectorType, error) {
	cfg, err := loadBaseTrackerConfig(opts)
	if err != nil {
		return "", err
	}
	return cfg.Type, nil
}

// ResolveTrackerConfig loads a connector configuration (if ConfigPath is set),
// merges CLI overrides, and resolves the runtime credential from the environment.
func ResolveTrackerConfig(opts TrackerConfigOverrides) (TrackerConfig, error) {
	cfg, err := loadBaseTrackerConfig(opts)
	if err != nil {
		return cfg, err
	}
	applyTrackerOverrides(&cfg, opts)
	if strings.TrimSpace(cfg.TokenEnv) == "" {
		cfg.TokenEnv = DefaultTokenEnv(cfg.Type)
	}
	cfg.Token = os.Getenv(cfg.TokenEnv)
	if strings.TrimSpace(cfg.Token) == "" {
		return cfg, fmt.Errorf("--apply requires a token in %s", cfg.TokenEnv)
	}
	cfg.Version = opts.Version
	cfg.Timeout = opts.Timeout
	return cfg, nil
}

func loadBaseTrackerConfig(opts TrackerConfigOverrides) (TrackerConfig, error) {
	if strings.TrimSpace(opts.ConfigPath) != "" {
		cfg, err := LoadTrackerConfig(opts.ConfigPath)
		if err != nil {
			return TrackerConfig{}, err
		}
		if opts.ConnectorExplicit {
			explicitKind, err := NormalizeConnectorType(opts.Connector)
			if err != nil {
				return TrackerConfig{}, err
			}
			if explicitKind != cfg.Type {
				return TrackerConfig{}, fmt.Errorf("--connector=%s conflicts with connector config type %s", explicitKind, cfg.Type)
			}
		}
		return cfg, nil
	}
	kind, err := NormalizeConnectorType(opts.Connector)
	if err != nil {
		return TrackerConfig{}, err
	}
	return TrackerConfig{Type: kind}, nil
}

func applyTrackerOverrides(cfg *TrackerConfig, opts TrackerConfigOverrides) {
	overrideIfNonEmpty(&cfg.Endpoint, opts.Endpoint)
	if cfg.Type == ConnectorGitHub && strings.TrimSpace(cfg.Endpoint) == "" {
		cfg.Endpoint = opts.APIBase
	}
	if v := strings.TrimSpace(opts.AuthMode); v != "" {
		cfg.AuthMode = AuthMode(v)
	}
	if opts.RepoExplicit || cfg.Repo == "" {
		overrideIfNonEmpty(&cfg.Repo, opts.Repo)
	}
	overrideIfNonEmpty(&cfg.TeamID, opts.LinearTeamID)
	overrideIfNonEmpty(&cfg.ProjectID, opts.LinearProjectID)
	overrideIfNonEmpty(&cfg.Toolkit, opts.ComposioToolkit)
	overrideIfNonEmpty(&cfg.Action, opts.ComposioAction)
	overrideIfNonEmpty(&cfg.CommentAction, opts.ComposioCommentAction)
	overrideIfNonEmpty(&cfg.ListAction, opts.ComposioListAction)
	overrideIfNonEmpty(&cfg.EntityID, opts.ComposioEntityID)
	if opts.TokenEnvExplicit {
		overrideIfNonEmpty(&cfg.TokenEnv, opts.TokenEnv)
	}
}

func overrideIfNonEmpty(dst *string, val string) {
	if trimmed := strings.TrimSpace(val); trimmed != "" {
		*dst = trimmed
	}
}

// NewTracker constructs a dynamic [IssueTracker] for github, linear, or composio.
func NewTracker(cfg TrackerConfig) (IssueTracker, error) {
	kind, err := NormalizeConnectorType(string(cfg.Type))
	if err != nil {
		return nil, err
	}
	cfg.Type = kind
	if strings.TrimSpace(cfg.Endpoint) == "" {
		cfg.Endpoint = DefaultEndpoint(kind)
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 30 * time.Second
	}
	switch kind {
	case ConnectorGitHub:
		parts := strings.Split(strings.TrimSpace(cfg.Repo), "/")
		if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
			return nil, fmt.Errorf("github connector --repo must be owner/name, got %q", cfg.Repo)
		}
		return NewGitHubTracker(cfg.Endpoint, cfg.Token, parts[0], parts[1], cfg.Version, cfg.Timeout)
	case ConnectorLinear:
		return NewLinearTracker(cfg)
	case ConnectorComposio:
		return NewComposioTracker(cfg)
	default:
		return nil, fmt.Errorf("unsupported insight connector %q", cfg.Type)
	}
}

func validateTrackerEndpoint(name, raw string) (string, error) {
	endpoint := strings.TrimSuffix(strings.TrimSpace(raw), "/")
	parsed, err := url.Parse(endpoint)
	if err != nil || parsed.Host == "" || parsed.User != nil || (parsed.Scheme != "https" && parsed.Scheme != "http") {
		return "", fmt.Errorf("%s tracker requires an absolute HTTP(S) endpoint URL", name)
	}
	if parsed.Scheme == "http" && !isLoopbackHost(parsed.Hostname()) {
		return "", fmt.Errorf("%s tracker plaintext HTTP is limited to loopback test endpoints", name)
	}
	return endpoint, nil
}

func newConnectorHTTPClient(component, version string, timeout time.Duration) (httpDoer, error) {
	if timeout < issueRequestTimeoutFloor {
		return nil, fmt.Errorf("%s tracker timeout must be at least %s", component, issueRequestTimeoutFloor)
	}
	client, err := httpclient.New(component, version)
	if err != nil {
		return nil, err
	}
	client.Timeout = timeout
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return client, nil
}

func normalizeAuthMode(raw AuthMode) (AuthMode, error) {
	mode := AuthMode(strings.ToLower(strings.TrimSpace(string(raw))))
	if mode == "" {
		return AuthModeOAuth2Bearer, nil
	}
	switch mode {
	case AuthModeOAuth2Bearer, AuthModeAPIKey:
		return mode, nil
	default:
		return "", errors.New("auth_mode must be oauth2_bearer or api_key")
	}
}
