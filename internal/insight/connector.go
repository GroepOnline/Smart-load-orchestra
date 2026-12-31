package insight

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/pkg/httpclient"
)

// ConnectorKind identifies a dynamically configured insight issue tracker backend.
type ConnectorKind string

const (
	// ConnectorGitHub targets the GitHub REST Issues API.
	ConnectorGitHub ConnectorKind = "github"
	// ConnectorLinear targets a configured Linear GraphQL API endpoint.
	ConnectorLinear ConnectorKind = "linear"
	// ConnectorComposio targets a configured Composio action execution endpoint.
	ConnectorComposio ConnectorKind = "composio"
)

// ConnectorConfig declaratively configures an insight tracker connector without
// hardcoding repository names, team IDs, upstream endpoints, or external app slugs.
type ConnectorConfig struct {
	Kind       ConnectorKind `json:"kind"`
	Endpoint   string        `json:"endpoint,omitempty"`
	Token      string        `json:"-"`
	TokenEnv   string        `json:"token_env,omitempty"`
	TokenFile  string        `json:"token_file,omitempty"`
	AuthScheme string        `json:"auth_scheme,omitempty"`
	AuthHeader string        `json:"auth_header,omitempty"`
	Timeout    time.Duration `json:"timeout,omitempty"`
	Version    string        `json:"-"`

	// GitHub connector fields.
	Owner string `json:"owner,omitempty"`
	Repo  string `json:"repo,omitempty"`

	// Linear connector fields.
	TeamID    string   `json:"team_id,omitempty"`
	ProjectID string   `json:"project_id,omitempty"`
	LabelIDs  []string `json:"label_ids,omitempty"`

	// Composio connector fields (all action slugs are operator-configured).
	ConnectedAccountID string         `json:"connected_account_id,omitempty"`
	EntityID           string         `json:"entity_id,omitempty"`
	ListAction         string         `json:"list_action,omitempty"`
	ListCommentsAction string         `json:"list_comments_action,omitempty"`
	CreateAction       string         `json:"create_action,omitempty"`
	CommentAction      string         `json:"comment_action,omitempty"`
	TargetParams       map[string]any `json:"target_params,omitempty"`
}

// NewTrackerConnector builds a dynamic IssueTracker for cfg.Kind.
func NewTrackerConnector(cfg ConnectorConfig) (IssueTracker, error) {
	kind := ConnectorKind(strings.ToLower(strings.TrimSpace(string(cfg.Kind))))
	if kind == "" {
		kind = ConnectorGitHub
	}
	token, err := resolveConnectorToken(cfg)
	if err != nil {
		return nil, err
	}
	cfg.Kind = kind
	cfg.Token = token
	switch kind {
	case ConnectorGitHub:
		return NewGitHubTracker(cfg.Endpoint, cfg.Token, cfg.Owner, cfg.Repo, cfg.Version, cfg.Timeout)
	case ConnectorLinear:
		return NewLinearTracker(cfg)
	case ConnectorComposio:
		return NewComposioTracker(cfg)
	default:
		return nil, fmt.Errorf("unsupported insight tracker connector kind %q", cfg.Kind)
	}
}

func resolveConnectorToken(cfg ConnectorConfig) (string, error) {
	if tok := strings.TrimSpace(cfg.Token); tok != "" {
		if strings.ContainsAny(tok, "\r\n\x00") {
			return "", errors.New("connector token must not contain CR, LF, or NUL")
		}
		return tok, nil
	}
	if file := strings.TrimSpace(cfg.TokenFile); file != "" {
		if strings.ContainsRune(file, 0) || slices.Contains(strings.FieldsFunc(file, func(r rune) bool { return r == '/' || r == '\\' }), "..") {
			return "", errors.New("connector token_file contains invalid path")
		}
		raw, err := os.ReadFile(filepath.Clean(file))
		if err != nil {
			return "", fmt.Errorf("read connector token_file: %w", err)
		}
		tok := strings.TrimSpace(string(raw))
		if tok == "" || strings.ContainsAny(tok, "\r\n\x00") {
			return "", errors.New("connector token_file must contain a non-empty single-line token")
		}
		return tok, nil
	}
	if envName := strings.TrimSpace(cfg.TokenEnv); envName != "" {
		tok := strings.TrimSpace(os.Getenv(envName))
		if tok == "" {
			return "", fmt.Errorf("connector requires a token in %s", envName)
		}
		if strings.ContainsAny(tok, "\r\n\x00") {
			return "", fmt.Errorf("connector token in %s must not contain CR, LF, or NUL", envName)
		}
		return tok, nil
	}
	return "", errors.New("connector requires a token via token, token_env, or token_file")
}

func validateConnectorEndpoint(raw string) (string, error) {
	endpoint := strings.TrimSuffix(strings.TrimSpace(raw), "/")
	parsed, err := url.Parse(endpoint)
	if err != nil || parsed.Host == "" || parsed.User != nil || (parsed.Scheme != "https" && parsed.Scheme != "http") {
		return "", errors.New("connector requires a valid HTTP(S) endpoint URL without userinfo")
	}
	if parsed.Scheme == "http" && !isLoopbackHost(parsed.Hostname()) {
		return "", errors.New("connector plaintext HTTP is limited to loopback test endpoints")
	}
	return endpoint, nil
}

// ConnectorOverrides holds CLI/operator overrides applied on top of an optional
// JSON connector config file.
type ConnectorOverrides struct {
	Kind               string
	Endpoint           string
	TokenEnv           string
	TokenFile          string
	Timeout            time.Duration
	Version            string
	Repo               string
	LinearTeamID       string
	LinearProjectID    string
	ComposioAccountID  string
	ComposioEntityID   string
	ComposioListAction string
	ComposioComments   string
	ComposioCreate     string
	ComposioComment    string
	Explicit           map[string]bool
}

// LoadConnectorConfig loads an optional JSON connector config file and overlays
// explicit CLI/operator overrides.
func LoadConnectorConfig(path string, ov ConnectorOverrides) (ConnectorConfig, error) {
	cfg, err := readConnectorConfigFile(path)
	if err != nil {
		return cfg, err
	}
	cfg.Kind = ConnectorKind(strings.ToLower(strings.TrimSpace(string(cfg.Kind))))
	if ov.Explicit["tracker"] || cfg.Kind == "" {
		cfg.Kind = ConnectorKind(strings.ToLower(strings.TrimSpace(ov.Kind)))
	}
	if ov.Explicit["api-base"] || (cfg.Endpoint == "" && cfg.Kind == ConnectorGitHub) {
		cfg.Endpoint = ov.Endpoint
	}
	applyConnectorTokenOverrides(&cfg, ov)
	if ov.Explicit["timeout"] || cfg.Timeout <= 0 {
		cfg.Timeout = ov.Timeout
	}
	cfg.Version = ov.Version
	if err := applyConnectorOverrides(&cfg, ov); err != nil {
		return cfg, err
	}
	return cfg, nil
}

func applyConnectorTokenOverrides(cfg *ConnectorConfig, ov ConnectorOverrides) {
	if ov.Explicit["token-env"] {
		cfg.TokenEnv = ov.TokenEnv
		if !ov.Explicit["token-file"] {
			cfg.TokenFile = ""
		}
	} else if cfg.TokenEnv == "" && cfg.TokenFile == "" && cfg.Kind == ConnectorGitHub {
		cfg.TokenEnv = ov.TokenEnv
	}
	if ov.Explicit["token-file"] {
		cfg.TokenFile = ov.TokenFile
	}
}

func readConnectorConfigFile(path string) (ConnectorConfig, error) {
	var cfg ConnectorConfig
	trimmed := strings.TrimSpace(path)
	if trimmed == "" {
		return cfg, nil
	}
	raw, err := os.ReadFile(filepath.Clean(trimmed))
	if err != nil {
		return cfg, fmt.Errorf("read connector config: %w", err)
	}
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return cfg, fmt.Errorf("decode connector config: %w", err)
	}
	return cfg, nil
}

func applyConnectorOverrides(cfg *ConnectorConfig, ov ConnectorOverrides) error {
	if cfg.Kind == ConnectorGitHub && (ov.Explicit["repo"] || (cfg.Owner == "" && cfg.Repo == "")) {
		owner, name, ok := strings.Cut(strings.TrimSpace(ov.Repo), "/")
		if !ok || owner == "" || name == "" || strings.Contains(name, "/") {
			return fmt.Errorf("--repo must be owner/name, got %q", ov.Repo)
		}
		cfg.Owner = owner
		cfg.Repo = name
	}
	setIf := func(flag string, dst *string, val string) {
		if ov.Explicit[flag] {
			*dst = val
		}
	}
	setIf("linear-team-id", &cfg.TeamID, ov.LinearTeamID)
	setIf("linear-project-id", &cfg.ProjectID, ov.LinearProjectID)
	setIf("composio-account-id", &cfg.ConnectedAccountID, ov.ComposioAccountID)
	setIf("composio-entity-id", &cfg.EntityID, ov.ComposioEntityID)
	setIf("composio-list-action", &cfg.ListAction, ov.ComposioListAction)
	setIf("composio-comments-action", &cfg.ListCommentsAction, ov.ComposioComments)
	setIf("composio-create-action", &cfg.CreateAction, ov.ComposioCreate)
	setIf("composio-comment-action", &cfg.CommentAction, ov.ComposioComment)
	return nil
}

func newConnectorHTTPClient(version string, timeout time.Duration) (httpDoer, error) {
	if timeout < issueRequestTimeoutFloor {
		return nil, fmt.Errorf("connector timeout must be at least %s", issueRequestTimeoutFloor)
	}
	ver := strings.TrimSpace(version)
	if ver == "" {
		ver = "dev"
	}
	client, err := httpclient.New("insight", ver)
	if err != nil {
		return nil, err
	}
	client.Timeout = timeout
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return client, nil
}

func redactConnectorSecret(text, secret string) string {
	if secret == "" {
		return text
	}
	return strings.ReplaceAll(text, secret, "[redacted]")
}
