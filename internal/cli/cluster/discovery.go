package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/mcpadapter"
	pkgauth "github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/httpclient"
)

const (
	defaultDiscoveryTimeout = 10 * time.Second
	maxMetadataBytes        = 64 << 10
)

// DiscoveryResult contains validated RFC 9728 OAuth metadata discovered from
// an Orchestra cluster endpoint.
type DiscoveryResult struct {
	Endpoint    string
	MetadataURL string
	Issuer      string
	Resource    string
	Document    mcpadapter.ProtectedResourceMetadataDocument
}

// DiscoverProtectedResourceMetadata fetches and validates RFC 9728 metadata
// from <endpoint>/.well-known/oauth-protected-resource.
func DiscoverProtectedResourceMetadata(ctx context.Context, client *httpclient.Client, endpoint string) (*DiscoveryResult, error) {
	baseEP, err := ValidateURL("control", endpoint)
	if err != nil {
		return nil, err
	}
	if client == nil {
		client, err = httpclient.New("cli", "dev")
		if err != nil {
			return nil, fmt.Errorf("cluster: init discovery http client: %w", err)
		}
	}
	if ctx == nil {
		ctx = context.Background()
	}
	reqCtx, cancel := context.WithTimeout(ctx, defaultDiscoveryTimeout)
	defer cancel()

	metaURL := baseEP + mcpadapter.ProtectedResourceMetadataPath
	// #nosec G704 -- CLI fetches RFC 9728 metadata from operator-configured Orchestra endpoint
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, metaURL, nil)
	if err != nil {
		return nil, fmt.Errorf("cluster: build discovery request: %w", err)
	}
	req.Header.Set("Accept", "application/json")

	res, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("cluster: fetch %s: %w", mcpadapter.ProtectedResourceMetadataPath, err)
	}
	defer func() { _ = res.Body.Close() }()

	body, err := io.ReadAll(io.LimitReader(res.Body, maxMetadataBytes+1))
	if err != nil {
		return nil, fmt.Errorf("cluster: read metadata response: %w", err)
	}
	if int64(len(body)) > maxMetadataBytes {
		return nil, errors.New("cluster: protected resource metadata exceeds maximum size")
	}
	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("cluster: metadata discovery %s returned HTTP %d %s",
			mcpadapter.ProtectedResourceMetadataPath, res.StatusCode, http.StatusText(res.StatusCode))
	}

	var doc mcpadapter.ProtectedResourceMetadataDocument
	if err := json.Unmarshal(body, &doc); err != nil {
		return nil, fmt.Errorf("cluster: decode protected resource metadata: %w", err)
	}
	return validateDiscoveredMetadata(baseEP, metaURL, doc)
}

func validateDiscoveredMetadata(baseEP, metaURL string, doc mcpadapter.ProtectedResourceMetadataDocument) (*DiscoveryResult, error) {
	rawIssuer := ""
	for _, candidate := range doc.AuthorizationServers {
		if trimmed := strings.TrimSpace(candidate); trimmed != "" {
			rawIssuer = trimmed
			break
		}
	}
	if rawIssuer == "" {
		return nil, errors.New("cluster: protected resource metadata missing authorization_servers")
	}
	issuer, err := ValidateURL("discovered issuer", rawIssuer)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(doc.Resource) == "" {
		return nil, errors.New("cluster: protected resource metadata missing resource")
	}
	resource, err := ValidateURL("discovered resource", doc.Resource)
	if err != nil {
		return nil, err
	}
	return &DiscoveryResult{
		Endpoint:    baseEP,
		MetadataURL: metaURL,
		Issuer:      issuer,
		Resource:    resource,
		Document:    doc,
	}, nil
}

// LoginTargetInput holds flags passed to chef-cli login for target resolution.
type LoginTargetInput struct {
	Endpoint          string
	TelemetryEndpoint string
	ContextName       string
	Issuer            string
	Resource          string
	ClientID          string
	Version           string
}

// LoginTarget holds the resolved OAuth login parameters and optional cluster
// endpoint metadata to persist after authentication succeeds.
type LoginTarget struct {
	ControlEndpoint   string
	TelemetryEndpoint string
	ContextName       string
	Issuer            string
	Resource          string
	ClientID          string
	Discovered        *DiscoveryResult
}

// PrepareLoginTarget validates login target flags, performs RFC 9728 discovery
// when --endpoint is set, and resolves issuer/resource/client_id using strict
// precedence (explicit flag > env > discovered metadata > context > default).
func PrepareLoginTarget(ctx context.Context, in LoginTargetInput) (*LoginTarget, error) {
	out := &LoginTarget{
		ContextName: strings.TrimSpace(in.ContextName),
	}
	if out.ContextName != "" {
		validated, err := ValidateContextName(out.ContextName)
		if err != nil {
			return nil, err
		}
		out.ContextName = validated
	}
	if strings.TrimSpace(in.TelemetryEndpoint) != "" {
		telEP, err := ValidateURL("telemetry", in.TelemetryEndpoint)
		if err != nil {
			return nil, err
		}
		out.TelemetryEndpoint = telEP
	}

	if strings.TrimSpace(in.Endpoint) != "" {
		ctrlEP, err := ValidateURL("control", in.Endpoint)
		if err != nil {
			return nil, err
		}
		out.ControlEndpoint = ctrlEP
		ver := strings.TrimSpace(in.Version)
		if ver == "" {
			ver = "dev"
		}
		client, err := httpclient.New("cli", ver)
		if err != nil {
			return nil, fmt.Errorf("cluster: init discovery http client: %w", err)
		}
		disc, err := DiscoverProtectedResourceMetadata(ctx, client, ctrlEP)
		if err != nil {
			return nil, err
		}
		out.Discovered = disc
	}

	discoveredIssuer := ""
	discoveredResource := ""
	if out.Discovered != nil {
		discoveredIssuer = out.Discovered.Issuer
		discoveredResource = out.Discovered.Resource
	}

	out.Issuer = resolveWithDiscovery(in.Issuer, os.Getenv(auth.EnvAuthIssuer), discoveredIssuer, func() string {
		return ResolveAuthIssuer("", out.ContextName)
	})
	if _, err := ValidateURL("issuer", out.Issuer); err != nil {
		return nil, err
	}
	out.Resource = resolveWithDiscovery(in.Resource, os.Getenv(pkgauth.EnvAuthResource), discoveredResource, func() string {
		return ResolveAuthResource("", out.ContextName)
	})
	if _, err := ValidateURL("resource", out.Resource); err != nil {
		return nil, err
	}
	out.ClientID = ResolveAuthClientID(in.ClientID, out.ContextName)
	return out, nil
}

func resolveWithDiscovery(flagVal, envVal, discoveredVal string, fallback func() string) string {
	if v := strings.TrimSpace(flagVal); v != "" {
		return strings.TrimRight(v, "/")
	}
	if v := strings.TrimSpace(envVal); v != "" {
		return strings.TrimRight(v, "/")
	}
	if v := strings.TrimSpace(discoveredVal); v != "" {
		return strings.TrimRight(v, "/")
	}
	return fallback()
}

// WriteLoginOutput formats non-secret login metadata in JSON or human-readable
// text format without ever emitting access tokens, refresh tokens, or private keys.
func WriteLoginOutput(stdout io.Writer, asJSON bool, backend, credPath, savedCtx, controlEP string, creds *auth.SessionCredentials) error {
	tokenType := strings.TrimSpace(creds.TokenType)
	if tokenType == "" {
		tokenType = "Bearer"
	}
	dpopEnabled := strings.EqualFold(tokenType, "DPoP")
	if asJSON {
		return writeJSON(stdout, struct {
			Context         string    `json:"context,omitempty"`
			ControlEndpoint string    `json:"control_endpoint,omitempty"`
			Issuer          string    `json:"issuer"`
			ClientID        string    `json:"client_id"`
			Backend         string    `json:"backend"`
			CredentialFile  string    `json:"credential_file,omitempty"`
			TokenType       string    `json:"token_type"`
			DPoPEnabled     bool      `json:"dpop_enabled"`
			DPoPThumbprint  string    `json:"dpop_thumbprint,omitempty"`
			DPoPKeySource   string    `json:"dpop_key_source,omitempty"`
			ExpiresAt       time.Time `json:"expires_at"`
			Scope           string    `json:"scope,omitempty"`
		}{
			Context:         savedCtx,
			ControlEndpoint: controlEP,
			Issuer:          creds.Issuer,
			ClientID:        creds.ClientID,
			Backend:         backend,
			CredentialFile:  credPath,
			TokenType:       tokenType,
			DPoPEnabled:     dpopEnabled,
			DPoPThumbprint:  creds.DPoPThumbprint,
			DPoPKeySource:   creds.DPoPKeySource,
			ExpiresAt:       creds.ExpiresAt.UTC(),
			Scope:           creds.Scope,
		})
	}
	dpopMeta := ""
	if dpopEnabled {
		dpopMeta = fmt.Sprintf(", token_type %s, dpop_thumbprint %s, dpop_key_source %s", tokenType, creds.DPoPThumbprint, creds.DPoPKeySource)
	}
	ctxMeta := ""
	if savedCtx != "" {
		ctxMeta = fmt.Sprintf(", context %s", savedCtx)
	}
	if credPath != "" {
		_, err := fmt.Fprintf(stdout, "Logged in to %s (stored in %s at %s%s%s, expires %s)\n",
			creds.Issuer, backend, credPath, ctxMeta, dpopMeta, creds.ExpiresAt.UTC().Format(time.RFC3339))
		return err
	}
	_, err := fmt.Fprintf(stdout, "Logged in to %s (stored in %s%s%s, expires %s)\n",
		creds.Issuer, backend, ctxMeta, dpopMeta, creds.ExpiresAt.UTC().Format(time.RFC3339))
	return err
}
