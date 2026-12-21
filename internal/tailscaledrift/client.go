// Package tailscaledrift probes Tailscale device and ACL policy state through
// chefgroep-auth scoped endpoints and classifies fleet and policy hygiene drift.
package tailscaledrift

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
)

const (
	defaultComponent = "cli"
	defaultVersion   = "dev"
	defaultTimeout   = 30 * time.Second
	maxResponseBytes = 8 << 20
)

// ClientConfig configures the Auth-proxied Tailscale read client.
type ClientConfig struct {
	Origin    string
	Token     string
	Target    string
	Component string
	Version   string
	Timeout   time.Duration
}

// Client fetches Tailscale device and policy state through chefgroep-auth
// using internal/httpclient so the mandatory User-Agent header is always set.
type Client struct {
	origin string
	token  string
	target string
	http   *httpclient.Client
}

// Device represents one Tailscale device returned by GET /v1/tailscale/devices.
type Device struct {
	ID                 string   `json:"id"`
	NodeID             string   `json:"nodeId,omitempty"`
	Name               string   `json:"name"`
	Hostname           string   `json:"hostname,omitempty"`
	OS                 string   `json:"os,omitempty"`
	Online             *bool    `json:"online,omitempty"`
	ConnectedToControl *bool    `json:"connectedToControl,omitempty"`
	UpdateAvailable    bool     `json:"updateAvailable,omitempty"`
	KeyExpiryDisabled  *bool    `json:"keyExpiryDisabled,omitempty"`
	Expires            string   `json:"expires,omitempty"`
	LastSeen           string   `json:"lastSeen,omitempty"`
	ClientVersion      string   `json:"clientVersion,omitempty"`
	Tags               []string `json:"tags,omitempty"`
	Addresses          []string `json:"addresses,omitempty"`
	Authorized         *bool    `json:"authorized,omitempty"`
}

// IsOnline reports whether the device is currently online.
func (d Device) IsOnline() bool {
	if d.Online != nil {
		return *d.Online
	}
	return d.ConnectedToControl != nil && *d.ConnectedToControl
}

// EffectiveID returns the stable node identifier for reporting.
func (d Device) EffectiveID() string {
	if id := strings.TrimSpace(d.NodeID); id != "" {
		return id
	}
	return strings.TrimSpace(d.ID)
}

// EffectiveHostname returns the device's short hostname, falling back to the
// first DNS label of Name when Hostname is omitted.
func (d Device) EffectiveHostname() string {
	if host := strings.TrimSpace(d.Hostname); host != "" {
		return host
	}
	name := strings.TrimSpace(d.Name)
	if idx := strings.IndexByte(name, '.'); idx > 0 {
		return name[:idx]
	}
	return name
}

// PolicyResponse represents the response from GET /v1/tailscale/policy.
type PolicyResponse struct {
	Policy string `json:"policy"`
	ETag   string `json:"etag"`
	Digest string `json:"digest,omitempty"`
}

// Plan represents chefgroep-auth's tailscale-plan-v1 file format.
type Plan struct {
	Contract     string `json:"contract"`
	Origin       string `json:"origin"`
	ETag         string `json:"etag"`
	PolicyDigest string `json:"policyDigest"`
	Changed      bool   `json:"changed"`
}

// NewClient constructs a validated Auth-proxied Tailscale read client.
func NewClient(cfg ClientConfig) (*Client, error) {
	origin, err := validateOrigin(cfg.Origin)
	if err != nil {
		return nil, err
	}
	token := strings.TrimSpace(cfg.Token)
	if token == "" {
		return nil, errors.New("tailscale drift probe requires a bearer token")
	}
	component := strings.TrimSpace(cfg.Component)
	if component == "" {
		component = defaultComponent
	}
	version := strings.TrimSpace(cfg.Version)
	if version == "" {
		version = defaultVersion
	}
	client, err := httpclient.New(component, version)
	if err != nil {
		return nil, fmt.Errorf("init http client: %w", err)
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = defaultTimeout
	}
	client.Timeout = timeout
	return &Client{
		origin: origin,
		token:  token,
		target: strings.TrimSpace(cfg.Target),
		http:   client,
	}, nil
}

func validateOrigin(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", errors.New("tailscale auth origin is required")
	}
	parsed, err := url.Parse(trimmed)
	if err != nil || parsed.User != nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") {
		return "", errors.New("invalid auth origin: want an absolute http(s) URL without credentials")
	}
	return strings.TrimRight(trimmed, "/"), nil
}

// Devices calls GET /v1/tailscale/devices through chefgroep-auth.
func (c *Client) Devices(ctx context.Context) ([]Device, error) {
	body, err := c.get(ctx, "/v1/tailscale/devices")
	if err != nil {
		return nil, err
	}
	var payload struct {
		Devices []Device `json:"devices"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return nil, fmt.Errorf("decode /v1/tailscale/devices response: %w", err)
	}
	if payload.Devices == nil {
		return nil, errors.New("invalid /v1/tailscale/devices response: missing devices array")
	}
	return payload.Devices, nil
}

// Policy calls GET /v1/tailscale/policy through chefgroep-auth.
func (c *Client) Policy(ctx context.Context) (PolicyResponse, error) {
	body, err := c.get(ctx, "/v1/tailscale/policy")
	if err != nil {
		return PolicyResponse{}, err
	}
	var payload PolicyResponse
	if err := json.Unmarshal(body, &payload); err != nil {
		return PolicyResponse{}, fmt.Errorf("decode /v1/tailscale/policy response: %w", err)
	}
	if strings.TrimSpace(payload.ETag) == "" || payload.Policy == "" {
		return PolicyResponse{}, errors.New("invalid /v1/tailscale/policy response: missing policy or etag")
	}
	return payload, nil
}

func (c *Client) get(ctx context.Context, path string) ([]byte, error) {
	endpoint := c.origin + path
	if c.target != "" {
		endpoint += "?target=" + url.QueryEscape(c.target)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, fmt.Errorf("build GET %s request: %s", path, c.redact(err.Error()))
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Accept", "application/json")

	res, err := c.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("GET %s failed: %s", path, c.redact(err.Error()))
	}
	defer func() { _ = res.Body.Close() }()

	body, err := io.ReadAll(io.LimitReader(res.Body, maxResponseBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read GET %s response: %s", path, c.redact(err.Error()))
	}
	if len(body) > maxResponseBytes {
		return nil, fmt.Errorf("GET %s response exceeds %d bytes", path, maxResponseBytes)
	}
	if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
		snippet := strings.TrimSpace(c.redact(string(body)))
		if len(snippet) > 256 {
			snippet = snippet[:256] + "..."
		}
		if snippet != "" {
			return nil, fmt.Errorf("GET %s returned %s: %s", path, res.Status, snippet)
		}
		return nil, fmt.Errorf("GET %s returned %s", path, res.Status)
	}
	return body, nil
}

func (c *Client) redact(text string) string {
	if c.token == "" {
		return text
	}
	return strings.ReplaceAll(text, c.token, "[REDACTED]")
}
