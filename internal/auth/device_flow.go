package auth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
)

const (
	// DeviceGrantType is the RFC 8628 §3.4 OAuth 2.0 device code grant type.
	DeviceGrantType = "urn:ietf:params:oauth:grant-type:device_code"
	// DefaultAuthIssuer is the default ChefGroep OAuth authorization server.
	DefaultAuthIssuer = "https://auth.chefgroep.online"
	// DefaultAuthResource is the default Orchestra RFC 8707 resource identifier.
	DefaultAuthResource = "https://orchestra.chefgroep.online"
	// DefaultDeviceClientID is the default public client ID for chef-cli device flow.
	DefaultDeviceClientID = "chef-cli"

	defaultDevicePollInterval  = 5 * time.Second
	deviceSlowDownStep         = 5 * time.Second
	oauthMetadataWellKnownPath = "/.well-known/oauth-authorization-server"
)

var (
	// ErrAccessDenied reports that the user denied the device authorization request.
	ErrAccessDenied = errors.New("auth: device authorization denied")
	// ErrDeviceCodeExpired reports that the device code expired before approval.
	ErrDeviceCodeExpired = errors.New("auth: device code expired; run 'chef-cli login' again")
)

// ServerMetadata holds the OAuth 2.0 Authorization Server Metadata fields used
// by RFC 8628 device flow login and RFC 7009 logout revocation.
type ServerMetadata struct {
	Issuer                      string `json:"issuer"`
	DeviceAuthorizationEndpoint string `json:"device_authorization_endpoint"`
	TokenEndpoint               string `json:"token_endpoint"`
	RevocationEndpoint          string `json:"revocation_endpoint"`
}

// DeviceAuthorization is the response from the RFC 8628 device authorization endpoint.
type DeviceAuthorization struct {
	DeviceCode              string
	UserCode                string
	VerificationURI         string
	VerificationURIComplete string
	ExpiresIn               time.Duration
	Interval                time.Duration
}

// DeviceToken is the access token returned after the user approves the device grant.
type DeviceToken struct {
	AccessToken string
	TokenType   string
	ExpiresIn   time.Duration
	Scope       string
}

// DeviceFlowConfig configures a DeviceFlowClient.
type DeviceFlowConfig struct {
	Component    string
	Version      string
	Timeout      time.Duration
	MaxBodyBytes int64
	Client       Doer
	Clock        func() time.Time
	Sleep        func(context.Context, time.Duration) error
}

// DeviceFlowClient executes RFC 8414 discovery, RFC 8628 device authorization
// and polling, and RFC 7009 token revocation.
type DeviceFlowClient struct {
	client       Doer
	timeout      time.Duration
	maxBodyBytes int64
	clock        func() time.Time
	sleep        func(context.Context, time.Duration) error
}

// NewDeviceFlowClient constructs a DeviceFlowClient using internal/httpclient.New
// with redirects disabled when cfg.Client is nil.
func NewDeviceFlowClient(cfg DeviceFlowConfig) (*DeviceFlowClient, error) {
	client := cfg.Client
	if client == nil {
		component := strings.TrimSpace(cfg.Component)
		if component == "" {
			component = "auth"
		}
		ver := strings.TrimSpace(cfg.Version)
		if ver == "" {
			ver = "dev"
		}
		hc, err := httpclient.New(component, ver)
		if err != nil {
			return nil, err
		}
		hc.CheckRedirect = func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		}
		client = hc
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = defaultTokenRequestTimeout
	}
	maxBody := cfg.MaxBodyBytes
	if maxBody <= 0 {
		maxBody = defaultTokenMaxBodyBytes
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}
	sleep := cfg.Sleep
	if sleep == nil {
		sleep = sleepWithContext
	}
	return &DeviceFlowClient{
		client:       client,
		timeout:      timeout,
		maxBodyBytes: maxBody,
		clock:        clock,
		sleep:        sleep,
	}, nil
}

// Discover fetches and validates OAuth 2.0 Authorization Server Metadata from
// /.well-known/oauth-authorization-server on issuer.
func (c *DeviceFlowClient) Discover(ctx context.Context, issuer string) (ServerMetadata, error) {
	metaURL, normalizedIssuer, err := buildDiscoveryURL(issuer)
	if err != nil {
		return ServerMetadata{}, err
	}
	reqCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, metaURL, nil)
	if err != nil {
		return ServerMetadata{}, fmt.Errorf("auth: build discovery request: %w", err)
	}
	req.Header.Set("Accept", "application/json")

	status, raw, err := c.doRead(req)
	if err != nil {
		return ServerMetadata{}, fmt.Errorf("auth: oauth discovery failed: %w", err)
	}
	if status < 200 || status >= 300 {
		return ServerMetadata{}, fmt.Errorf("auth: oauth discovery returned HTTP %d", status)
	}
	var meta ServerMetadata
	if err := json.Unmarshal(raw, &meta); err != nil {
		return ServerMetadata{}, errors.New("auth: malformed oauth discovery metadata")
	}
	if err := validateServerMetadata(meta, normalizedIssuer); err != nil {
		return ServerMetadata{}, err
	}
	return meta, nil
}

// AuthorizeDevice initiates an RFC 8628 device authorization request.
func (c *DeviceFlowClient) AuthorizeDevice(ctx context.Context, endpoint, clientID, resource, scope string) (DeviceAuthorization, error) {
	if err := validateHTTPURL(endpoint, "device_authorization_endpoint"); err != nil {
		return DeviceAuthorization{}, err
	}
	clientID = strings.TrimSpace(clientID)
	if clientID == "" {
		return DeviceAuthorization{}, errors.New("auth: device authorization requires client_id")
	}
	form := url.Values{"client_id": {clientID}}
	if r := strings.TrimSpace(resource); r != "" {
		form.Set("resource", r)
	}
	if s := strings.TrimSpace(scope); s != "" {
		form.Set("scope", s)
	}

	reqCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	status, raw, err := c.postForm(reqCtx, endpoint, form)
	if err != nil {
		return DeviceAuthorization{}, fmt.Errorf("auth: device authorization request failed: %w", err)
	}
	return parseDeviceAuthResponse(status, raw)
}

// PollDeviceToken polls the RFC 8628 token endpoint until the user approves,
// denies, the device code expires, or ctx is canceled.
func (c *DeviceFlowClient) PollDeviceToken(ctx context.Context, endpoint, clientID string, authz DeviceAuthorization) (DeviceToken, error) {
	if err := validateHTTPURL(endpoint, "token_endpoint"); err != nil {
		return DeviceToken{}, err
	}
	clientID = strings.TrimSpace(clientID)
	if clientID == "" {
		return DeviceToken{}, errors.New("auth: device token polling requires client_id")
	}
	if strings.TrimSpace(authz.DeviceCode) == "" {
		return DeviceToken{}, errors.New("auth: device token polling requires device_code")
	}
	if authz.ExpiresIn <= 0 {
		return DeviceToken{}, ErrDeviceCodeExpired
	}

	interval := authz.Interval
	if interval <= 0 {
		interval = defaultDevicePollInterval
	}
	deadline := c.clock().Add(authz.ExpiresIn)

	for {
		if err := ctx.Err(); err != nil {
			return DeviceToken{}, err
		}
		remaining := deadline.Sub(c.clock())
		if remaining <= 0 {
			return DeviceToken{}, ErrDeviceCodeExpired
		}
		wait := min(interval, remaining)
		if err := c.sleep(ctx, wait); err != nil {
			return DeviceToken{}, err
		}
		if !c.clock().Before(deadline) {
			return DeviceToken{}, ErrDeviceCodeExpired
		}

		tok, nextInterval, pending, err := c.pollOnce(ctx, endpoint, clientID, authz.DeviceCode, interval)
		if err != nil {
			return DeviceToken{}, err
		}
		if !pending {
			return tok, nil
		}
		interval = nextInterval
	}
}

// RevokeToken sends an RFC 7009 token revocation request. It never includes
// token in returned errors.
func (c *DeviceFlowClient) RevokeToken(ctx context.Context, endpoint, clientID, token string) error {
	if err := validateHTTPURL(endpoint, "revocation_endpoint"); err != nil {
		return err
	}
	token = strings.TrimSpace(token)
	if token == "" {
		return nil
	}
	form := url.Values{
		"token":           {token},
		"token_type_hint": {"access_token"},
	}
	if cid := strings.TrimSpace(clientID); cid != "" {
		form.Set("client_id", cid)
	}

	reqCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	status, _, err := c.postForm(reqCtx, endpoint, form, token)
	if err != nil {
		return fmt.Errorf("auth: token revocation failed: %s", redactValues(err.Error(), token))
	}
	if status < 200 || status >= 300 {
		return fmt.Errorf("auth: token revocation returned HTTP %d", status)
	}
	return nil
}

func (c *DeviceFlowClient) pollOnce(
	ctx context.Context,
	endpoint, clientID, deviceCode string,
	interval time.Duration,
) (DeviceToken, time.Duration, bool, error) {
	form := url.Values{
		"grant_type":  {DeviceGrantType},
		"device_code": {deviceCode},
		"client_id":   {clientID},
	}
	reqCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	status, raw, err := c.postForm(reqCtx, endpoint, form, deviceCode)
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			if ctx.Err() != nil {
				return DeviceToken{}, interval, false, ctx.Err()
			}
		}
		return DeviceToken{}, interval, false, fmt.Errorf("auth: device token request failed: %s", redactValues(err.Error(), deviceCode))
	}
	return parseDevicePollResponse(status, raw, deviceCode, interval)
}

func (c *DeviceFlowClient) postForm(ctx context.Context, endpoint string, form url.Values, secrets ...string) (int, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return 0, nil, errors.New(redactValues(err.Error(), secrets...))
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	return c.doRead(req, secrets...)
}

func (c *DeviceFlowClient) doRead(req *http.Request, secrets ...string) (int, []byte, error) {
	res, err := c.client.Do(req)
	if err != nil {
		if req.Context().Err() != nil {
			return 0, nil, req.Context().Err()
		}
		return 0, nil, errors.New(redactValues(err.Error(), secrets...))
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode >= 300 && res.StatusCode < 400 {
		return res.StatusCode, nil, fmt.Errorf("endpoint attempted redirect (HTTP %d)", res.StatusCode)
	}
	raw, err := io.ReadAll(io.LimitReader(res.Body, c.maxBodyBytes+1))
	if err != nil {
		return res.StatusCode, nil, errors.New(redactValues(err.Error(), secrets...))
	}
	if int64(len(raw)) > c.maxBodyBytes {
		return res.StatusCode, nil, errors.New("response exceeds configured byte limit")
	}
	return res.StatusCode, raw, nil
}

func buildDiscoveryURL(issuer string) (string, string, error) {
	issuer = strings.TrimRight(strings.TrimSpace(issuer), "/")
	if err := validateHTTPURL(issuer, "issuer"); err != nil {
		return "", "", err
	}
	u, err := url.Parse(issuer)
	if err != nil {
		return "", "", errors.New("auth: invalid issuer URL")
	}
	if u.RawQuery != "" || u.Fragment != "" {
		return "", "", errors.New("auth: issuer URL must not contain query or fragment")
	}
	origin := u.Scheme + "://" + u.Host
	if u.Path == "" {
		return origin + oauthMetadataWellKnownPath, issuer, nil
	}
	return origin + oauthMetadataWellKnownPath + u.Path, issuer, nil
}

func validateServerMetadata(meta ServerMetadata, expectedIssuer string) error {
	if meta.Issuer != "" && strings.TrimRight(meta.Issuer, "/") != expectedIssuer {
		return fmt.Errorf("auth: discovery issuer mismatch")
	}
	if err := validateHTTPURL(meta.DeviceAuthorizationEndpoint, "device_authorization_endpoint"); err != nil {
		return err
	}
	if err := validateHTTPURL(meta.TokenEndpoint, "token_endpoint"); err != nil {
		return err
	}
	if strings.TrimSpace(meta.RevocationEndpoint) != "" {
		if err := validateHTTPURL(meta.RevocationEndpoint, "revocation_endpoint"); err != nil {
			return err
		}
	}
	return nil
}

func validateHTTPURL(raw, field string) error {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return fmt.Errorf("auth: %s is required", field)
	}
	parsed, err := url.Parse(trimmed)
	if err != nil || parsed.Host == "" || parsed.User != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") {
		return fmt.Errorf("auth: %s must be a valid http(s) URL without userinfo", field)
	}
	return nil
}

type deviceAuthWire struct {
	DeviceCode              string `json:"device_code"`
	UserCode                string `json:"user_code"`
	VerificationURI         string `json:"verification_uri"`
	VerificationURIComplete string `json:"verification_uri_complete"`
	ExpiresIn               int64  `json:"expires_in"`
	Interval                int64  `json:"interval"`
	Error                   string `json:"error"`
}

func parseDeviceAuthResponse(status int, raw []byte) (DeviceAuthorization, error) {
	var wire deviceAuthWire
	decodeErr := json.Unmarshal(raw, &wire)
	if status < 200 || status >= 300 {
		if decodeErr == nil && wire.Error != "" {
			return DeviceAuthorization{}, fmt.Errorf("auth: device authorization returned HTTP %d (%s)", status, redactValues(wire.Error, wire.DeviceCode))
		}
		return DeviceAuthorization{}, fmt.Errorf("auth: device authorization returned HTTP %d", status)
	}
	if decodeErr != nil {
		return DeviceAuthorization{}, errors.New("auth: malformed device authorization response")
	}
	if strings.TrimSpace(wire.DeviceCode) == "" || strings.TrimSpace(wire.UserCode) == "" {
		return DeviceAuthorization{}, errors.New("auth: device authorization response missing required codes")
	}
	if err := validateHTTPURL(wire.VerificationURI, "verification_uri"); err != nil {
		return DeviceAuthorization{}, err
	}
	if wire.ExpiresIn <= 0 {
		return DeviceAuthorization{}, errors.New("auth: device authorization response missing positive expires_in")
	}
	interval := defaultDevicePollInterval
	if wire.Interval > 0 {
		interval = clampSeconds(wire.Interval)
	}
	return DeviceAuthorization{
		DeviceCode:              wire.DeviceCode,
		UserCode:                wire.UserCode,
		VerificationURI:         wire.VerificationURI,
		VerificationURIComplete: wire.VerificationURIComplete,
		ExpiresIn:               clampSeconds(wire.ExpiresIn),
		Interval:                interval,
	}, nil
}

type deviceTokenWire struct {
	AccessToken string `json:"access_token"`
	TokenType   string `json:"token_type"`
	ExpiresIn   int64  `json:"expires_in"`
	Scope       string `json:"scope"`
	Error       string `json:"error"`
	Interval    int64  `json:"interval"`
}

func parseDevicePollResponse(
	status int,
	raw []byte,
	deviceCode string,
	interval time.Duration,
) (DeviceToken, time.Duration, bool, error) {
	var wire deviceTokenWire
	decodeErr := json.Unmarshal(raw, &wire)
	if status < 200 || status >= 300 {
		return handleDevicePollError(status, wire, decodeErr, deviceCode, interval)
	}
	if decodeErr != nil {
		return DeviceToken{}, interval, false, errors.New("auth: malformed device token response")
	}
	tok := strings.TrimSpace(wire.AccessToken)
	if tok == "" {
		return DeviceToken{}, interval, false, errors.New("auth: device token response missing access_token")
	}
	if strings.ContainsAny(tok, "\r\n\x00") {
		return DeviceToken{}, interval, false, errors.New("auth: device token response contains control character")
	}
	if wire.ExpiresIn <= 0 {
		return DeviceToken{}, interval, false, errors.New("auth: device token response missing positive expires_in")
	}
	return DeviceToken{
		AccessToken: tok,
		TokenType:   strings.TrimSpace(wire.TokenType),
		ExpiresIn:   clampSeconds(wire.ExpiresIn),
		Scope:       strings.TrimSpace(wire.Scope),
	}, interval, false, nil
}

func handleDevicePollError(
	status int,
	wire deviceTokenWire,
	decodeErr error,
	deviceCode string,
	interval time.Duration,
) (DeviceToken, time.Duration, bool, error) {
	if decodeErr != nil || wire.Error == "" {
		return DeviceToken{}, interval, false, fmt.Errorf("auth: device token endpoint returned HTTP %d", status)
	}
	switch wire.Error {
	case "authorization_pending":
		return DeviceToken{}, interval, true, nil
	case "slow_down":
		next := interval + deviceSlowDownStep
		if wire.Interval > 0 {
			serverInterval := clampSeconds(wire.Interval)
			if serverInterval > next {
				next = serverInterval
			}
		}
		return DeviceToken{}, next, true, nil
	case "access_denied":
		return DeviceToken{}, interval, false, ErrAccessDenied
	case "expired_token":
		return DeviceToken{}, interval, false, ErrDeviceCodeExpired
	default:
		code := redactValues(wire.Error, deviceCode, wire.AccessToken)
		return DeviceToken{}, interval, false, fmt.Errorf("auth: device token endpoint returned HTTP %d (%s)", status, code)
	}
}

func clampSeconds(sec int64) time.Duration {
	const maxSeconds = math.MaxInt64 / int64(time.Second)
	if sec > maxSeconds {
		return time.Duration(maxSeconds) * time.Second
	}
	return time.Duration(sec) * time.Second
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
