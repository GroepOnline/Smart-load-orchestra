package auth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/url"
	"strings"
	"time"
)

const (
	defaultDevicePollInterval = 5 * time.Second
	deviceSlowDownIncrement   = 5 * time.Second
	maxDurationSeconds        = math.MaxInt64 / int64(time.Second)
	maxOAuthDuration          = time.Duration(maxDurationSeconds) * time.Second
)

// DeviceAuthorizationResponse represents an RFC 8628 §3.2 device authorization
// response.
type DeviceAuthorizationResponse struct {
	DeviceCode              string `json:"device_code"`
	UserCode                string `json:"user_code"`
	VerificationURI         string `json:"verification_uri"`
	VerificationURIComplete string `json:"verification_uri_complete,omitempty"`
	ExpiresIn               int64  `json:"expires_in"`
	Interval                int64  `json:"interval,omitempty"`
}

// DeviceLoginConfig configures an RFC 8628 Device Authorization login flow.
type DeviceLoginConfig struct {
	Metadata       AuthorizationServerMetadata
	ClientID       string
	Resource       string
	Scope          string
	Component      string
	Version        string
	Client         Doer
	Clock          func() time.Time
	Sleep          func(ctx context.Context, d time.Duration) error
	OnDevicePrompt func(DeviceAuthorizationResponse) error
}

// LoginDevice executes the RFC 8628 Device Authorization grant and polls
// token_endpoint until approved, denied, expired, or cancelled.
func LoginDevice(ctx context.Context, cfg DeviceLoginConfig) (SessionRecord, error) {
	if err := validateDeviceConfig(cfg); err != nil {
		return SessionRecord{}, err
	}
	doer, err := resolveNoRedirectClient(cfg.Client, cfg.Component, cfg.Version)
	if err != nil {
		return SessionRecord{}, err
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}
	sleepFn := cfg.Sleep
	if sleepFn == nil {
		sleepFn = sleepContext
	}

	authResp, err := requestDeviceAuthorization(ctx, doer, cfg)
	if err != nil {
		return SessionRecord{}, err
	}
	if cfg.OnDevicePrompt != nil {
		if err := cfg.OnDevicePrompt(authResp); err != nil {
			return SessionRecord{}, err
		}
	}
	return pollDeviceToken(ctx, doer, cfg, authResp, clock, sleepFn)
}

func validateDeviceConfig(cfg DeviceLoginConfig) error {
	if strings.TrimSpace(cfg.ClientID) == "" {
		return errors.New("auth: device login requires client_id")
	}
	if err := validateOptionalOAuthURL(cfg.Metadata.DeviceAuthorizationEndpoint, "device_authorization_endpoint", true); err != nil {
		return err
	}
	return validateOptionalOAuthURL(cfg.Metadata.TokenEndpoint, "token_endpoint", true)
}

func requestDeviceAuthorization(ctx context.Context, doer Doer, cfg DeviceLoginConfig) (DeviceAuthorizationResponse, error) {
	form := url.Values{"client_id": {strings.TrimSpace(cfg.ClientID)}}
	if res := strings.TrimSpace(cfg.Resource); res != "" {
		form.Set("resource", res)
	}
	if scope := strings.TrimSpace(cfg.Scope); scope != "" {
		form.Set("scope", scope)
	}
	statusCode, raw, err := postOAuthForm(ctx, doer, cfg.Metadata.DeviceAuthorizationEndpoint, form, defaultOAuthMaxBodyBytes)
	if err != nil {
		return DeviceAuthorizationResponse{}, err
	}
	if statusCode < 200 || statusCode >= 300 {
		var errBody struct {
			Error string `json:"error"`
		}
		if json.Unmarshal(raw, &errBody) == nil && errBody.Error != "" {
			return DeviceAuthorizationResponse{}, fmt.Errorf("auth: device authorization endpoint returned HTTP %d (%s)", statusCode, errBody.Error)
		}
		return DeviceAuthorizationResponse{}, fmt.Errorf("auth: device authorization endpoint returned HTTP %d", statusCode)
	}
	var resp DeviceAuthorizationResponse
	if err := json.Unmarshal(raw, &resp); err != nil {
		return DeviceAuthorizationResponse{}, errors.New("auth: malformed device authorization response")
	}
	resp.DeviceCode = strings.TrimSpace(resp.DeviceCode)
	resp.UserCode = strings.TrimSpace(resp.UserCode)
	resp.VerificationURI = strings.TrimSpace(resp.VerificationURI)
	resp.VerificationURIComplete = strings.TrimSpace(resp.VerificationURIComplete)
	if resp.DeviceCode == "" || resp.UserCode == "" || resp.VerificationURI == "" {
		return DeviceAuthorizationResponse{}, errors.New("auth: device authorization response missing required fields")
	}
	if resp.ExpiresIn <= 0 {
		return DeviceAuthorizationResponse{}, errors.New("auth: device authorization response missing positive expires_in")
	}
	return resp, nil
}

func pollDeviceToken(
	ctx context.Context,
	doer Doer,
	cfg DeviceLoginConfig,
	authResp DeviceAuthorizationResponse,
	clock func() time.Time,
	sleepFn func(context.Context, time.Duration) error,
) (SessionRecord, error) {
	interval := defaultDevicePollInterval
	if authResp.Interval > 0 {
		interval = clampPositiveSeconds(authResp.Interval)
	}
	deadline := clock().Add(clampPositiveSeconds(authResp.ExpiresIn))

	for {
		if !clock().Before(deadline) {
			return SessionRecord{}, errors.New("auth: device authorization code expired before approval")
		}
		wait := min(interval, deadline.Sub(clock()))
		if err := sleepFn(ctx, wait); err != nil {
			return SessionRecord{}, err
		}
		if !clock().Before(deadline) {
			return SessionRecord{}, errors.New("auth: device authorization code expired before approval")
		}
		rec, nextInterval, done, err := pollDeviceTokenOnce(ctx, doer, cfg, authResp.DeviceCode, interval, clock)
		if err != nil {
			return SessionRecord{}, err
		}
		if done {
			return rec, nil
		}
		interval = nextInterval
	}
}

func pollDeviceTokenOnce(
	ctx context.Context,
	doer Doer,
	cfg DeviceLoginConfig,
	deviceCode string,
	interval time.Duration,
	clock func() time.Time,
) (SessionRecord, time.Duration, bool, error) {
	form := url.Values{
		"grant_type":  {DeviceGrantType},
		"device_code": {deviceCode},
		"client_id":   {strings.TrimSpace(cfg.ClientID)},
	}
	if res := strings.TrimSpace(cfg.Resource); res != "" {
		form.Set("resource", res)
	}
	statusCode, raw, err := postOAuthForm(ctx, doer, cfg.Metadata.TokenEndpoint, form, defaultOAuthMaxBodyBytes, deviceCode)
	if err != nil {
		if ctx.Err() != nil {
			return SessionRecord{}, interval, false, ctx.Err()
		}
		if errors.Is(err, errOAuthTransport) {
			return SessionRecord{}, interval, false, nil
		}
		return SessionRecord{}, interval, false, err
	}
	parsed, expiresIn, parseErr := parseInteractiveTokenResponse(statusCode, raw, deviceCode)
	if parseErr == nil {
		now := clock().UTC()
		scope := parsed.Scope
		if scope == "" {
			scope = strings.TrimSpace(cfg.Scope)
		}
		return SessionRecord{
			Issuer:             cfg.Metadata.Issuer,
			Resource:           strings.TrimSpace(cfg.Resource),
			ClientID:           strings.TrimSpace(cfg.ClientID),
			TokenEndpoint:      cfg.Metadata.TokenEndpoint,
			RevocationEndpoint: cfg.Metadata.RevocationEndpoint,
			AccessToken:        parsed.AccessToken,
			RefreshToken:       parsed.RefreshToken,
			TokenType:          parsed.TokenType,
			Scope:              scope,
			ExpiresAt:          now.Add(expiresIn),
			ObtainedAt:         now,
			Flow:               "device",
		}, interval, true, nil
	}
	return handleDevicePollError(parsed, interval, parseErr)
}

func handleDevicePollError(parsed interactiveTokenResponse, interval time.Duration, parseErr error) (SessionRecord, time.Duration, bool, error) {
	switch parsed.Error {
	case "authorization_pending":
		return SessionRecord{}, interval, false, nil
	case "slow_down":
		next := addDurationClamped(interval, deviceSlowDownIncrement)
		if parsed.Interval > 0 {
			if hinted := clampPositiveSeconds(parsed.Interval); hinted > next {
				next = hinted
			}
		}
		return SessionRecord{}, next, false, nil
	case "access_denied":
		return SessionRecord{}, interval, false, errors.New("auth: device authorization was denied by the user")
	case "expired_token":
		return SessionRecord{}, interval, false, errors.New("auth: device authorization code expired before approval")
	default:
		return SessionRecord{}, interval, false, parseErr
	}
}

func clampPositiveSeconds(sec int64) time.Duration {
	if sec <= 0 {
		return 0
	}
	if sec >= maxDurationSeconds {
		return maxOAuthDuration
	}
	return time.Duration(sec) * time.Second
}

func addDurationClamped(base, delta time.Duration) time.Duration {
	if base < 0 {
		base = 0
	}
	if delta > 0 && base > time.Duration(math.MaxInt64)-delta {
		return time.Duration(math.MaxInt64)
	}
	return base + delta
}

func sleepContext(ctx context.Context, d time.Duration) error {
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
