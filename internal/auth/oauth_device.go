package auth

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

	"github.com/GroepOnline/Smart-load-orchestra/internal/tokenlifecycle"
)

const (
	deviceGrantType           = "urn:ietf:params:oauth:grant-type:device_code"
	defaultDevicePollInterval = 5 * time.Second
	maxDevicePollIntervalSec  = int64(time.Hour / time.Second)
)

// DevicePrompt contains the user-facing verification details returned by
// POST /oauth/device_authorization (RFC 8628).
type DevicePrompt struct {
	UserCode                string
	VerificationURI         string
	VerificationURIComplete string
	ExpiresIn               time.Duration
}

type deviceAuthorizationResponse struct {
	DeviceCode              string `json:"device_code"`
	UserCode                string `json:"user_code"`
	VerificationURI         string `json:"verification_uri"`
	VerificationURIComplete string `json:"verification_uri_complete"`
	ExpiresIn               int64  `json:"expires_in"`
	Interval                int64  `json:"interval"`
	Error                   string `json:"error"`
}

// LoginDevice executes an RFC 8628 Device Authorization Grant against the
// authorization server.
func LoginDevice(ctx context.Context, rawCfg InteractiveOAuthConfig) (*SessionCredentials, error) {
	cfg, err := rawCfg.normalized()
	if err != nil {
		return nil, err
	}
	deviceResp, err := requestDeviceAuthorization(ctx, cfg)
	if err != nil {
		return nil, err
	}
	if cfg.OnDevicePrompt != nil {
		prompt := DevicePrompt{
			UserCode:                deviceResp.UserCode,
			VerificationURI:         deviceResp.VerificationURI,
			VerificationURIComplete: deviceResp.VerificationURIComplete,
			ExpiresIn:               tokenlifecycle.ClampExpiresIn(deviceResp.ExpiresIn),
		}
		if err := cfg.OnDevicePrompt(prompt); err != nil {
			return nil, err
		}
	}
	interval := defaultDevicePollInterval
	if deviceResp.Interval > 0 {
		interval = clampDevicePollInterval(deviceResp.Interval)
	}
	deadline := cfg.Clock().Add(tokenlifecycle.ClampExpiresIn(deviceResp.ExpiresIn))
	return pollDeviceToken(ctx, cfg, deviceResp.DeviceCode, interval, deadline)
}

func requestDeviceAuthorization(ctx context.Context, cfg InteractiveOAuthConfig) (*deviceAuthorizationResponse, error) {
	form := url.Values{"client_id": {cfg.ClientID}}
	if cfg.Resource != "" {
		form.Set("resource", cfg.Resource)
	}
	if cfg.Scope != "" {
		form.Set("scope", cfg.Scope)
	}
	reqCtx, cancel := context.WithTimeout(ctx, cfg.Timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, cfg.Issuer+"/oauth/device_authorization", strings.NewReader(form.Encode()))
	if err != nil {
		return nil, fmt.Errorf("auth: build device authorization request: %w", err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	res, err := cfg.Client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("auth: device authorization request failed: %w", err)
	}
	defer func() { _ = res.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(res.Body, defaultTokenMaxBodyBytes+1))
	if err != nil {
		return nil, fmt.Errorf("auth: read device authorization response: %w", err)
	}
	if int64(len(raw)) > defaultTokenMaxBodyBytes {
		return nil, errors.New("auth: device authorization response exceeds byte limit")
	}
	return parseDeviceAuthorizationResponse(res.StatusCode, raw)
}

func parseDeviceAuthorizationResponse(statusCode int, raw []byte) (*deviceAuthorizationResponse, error) {
	var parsed deviceAuthorizationResponse
	decodeErr := json.Unmarshal(raw, &parsed)
	if statusCode < 200 || statusCode >= 300 {
		if decodeErr == nil && parsed.Error != "" {
			return nil, fmt.Errorf("auth: device authorization failed with HTTP %d (%s)", statusCode, parsed.Error)
		}
		return nil, fmt.Errorf("auth: device authorization failed with HTTP %d", statusCode)
	}
	if decodeErr != nil || strings.TrimSpace(parsed.DeviceCode) == "" || strings.TrimSpace(parsed.UserCode) == "" || strings.TrimSpace(parsed.VerificationURI) == "" {
		return nil, errors.New("auth: malformed device authorization response")
	}
	if parsed.ExpiresIn <= 0 {
		return nil, errors.New("auth: device authorization response missing positive expires_in")
	}
	return &parsed, nil
}

func pollDeviceToken(ctx context.Context, cfg InteractiveOAuthConfig, deviceCode string, interval time.Duration, deadline time.Time) (*SessionCredentials, error) {
	for {
		if !cfg.Clock().Before(deadline) {
			return nil, errors.New("auth: device authorization code expired")
		}
		if err := cfg.Sleep(ctx, interval); err != nil {
			return nil, err
		}
		if !cfg.Clock().Before(deadline) {
			return nil, errors.New("auth: device authorization code expired")
		}
		form := url.Values{
			"grant_type":  {deviceGrantType},
			"device_code": {deviceCode},
			"client_id":   {cfg.ClientID},
		}
		creds, retryErr, nextInterval, err := tryDeviceTokenExchange(ctx, cfg, form, deviceCode)
		if err != nil {
			return nil, err
		}
		if creds != nil {
			return creds, nil
		}
		switch retryErr {
		case "authorization_pending":
		case "slow_down":
			if nextInterval > 0 {
				interval = nextInterval
			} else {
				interval += defaultDevicePollInterval
				maxInterval := time.Duration(maxDevicePollIntervalSec) * time.Second
				if interval > maxInterval {
					interval = maxInterval
				}
			}
		default:
			return nil, fmt.Errorf("auth: device authorization failed (%s)", retryErr)
		}
	}
}

func tryDeviceTokenExchange(ctx context.Context, cfg InteractiveOAuthConfig, form url.Values, deviceCode string) (*SessionCredentials, string, time.Duration, error) {
	reqCtx, cancel := context.WithTimeout(ctx, cfg.Timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, cfg.Issuer+"/oauth/token", strings.NewReader(form.Encode()))
	if err != nil {
		return nil, "", 0, fmt.Errorf("auth: build device token request: %s", tokenlifecycle.RedactValues(err.Error(), deviceCode))
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	res, err := cfg.Client.Do(req)
	if err != nil {
		return nil, "", 0, fmt.Errorf("auth: device token request failed: %s", tokenlifecycle.RedactValues(err.Error(), deviceCode))
	}
	defer func() { _ = res.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(res.Body, defaultTokenMaxBodyBytes+1))
	if err != nil {
		return nil, "", 0, fmt.Errorf("auth: read device token response: %s", tokenlifecycle.RedactValues(err.Error(), deviceCode))
	}
	if int64(len(raw)) > defaultTokenMaxBodyBytes {
		return nil, "", 0, errors.New("auth: device token response exceeds byte limit")
	}
	if res.StatusCode == http.StatusBadRequest {
		var errBody struct {
			Error    string `json:"error"`
			Interval int64  `json:"interval"`
		}
		if json.Unmarshal(raw, &errBody) == nil && errBody.Error != "" {
			switch errBody.Error {
			case "authorization_pending", "slow_down":
				var nextInterval time.Duration
				if errBody.Interval > 0 {
					nextInterval = clampDevicePollInterval(errBody.Interval)
				}
				return nil, errBody.Error, nextInterval, nil
			default:
				return nil, "", 0, fmt.Errorf("auth: device token exchange failed (%s)", errBody.Error)
			}
		}
	}
	parsed, err := parseInteractiveTokenResponse(res.StatusCode, raw, func(text string, extra ...string) string {
		all := append([]string{deviceCode}, extra...)
		return tokenlifecycle.RedactValues(text, all...)
	})
	if err != nil {
		return nil, "", 0, err
	}
	return buildSessionCredentials(cfg, parsed), "", 0, nil
}

func clampDevicePollInterval(seconds int64) time.Duration {
	if seconds <= 0 {
		return defaultDevicePollInterval
	}
	if seconds > maxDevicePollIntervalSec {
		return time.Duration(maxDevicePollIntervalSec) * time.Second
	}
	return time.Duration(seconds) * time.Second
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
