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
