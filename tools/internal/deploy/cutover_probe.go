package deploy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

const maxReadyzBodyBytes = 64 * 1024

// HTTPBodyProber performs HTTP GET requests and returns both status code and response body.
type HTTPBodyProber interface {
	GetBody(ctx context.Context, url string) (int, []byte, error)
}

// GetBody sends a GET request without following redirects and returns the HTTP status code and bounded body.
func (p DefaultHTTPProber) GetBody(ctx context.Context, targetURL string) (int, []byte, error) {
	var client http.Client
	if p.Client != nil {
		client = *p.Client
	} else {
		client.Timeout = defaultProbeTimeout
	}
	client.CheckRedirect = noRedirect
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("User-Agent", sloDeployUserAgent)
	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxReadyzBodyBytes))
	if err != nil {
		return resp.StatusCode, nil, fmt.Errorf("read probe body: %w", err)
	}
	return resp.StatusCode, body, nil
}

type readyzIdentityPayload struct {
	Status    string `json:"status"`
	Color     string `json:"color"`
	Version   string `json:"version"`
	TargetSHA string `json:"target_sha"`
}

func parseAndVerifyReadyzIdentity(body []byte, wantColor, wantVersion, wantSHA string) (readyzIdentityPayload, error) {
	if len(strings.TrimSpace(string(body))) == 0 {
		return readyzIdentityPayload{}, errors.New("empty /readyz response body; cannot verify deployment identity")
	}
	var payload readyzIdentityPayload
	if err := json.Unmarshal(body, &payload); err != nil {
		return readyzIdentityPayload{}, fmt.Errorf("decode /readyz response body: %w", err)
	}
	payload.Status = strings.TrimSpace(payload.Status)
	payload.Color = strings.ToLower(strings.TrimSpace(payload.Color))
	payload.Version = strings.TrimSpace(payload.Version)
	payload.TargetSHA = strings.ToLower(strings.TrimSpace(payload.TargetSHA))

	if !strings.EqualFold(payload.Status, "ok") {
		return payload, fmt.Errorf("/readyz reported non-ok status %q", payload.Status)
	}
	wantColorNorm := strings.ToLower(strings.TrimSpace(wantColor))
	if payload.Color == "" || payload.Color != wantColorNorm {
		return payload, fmt.Errorf("/readyz color %q != expected standby color %q", payload.Color, wantColorNorm)
	}
	wantVersionNorm := strings.TrimSpace(wantVersion)
	if payload.Version == "" || payload.Version != wantVersionNorm {
		return payload, fmt.Errorf("/readyz version %q != expected %q", payload.Version, wantVersionNorm)
	}
	wantSHANorm := strings.ToLower(strings.TrimSpace(wantSHA))
	if payload.TargetSHA == "" || payload.TargetSHA != wantSHANorm {
		return payload, fmt.Errorf("/readyz target_sha %q != expected %q", payload.TargetSHA, wantSHANorm)
	}
	return payload, nil
}

func (d *BlueGreenDeployer) probePostCutover(
	ctx context.Context,
	cfg RolloutConfig,
	profile EnvironmentProfile,
	standbyColor string,
) ([]ProbeResult, bool) {
	liveURL, err := resolveLiveProbeURL(cfg, profile)
	if err != nil {
		return []ProbeResult{{
			Name:       probeNameLiveCutover,
			URL:        strings.TrimSpace(cfg.LiveProbeURL),
			StatusCode: 0,
			Passed:     false,
			Error:      err.Error(),
		}}, false
	}
	bodyProber, ok := d.prober().(HTTPBodyProber)
	if !ok {
		return []ProbeResult{{
			Name:       probeNameLiveCutover,
			URL:        liveURL,
			StatusCode: 0,
			Passed:     false,
			Error:      "configured HTTPProber does not support reading /readyz identity body",
		}}, false
	}
	attempts := cfg.ProbeAttempts
	if attempts <= 0 {
		attempts = defaultProbeAttempts
	}
	interval := cfg.ProbeInterval
	if interval <= 0 {
		interval = defaultProbeInterval
	}
	res := d.probePostCutoverWithRetry(ctx, bodyProber, liveURL, standbyColor, cfg.Manifest.Version, cfg.Manifest.TargetSHA, attempts, interval)
	return []ProbeResult{res}, res.Passed
}

func (d *BlueGreenDeployer) probePostCutoverWithRetry(
	ctx context.Context,
	prober HTTPBodyProber,
	targetURL string,
	wantColor string,
	wantVersion string,
	wantSHA string,
	attempts int,
	interval time.Duration,
) ProbeResult {
	var last ProbeResult
	for i := range attempts {
		status, body, err := prober.GetBody(ctx, targetURL)
		last = ProbeResult{
			Name:       probeNameLiveCutover,
			URL:        targetURL,
			StatusCode: status,
		}
		if err != nil {
			last.Error = err.Error()
		} else if status != http.StatusOK {
			last.Error = fmt.Sprintf("unexpected HTTP status %d", status)
		} else {
			identity, verifyErr := parseAndVerifyReadyzIdentity(body, wantColor, wantVersion, wantSHA)
			if verifyErr != nil {
				last.Error = verifyErr.Error()
			} else {
				last.Passed = true
				last.VerifiedColor = identity.Color
				last.VerifiedVersion = identity.Version
				last.VerifiedTargetSHA = identity.TargetSHA
				return last
			}
		}
		if i+1 < attempts {
			d.sleep(interval)
		}
	}
	return last
}
