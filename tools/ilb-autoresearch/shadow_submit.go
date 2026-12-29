package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
)

const shadowSubmitUserAgent = "chefgroep-exec-ilb-autoresearch/1.0"

// ShadowSubmitConfig controls submission of a verified winning policy to the
// Control Plane shadow ILB endpoint.
type ShadowSubmitConfig struct {
	BaseURL     string
	BearerToken string
	DryRun      bool
	HTTPClient  *http.Client
}

// ShadowSubmitResult records the Control Plane response ETag and status.
type ShadowSubmitResult struct {
	Endpoint string
	ETag     string
	DryRun   bool
}

func resolveBearerToken(flagVal string) string {
	if trimmed := strings.TrimSpace(flagVal); trimmed != "" {
		return trimmed
	}
	return strings.TrimSpace(os.Getenv("CHEF_CONTROL_TOKEN"))
}

// submitShadowPolicy fetches the active PlatformPolicy ETag and stages pol at
// PUT <BaseURL>/v1/control/policy/ilb/shadow with If-Match concurrency checks.
func submitShadowPolicy(ctx context.Context, cfg ShadowSubmitConfig, pol ilb.PolicyConfig) (ShadowSubmitResult, error) {
	baseURL := strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/")
	if baseURL == "" {
		return ShadowSubmitResult{}, fmt.Errorf("submit-shadow-url is required")
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 15 * time.Second}
	}
	token := resolveBearerToken(cfg.BearerToken)

	statusURL := baseURL + "/v1/control/policy/ilb"
	getReq, err := http.NewRequestWithContext(ctx, http.MethodGet, statusURL, nil)
	if err != nil {
		return ShadowSubmitResult{}, fmt.Errorf("build shadow status request: %w", err)
	}
	getReq.Header.Set("User-Agent", shadowSubmitUserAgent)
	if token != "" {
		getReq.Header.Set("Authorization", "Bearer "+token)
	}
	getResp, err := client.Do(getReq)
	if err != nil {
		return ShadowSubmitResult{}, fmt.Errorf("fetch control plane ILB policy status: %w", err)
	}
	getBody, _ := io.ReadAll(io.LimitReader(getResp.Body, 64*1024))
	_ = getResp.Body.Close()
	if getResp.StatusCode != http.StatusOK {
		return ShadowSubmitResult{}, fmt.Errorf("GET %s returned %d: %s", statusURL, getResp.StatusCode, strings.TrimSpace(string(getBody)))
	}
	etag := strings.TrimSpace(getResp.Header.Get("ETag"))
	if etag == "" {
		return ShadowSubmitResult{}, fmt.Errorf("GET %s response missing ETag header", statusURL)
	}

	payload, err := json.Marshal(toCanonicalPolicy(pol))
	if err != nil {
		return ShadowSubmitResult{}, fmt.Errorf("marshal shadow policy: %w", err)
	}
	putURL := baseURL + "/v1/control/policy/ilb/shadow"
	if cfg.DryRun {
		putURL += "?dry_run=true"
	}
	putReq, err := http.NewRequestWithContext(ctx, http.MethodPut, putURL, bytes.NewReader(payload))
	if err != nil {
		return ShadowSubmitResult{}, fmt.Errorf("build shadow stage request: %w", err)
	}
	putReq.Header.Set("Content-Type", "application/json")
	putReq.Header.Set("If-Match", etag)
	putReq.Header.Set("User-Agent", shadowSubmitUserAgent)
	if token != "" {
		putReq.Header.Set("Authorization", "Bearer "+token)
	}
	putResp, err := client.Do(putReq)
	if err != nil {
		return ShadowSubmitResult{}, fmt.Errorf("stage shadow policy: %w", err)
	}
	putBody, _ := io.ReadAll(io.LimitReader(putResp.Body, 64*1024))
	_ = putResp.Body.Close()
	if putResp.StatusCode != http.StatusOK {
		return ShadowSubmitResult{}, fmt.Errorf("PUT %s returned %d: %s", putURL, putResp.StatusCode, strings.TrimSpace(string(putBody)))
	}
	return ShadowSubmitResult{
		Endpoint: putURL,
		ETag:     strings.TrimSpace(putResp.Header.Get("ETag")),
		DryRun:   cfg.DryRun,
	}, nil
}
