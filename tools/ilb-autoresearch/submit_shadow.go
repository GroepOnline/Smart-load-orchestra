package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
)

const autoresearchUserAgent = "chefgroep-exec-ilb-autoresearch/1.0"

type shadowSubmitConfig struct {
	baseURL               string
	ifMatch               string
	bearerToken           string
	dryRun                bool
	minObservations       int64
	minObservationWindowS int64
}

func submitShadowPolicy(ctx context.Context, client *http.Client, cfg shadowSubmitConfig, pol ilb.PolicyConfig) (controlsvc.ILBPolicyStatus, string, error) {
	base := strings.TrimRight(strings.TrimSpace(cfg.baseURL), "/")
	if base == "" {
		return controlsvc.ILBPolicyStatus{}, "", fmt.Errorf("submit-shadow-url must not be empty")
	}
	if client == nil {
		client = &http.Client{Timeout: 15 * time.Second}
	}
	etag := strings.TrimSpace(cfg.ifMatch)
	if etag == "" {
		fetched, err := fetchILBPolicyETag(ctx, client, base, cfg.bearerToken)
		if err != nil {
			return controlsvc.ILBPolicyStatus{}, "", err
		}
		etag = fetched
	}

	payload := controlsvc.StageShadowILBPolicyRequest{
		Policy:                pol,
		MinObservations:       cfg.minObservations,
		MinObservationWindowS: cfg.minObservationWindowS,
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return controlsvc.ILBPolicyStatus{}, "", fmt.Errorf("marshal shadow policy request: %w", err)
	}

	target := base + "/v1/control/policy/ilb/shadow"
	if cfg.dryRun {
		target += "?dry_run=true"
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, target, bytes.NewReader(body))
	if err != nil {
		return controlsvc.ILBPolicyStatus{}, "", fmt.Errorf("create shadow submit request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("If-Match", etag)
	req.Header.Set("User-Agent", autoresearchUserAgent)
	if tok := strings.TrimSpace(cfg.bearerToken); tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}

	resp, err := client.Do(req)
	if err != nil {
		return controlsvc.ILBPolicyStatus{}, "", fmt.Errorf("submit shadow policy to %s: %w", target, err)
	}
	defer func() { _ = resp.Body.Close() }()
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusOK {
		return controlsvc.ILBPolicyStatus{}, "", fmt.Errorf("submit shadow policy HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(respBody)))
	}
	var status controlsvc.ILBPolicyStatus
	if err := json.Unmarshal(respBody, &status); err != nil {
		return controlsvc.ILBPolicyStatus{}, "", fmt.Errorf("decode shadow submit response: %w", err)
	}
	return status, resp.Header.Get("ETag"), nil
}

func fetchILBPolicyETag(ctx context.Context, client *http.Client, baseURL, bearerToken string) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/v1/control/policy/ilb", nil)
	if err != nil {
		return "", fmt.Errorf("create policy status request: %w", err)
	}
	req.Header.Set("User-Agent", autoresearchUserAgent)
	if tok := strings.TrimSpace(bearerToken); tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	resp, err := client.Do(req)
	if err != nil {
		return "", fmt.Errorf("fetch policy ETag: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return "", fmt.Errorf("fetch policy ETag HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	etag := strings.TrimSpace(resp.Header.Get("ETag"))
	if etag == "" {
		return "", fmt.Errorf("control plane policy status response missing ETag header")
	}
	return etag, nil
}
