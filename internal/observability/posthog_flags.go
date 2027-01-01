package observability

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const (
	maxLocalEvalFlags     = 256
	maxLocalEvalBodyBytes = 2 << 20
)

var allowedPostHogEUHosts = map[string]struct{}{
	"https://eu.i.posthog.com":   {},
	"https://k.chefgroep.online": {},
}

type localFlagRule struct {
	Key               string
	Active            bool
	RolloutPercentage int
}

type postHogFlagSnapshot struct {
	flags map[string]localFlagRule
}

// AITelemetryEvent carries standardized non-PII PostHog LLM Analytics fields.
type AITelemetryEvent struct {
	Model        string
	Provider     string
	InputTokens  int
	OutputTokens int
	LatencySec   float64
	IsError      bool
	TraceID      string
	SpanID       string
	SpanName     string
	Extra        map[string]any
}

func validatePostHogHost(raw string) (string, error) {
	u, err := validateHTTPURL(raw)
	if err != nil {
		return "", err
	}
	if u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/") {
		return "", errors.New("host must be an origin without path, query, or credentials")
	}
	origin := u.Scheme + "://" + u.Host
	if h := u.Hostname(); h == "127.0.0.1" || h == "localhost" || h == "::1" {
		return origin, nil
	}
	if u.Scheme != "https" {
		return "", errors.New("non-loopback PostHog host must use https")
	}
	if _, ok := allowedPostHogEUHosts[origin]; !ok {
		return "", fmt.Errorf("host %q not in PostHog EU allowlist", origin)
	}
	return origin, nil
}

// RefreshFlags fetches local-evaluation feature flag definitions from PostHog EU
// with a bounded timeout and atomically swaps the in-memory snapshot.
func (e *PostHogExporter) RefreshFlags(ctx context.Context) error {
	if e == nil || e.personalAPIKey == "" {
		return nil
	}
	reqCtx, cancel := context.WithTimeout(ctx, e.flagRequestTimeout)
	defer cancel()

	endpoint := e.host + "/api/feature_flag/local_evaluation/?token=" + url.QueryEscape(e.apiKey) + "&send_cohorts=false"
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, endpoint, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+e.personalAPIKey)
	req.Header.Set("Accept", "application/json")

	resp, err := e.client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("observability: posthog local_evaluation HTTP %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxLocalEvalBodyBytes))
	if err != nil {
		return err
	}
	snap, err := parseLocalEvalResponse(body)
	if err != nil {
		return err
	}
	e.flagSnapshot.Store(snap)
	return nil
}

func (e *PostHogExporter) runFlagPoller() {
	defer e.worker.Done()
	_ = e.RefreshFlags(e.flagCtx)
	ticker := time.NewTicker(e.flagPollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-e.flagCtx.Done():
			return
		case <-ticker.C:
			_ = e.RefreshFlags(e.flagCtx)
		}
	}
}

type localEvalWire struct {
	Flags []struct {
		Key     string `json:"key"`
		Active  bool   `json:"active"`
		Deleted bool   `json:"deleted"`
		Filters struct {
			Groups []struct {
				RolloutPercentage *float64 `json:"rollout_percentage"`
			} `json:"groups"`
		} `json:"filters"`
	} `json:"flags"`
}

func parseLocalEvalResponse(body []byte) (*postHogFlagSnapshot, error) {
	var wire localEvalWire
	if err := json.Unmarshal(body, &wire); err != nil {
		return nil, err
	}
	flags := make(map[string]localFlagRule, min(len(wire.Flags), maxLocalEvalFlags))
	for _, f := range wire.Flags {
		if len(flags) >= maxLocalEvalFlags {
			break
		}
		key := strings.TrimSpace(f.Key)
		if key == "" || f.Deleted {
			continue
		}
		pct := 100
		if len(f.Filters.Groups) > 0 && f.Filters.Groups[0].RolloutPercentage != nil {
			raw := int(*f.Filters.Groups[0].RolloutPercentage)
			if raw < 0 {
				raw = 0
			} else if raw > 100 {
				raw = 100
			}
			pct = raw
		}
		flags[key] = localFlagRule{
			Key:               key,
			Active:            f.Active,
			RolloutPercentage: pct,
		}
	}
	return &postHogFlagSnapshot{flags: flags}, nil
}

func localFlagBucket(flagKey, distinctID string) int {
	sum := sha256.Sum256([]byte(flagKey + "." + distinctID))
	return int(binary.BigEndian.Uint64(sum[:8]) % 100)
}

// EvaluateBoolFlag evaluates flagKey locally from the cached snapshot, emits
// $feature_flag_called, and fails open to defaultValue when unconfigured or
// when no snapshot is loaded.
func (e *PostHogExporter) EvaluateBoolFlag(flagKey, distinctID string, defaultValue bool) bool {
	if e == nil || strings.TrimSpace(flagKey) == "" {
		return defaultValue
	}
	result := defaultValue
	source := "default"
	if snap := e.flagSnapshot.Load(); snap != nil {
		if rule, ok := snap.flags[flagKey]; ok {
			source = "local"
			if !rule.Active || rule.RolloutPercentage <= 0 {
				result = false
			} else if rule.RolloutPercentage >= 100 {
				result = true
			} else {
				id := strings.TrimSpace(distinctID)
				if id == "" {
					id = e.distinctID
				}
				result = localFlagBucket(flagKey, id) < rule.RolloutPercentage
			}
		}
	}
	e.Capture(EventFeatureFlagCalled, map[string]any{
		"$feature_flag":          flagKey,
		"$feature_flag_response": result,
		"flag_source":            source,
	})
	return result
}

// CaptureAIEvent emits a scrubbed PostHog LLM Analytics event ($ai_generation,
// $ai_span, or $ai_trace) with standardized non-PII properties.
func (e *PostHogExporter) CaptureAIEvent(eventName string, ev AITelemetryEvent) {
	if e == nil {
		return
	}
	switch eventName {
	case EventAIGeneration, EventAISpan, EventAITrace:
	default:
		e.dropped.Add(1)
		return
	}
	props := make(map[string]any, 10)
	for k, v := range ev.Extra {
		if strings.Contains(strings.ToLower(k), "prompt") || strings.Contains(strings.ToLower(k), "completion") {
			continue
		}
		props[k] = v
	}
	if ev.Model != "" {
		props["$ai_model"] = ev.Model
	}
	if ev.Provider != "" {
		props["$ai_provider"] = ev.Provider
	}
	if ev.InputTokens >= 0 {
		props["$ai_input_tokens"] = ev.InputTokens
	}
	if ev.OutputTokens >= 0 {
		props["$ai_output_tokens"] = ev.OutputTokens
	}
	if ev.LatencySec >= 0 {
		props["$ai_latency"] = ev.LatencySec
	}
	props["$ai_is_error"] = ev.IsError
	if ev.TraceID != "" {
		props["$ai_trace_id"] = ev.TraceID
	}
	if ev.SpanID != "" {
		props["$ai_span_id"] = ev.SpanID
	}
	if ev.SpanName != "" {
		props["$ai_span_name"] = ev.SpanName
	}
	e.Capture(eventName, props)
}
