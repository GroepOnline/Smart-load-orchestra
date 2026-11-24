package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
)

const (
	dispatchKind          = "chef.bridge.dispatch"
	dispatchSchemaVersion = "1.0"
	maxResponseBodyBytes  = 4 << 20
	envControlEndpoint    = "CHEF_CONTROL_ENDPOINT"
	envAuthToken          = "CHEF_AUTH_TOKEN"
)

// dispatchBody is the dry-run proposal the bridge POSTs to the configured
// control endpoint. It carries the normalized delivery plus the routing
// decision so the control plane can validate exactly what live traffic
// would have done.
type dispatchBody struct {
	Kind          string        `json:"kind"`
	SchemaVersion string        `json:"schema_version"`
	Repo          string        `json:"repo"`
	Labels        []string      `json:"labels"`
	DeliveryID    string        `json:"delivery_id"`
	Decision      routeDecision `json:"decision"`
}

// dispatchReport is the JSON result of dispatch-dryrun.
type dispatchReport struct {
	Dispatched        bool          `json:"dispatched"`
	DryRun            bool          `json:"dry_run"`
	HTTPStatus        int           `json:"http_status,omitempty"`
	IdempotencyKey    string        `json:"idempotency_key"`
	DispatchReason    string        `json:"dispatch_reason,omitempty"`
	Decision          routeDecision `json:"decision"`
	ResponseBody      string        `json:"response_body,omitempty"`
	ResponseTruncated bool          `json:"response_truncated,omitempty"`
}

func dispatchSkipReason(d routeDecision, mode dispatchMode) string {
	if mode == modeShadow {
		return "shadow_mode"
	}
	return d.Reason
}

// redact removes the bearer token from any text bound for output or
// logs; upstream error bodies must never echo credentials back.
func redact(text, token string) string {
	if token == "" {
		return text
	}
	return strings.ReplaceAll(text, token, "[redacted]")
}

func cmdDispatchDryRun(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	fs := newFlagSet("dispatch-dryrun", stderr)
	policyPath := fs.String("policy", "", "path to the Class-C canary selector policy JSON (required)")
	endpointFlag := fs.String("endpoint", "", "control-plane dispatch endpoint URL (overrides "+envControlEndpoint+")")
	payloadPath := fs.String("payload", "", "path to webhook job JSON payload ('-' reads stdin)")
	repo := fs.String("repo", "", "repository full name (overrides payload)")
	labels := fs.String("labels", "", "comma-separated label names (overrides payload)")
	deliveryID := fs.String("delivery-id", "", "webhook delivery id (overrides payload)")
	timeout := fs.Duration("timeout", 30*time.Second, "HTTP timeout for the dry-run request")
	if code := parseFlags(fs, args); code >= 0 {
		return code
	}
	if fs.NArg() != 0 {
		fmt.Fprintf(stderr, "chef-bridge dispatch-dryrun: unexpected arguments: %v\n", fs.Args())
		return 1
	}
	if *policyPath == "" {
		fmt.Fprintln(stderr, "chef-bridge dispatch-dryrun: --policy is required")
		return 1
	}
	endpoint := *endpointFlag
	if endpoint == "" {
		endpoint = os.Getenv(envControlEndpoint)
	}
	if endpoint == "" {
		fmt.Fprintf(stderr, "chef-bridge dispatch-dryrun: endpoint is required (set --endpoint or %s)\n", envControlEndpoint)
		return 1
	}
	target, err := dispatchURL(endpoint)
	if err != nil {
		fmt.Fprintf(stderr, "chef-bridge dispatch-dryrun: %v\n", err)
		return 1
	}
	policy, err := loadCanaryPolicy(*policyPath)
	if err != nil {
		fmt.Fprintf(stderr, "chef-bridge dispatch-dryrun: %v\n", err)
		return 1
	}
	job, err := resolveJob(fs, *payloadPath, repo, labels, deliveryID, stdin)
	if err != nil {
		fmt.Fprintf(stderr, "chef-bridge dispatch-dryrun: %v\n", err)
		return 1
	}
	decision := policy.decide(job)
	report := dispatchReport{
		DryRun:         true,
		IdempotencyKey: job.DeliveryID,
		Decision:       decision,
	}
	if !decision.Selected || policy.DispatchMode == modeShadow {
		report.DispatchReason = dispatchSkipReason(decision, policy.DispatchMode)
		if err := printJSON(stdout, report); err != nil {
			fmt.Fprintf(stderr, "chef-bridge dispatch-dryrun: %v\n", err)
			return 1
		}
		return 0
	}

	payload, err := json.Marshal(dispatchBody{
		Kind:          dispatchKind,
		SchemaVersion: dispatchSchemaVersion,
		Repo:          job.Repo,
		Labels:        job.Labels,
		DeliveryID:    job.DeliveryID,
		Decision:      decision,
	})
	if err != nil {
		fmt.Fprintf(stderr, "chef-bridge dispatch-dryrun: encode dispatch body: %v\n", err)
		return 1
	}
	req, err := http.NewRequest(http.MethodPost, target, bytes.NewReader(payload))
	if err != nil {
		fmt.Fprintf(stderr, "chef-bridge dispatch-dryrun: build request: %v\n", err)
		return 1
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", job.DeliveryID)
	token := os.Getenv(envAuthToken)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	client, err := httpclient.New("bridge", version)
	if err != nil {
		fmt.Fprintf(stderr, "chef-bridge dispatch-dryrun: %v\n", err)
		return 1
	}
	client.Timeout = *timeout

	report.Dispatched = true
	resp, err := client.Do(req)
	if err != nil {
		fmt.Fprintf(stderr, "chef-bridge dispatch-dryrun: request failed: %v\n", redact(err.Error(), token))
		return 1
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBodyBytes+1))
	if err != nil {
		fmt.Fprintf(stderr, "chef-bridge dispatch-dryrun: read response: %v\n", redact(err.Error(), token))
		return 1
	}
	report.HTTPStatus = resp.StatusCode
	if len(raw) > maxResponseBodyBytes {
		report.ResponseTruncated = true
		raw = raw[:maxResponseBodyBytes]
	}
	report.ResponseBody = redact(string(raw), token)
	if err := printJSON(stdout, report); err != nil {
		fmt.Fprintf(stderr, "chef-bridge dispatch-dryrun: %v\n", err)
		return 1
	}
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		return 1
	}
	return 0
}

// dispatchURL forces dry_run=true onto the operator-supplied endpoint,
// preserving any path and existing query parameters.
func dispatchURL(endpoint string) (string, error) {
	u, err := url.Parse(endpoint)
	if err != nil {
		return "", fmt.Errorf("invalid endpoint URL: %w", err)
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return "", fmt.Errorf("endpoint must be an absolute http(s) URL")
	}
	q := u.Query()
	q.Set("dry_run", "true")
	u.RawQuery = q.Encode()
	return u.String(), nil
}
