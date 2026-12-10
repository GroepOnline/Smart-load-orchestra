package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
)

const (
	dispatchKind          = "chef.bridge.dispatch"
	dispatchSchemaVersion = "1.1"
	maxResponseBodyBytes  = 4 << 20
	envControlEndpoint    = "CHEF_CONTROL_ENDPOINT"
	envAuthToken          = "CHEF_AUTH_TOKEN"
)

// dispatchBody is the dry-run proposal the bridge POSTs to the configured
// control endpoint. It carries the normalized delivery plus the routing
// decision so the control plane can validate exactly what live traffic
// would have done.
type dispatchBody struct {
	Kind           string        `json:"kind"`
	SchemaVersion  string        `json:"schema_version"`
	Repo           string        `json:"repo"`
	Labels         []string      `json:"labels"`
	DeliveryID     string        `json:"delivery_id"`
	HeadSHA        string        `json:"head_sha,omitempty"`
	CurrentHeadSHA string        `json:"current_head_sha,omitempty"`
	Workflow       string        `json:"workflow,omitempty"`
	JobName        string        `json:"job_name,omitempty"`
	Decision       routeDecision `json:"decision"`
}

// dispatchReport is the JSON result of dispatch-dryrun. Dispatched means
// "a dry-run request attempt was initiated" (set just before the HTTP
// round trip); a failed request still reports dispatched=true with a
// non-2xx HTTPStatus omitted and the error on stderr, so consumers must
// treat dispatched as "attempted", never "delivered".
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

// urlUserInfoRe matches scheme://user:password@ (any non-empty userinfo
// before the last @ of the authority) so that error strings produced by
// net/http and url.Parse never echo embedded credentials.
var urlUserInfoRe = regexp.MustCompile(`([a-zA-Z][a-zA-Z0-9+.-]*://)[^@/\s]*@`)

// redactUserInfo strips URL userinfo (user:pass@host) from operator- and
// net/http-supplied error text.
func redactUserInfo(text string) string {
	if !strings.Contains(text, "://") || !strings.Contains(text, "@") {
		return text
	}
	return urlUserInfoRe.ReplaceAllString(text, "${1}[redacted]@")
}

// redact removes the bearer token and any URL userinfo (user:pass@host)
// from text bound for output or logs; upstream error bodies and net/http
// error strings must never echo credentials back.
func redact(text, token string) string {
	text = redactUserInfo(text)
	if token == "" {
		return text
	}
	return strings.ReplaceAll(text, token, "[redacted]")
}

func cmdDispatchDryRun(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	opts, code := parseDispatchOptions(args, stderr)
	if code >= 0 {
		return code
	}
	policy, err := loadCanaryPolicy(opts.policyPath)
	if err != nil {
		warn(stderr, "chef-bridge dispatch-dryrun: %v\n", err)
		return 1
	}
	job, err := resolveJob(opts.fs, opts.payloadPath, &opts.repo, &opts.labels, &opts.deliveryID, &opts.headSHA, &opts.currentHeadSHA, &opts.workflow, &opts.jobName, stdin)
	if err != nil {
		warn(stderr, "chef-bridge dispatch-dryrun: %v\n", err)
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
		return printDispatchReport(stdout, stderr, report, 0)
	}
	status, err := sendDispatch(opts, job, decision, &report, stderr)
	if err != nil {
		return 1
	}
	return printDispatchReport(stdout, stderr, report, status)
}

// dispatchOptions holds the parsed dispatch-dryrun flags.
type dispatchOptions struct {
	fs             *flag.FlagSet
	policyPath     string
	target         string
	payloadPath    string
	repo           string
	labels         string
	deliveryID     string
	headSHA        string
	currentHeadSHA string
	workflow       string
	jobName        string
	timeout        time.Duration
}

// parseDispatchOptions parses flags and enforces the required ones. A non-negative
// return code means the caller should exit with it.
func parseDispatchOptions(args []string, stderr io.Writer) (dispatchOptions, int) {
	fs := newFlagSet("dispatch-dryrun", stderr)
	opts := dispatchOptions{fs: fs}
	policyPath := fs.String("policy", "", "path to the Class-C canary selector policy JSON (required)")
	endpointFlag := fs.String("endpoint", "", "control-plane dispatch endpoint URL (overrides "+envControlEndpoint+")")
	payloadPath := fs.String("payload", "", "path to webhook job JSON payload ('-' reads stdin)")
	repo := fs.String("repo", "", "repository full name (overrides payload)")
	labels := fs.String("labels", "", "comma-separated label names (overrides payload)")
	deliveryID := fs.String("delivery-id", "", "webhook delivery id (overrides payload)")
	headSHA := fs.String("head-sha", "", "commit SHA the webhook job ran for (overrides payload)")
	currentHeadSHA := fs.String("current-head-sha", "", "current branch head SHA used for stale-commit admission (overrides payload)")
	workflow := fs.String("workflow", "", "workflow display name (overrides payload)")
	jobName := fs.String("job", "", "workflow job display name (overrides payload)")
	timeout := fs.Duration("timeout", 30*time.Second, "HTTP timeout for the dry-run request")
	if code := parseFlags(fs, args); code >= 0 {
		return opts, code
	}
	if fs.NArg() != 0 {
		warn(stderr, "chef-bridge dispatch-dryrun: unexpected arguments: %v\n", fs.Args())
		return opts, 1
	}
	if *policyPath == "" {
		warn(stderr, "chef-bridge dispatch-dryrun: --policy is required\n")
		return opts, 1
	}
	endpoint := *endpointFlag
	if endpoint == "" {
		endpoint = os.Getenv(envControlEndpoint)
	}
	if endpoint == "" {
		warn(stderr, "chef-bridge dispatch-dryrun: endpoint is required (set --endpoint or %s)\n", envControlEndpoint)
		return opts, 1
	}
	target, err := dispatchURL(endpoint)
	if err != nil {
		warn(stderr, "chef-bridge dispatch-dryrun: %v\n", redactUserInfo(err.Error()))
		return opts, 1
	}
	opts.policyPath = *policyPath
	opts.target = target
	opts.payloadPath = *payloadPath
	opts.repo = *repo
	opts.labels = *labels
	opts.deliveryID = *deliveryID
	opts.headSHA = *headSHA
	opts.currentHeadSHA = *currentHeadSHA
	opts.workflow = *workflow
	opts.jobName = *jobName
	opts.timeout = *timeout
	return opts, -1
}

// sendDispatch posts the dry-run body and fills the response fields of report.
func sendDispatch(opts dispatchOptions, job webhookJob, decision routeDecision, report *dispatchReport, stderr io.Writer) (int, error) {
	payload, err := json.Marshal(dispatchBody{
		Kind:           dispatchKind,
		SchemaVersion:  dispatchSchemaVersion,
		Repo:           job.Repo,
		Labels:         job.Labels,
		DeliveryID:     job.DeliveryID,
		HeadSHA:        job.HeadSHA,
		CurrentHeadSHA: job.CurrentHeadSHA,
		Workflow:       job.Workflow,
		JobName:        job.JobName,
		Decision:       decision,
	})
	if err != nil {
		warn(stderr, "chef-bridge dispatch-dryrun: encode dispatch body: %v\n", err)
		return 0, err
	}
	req, err := http.NewRequest(http.MethodPost, opts.target, bytes.NewReader(payload))
	if err != nil {
		warn(stderr, "chef-bridge dispatch-dryrun: build request: %v\n", err)
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", job.DeliveryID)
	token := os.Getenv(envAuthToken)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	client, err := httpclient.New("bridge", version)
	if err != nil {
		warn(stderr, "chef-bridge dispatch-dryrun: %v\n", err)
		return 0, err
	}
	client.Timeout = opts.timeout
	report.Dispatched = true
	resp, err := client.Do(req)
	if err != nil {
		warn(stderr, "chef-bridge dispatch-dryrun: request failed: %v\n", redact(err.Error(), token))
		return 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBodyBytes+1))
	if err != nil {
		warn(stderr, "chef-bridge dispatch-dryrun: read response: %v\n", redact(err.Error(), token))
		return 0, err
	}
	report.HTTPStatus = resp.StatusCode
	if len(raw) > maxResponseBodyBytes {
		report.ResponseTruncated = true
		raw = raw[:maxResponseBodyBytes]
	}
	report.ResponseBody = redact(string(raw), token)
	return resp.StatusCode, nil
}

// printDispatchReport renders the report and maps the HTTP status to an exit code.
func printDispatchReport(stdout, stderr io.Writer, report dispatchReport, status int) int {
	if err := printJSON(stdout, report); err != nil {
		warn(stderr, "chef-bridge dispatch-dryrun: %v\n", err)
		return 1
	}
	if status != 0 && (status < http.StatusOK || status >= http.StatusMultipleChoices) {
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
