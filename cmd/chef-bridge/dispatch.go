package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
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
	return parseControlOptions("dispatch-dryrun", args, true, stderr)
}

func parseControlOptions(command string, args []string, forceDryRun bool, stderr io.Writer) (dispatchOptions, int) {
	fs := newFlagSet(command, stderr)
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
	timeout := fs.Duration("timeout", 30*time.Second, "HTTP timeout for the control-plane request")
	if code := parseFlags(fs, args); code >= 0 {
		return opts, code
	}
	if fs.NArg() != 0 {
		warn(stderr, "chef-bridge %s: unexpected arguments: %v\n", command, fs.Args())
		return opts, 1
	}
	if *policyPath == "" {
		warn(stderr, "chef-bridge %s: --policy is required\n", command)
		return opts, 1
	}
	endpoint := *endpointFlag
	if endpoint == "" {
		endpoint = os.Getenv(envControlEndpoint)
	}
	if endpoint == "" {
		warn(stderr, "chef-bridge %s: endpoint is required (set --endpoint or %s)\n", command, envControlEndpoint)
		return opts, 1
	}
	target, err := controlEndpointURL(endpoint, forceDryRun)
	if err != nil {
		warn(stderr, "chef-bridge %s: %v\n", command, redactUserInfo(err.Error()))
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

// controlResponse is the bounded, redacted response retained in operator
// reports. ResponseBody contains no bearer token or URL userinfo.
type controlResponse struct {
	status    int
	body      string
	truncated bool
}

func newControlClient(timeout time.Duration) (*httpclient.Client, error) {
	client, err := httpclient.New("bridge", version)
	if err != nil {
		return nil, err
	}
	client.Timeout = timeout
	client.CheckRedirect = func(_ *http.Request, _ []*http.Request) error {
		return http.ErrUseLastResponse
	}
	return client, nil
}

type bridgeOAuthCacheKey struct {
	tokenURL, clientID, secret, secretFile, keyFile, keyID, dpopKeyFile, method, resource, scope string
}

var (
	bridgeTokenMu    sync.Mutex
	bridgeTokenKey   bridgeOAuthCacheKey
	bridgeTokenCache auth.TokenSource
)

func bridgeTokenSource() (auth.TokenSource, error) {
	tokenURL := strings.TrimSpace(os.Getenv(auth.EnvAuthTokenURL))
	if tokenURL == "" {
		return auth.NewStaticTokenSource(os.Getenv(envAuthToken)), nil
	}
	key := bridgeOAuthCacheKey{
		tokenURL:    tokenURL,
		clientID:    os.Getenv(auth.EnvAuthClientID),
		secret:      os.Getenv(auth.EnvAuthClientSecret),
		secretFile:  os.Getenv(auth.EnvAuthClientSecretFile),
		keyFile:     os.Getenv(auth.EnvAuthPrivateKeyFile),
		keyID:       os.Getenv(auth.EnvAuthPrivateKeyID),
		dpopKeyFile: os.Getenv(auth.EnvAuthDPoPKeyFile),
		method:      os.Getenv(auth.EnvAuthMethod),
		resource:    os.Getenv(auth.EnvAuthResource),
		scope:       os.Getenv(auth.EnvAuthScope),
	}
	bridgeTokenMu.Lock()
	defer bridgeTokenMu.Unlock()
	if bridgeTokenCache != nil && bridgeTokenKey == key {
		return bridgeTokenCache, nil
	}
	ts, err := auth.NewTokenSourceFromEnv(auth.TokenSourceEnvOptions{
		Component: "bridge",
		Version:   version,
	})
	if err != nil {
		return nil, err
	}
	bridgeTokenKey = key
	bridgeTokenCache = ts
	return ts, nil
}

func redactBridgeText(ts auth.TokenSource, value, token string) string {
	return redact(auth.RedactTokenSource(ts, value, token), token)
}

// getControlJSON reads one bounded JSON document from a control-plane endpoint
// with the same bridge identity and auth boundary as admission POSTs. Redirects
// are never followed, so a 3xx cannot carry the bearer token to another origin.
func getControlJSON(ctx context.Context, command, target string, client *httpclient.Client, stderr io.Writer) (controlResponse, error) {
	ts, err := bridgeTokenSource()
	if err != nil {
		warn(stderr, "chef-bridge %s: init auth token source: %v\n", command, err)
		return controlResponse{}, err
	}
	resp, usedToken, err := auth.DoWithAuthRetry(ctx, ts, func(tok string) (*http.Request, error) {
		req, reqErr := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
		if reqErr != nil {
			return nil, reqErr
		}
		if tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
		return req, nil
	}, client.Do)
	if err != nil {
		warn(stderr, "chef-bridge %s: control request failed: %v\n", command, redactBridgeText(ts, err.Error(), usedToken))
		return controlResponse{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBodyBytes+1))
	if err != nil {
		warn(stderr, "chef-bridge %s: read control response: %v\n", command, redactBridgeText(ts, err.Error(), usedToken))
		return controlResponse{}, err
	}
	out := controlResponse{status: resp.StatusCode}
	if len(raw) > maxResponseBodyBytes {
		out.truncated = true
		raw = raw[:maxResponseBodyBytes]
	}
	out.body = redactBridgeText(ts, string(raw), usedToken)
	return out, nil
}

func sendControlMutationJSON(ctx context.Context, command, method, target string, payload any, configure func(*http.Request), client *httpclient.Client, stderr io.Writer) (controlResponse, error) {
	rawPayload, err := json.Marshal(payload)
	if err != nil {
		warn(stderr, "chef-bridge %s: encode control request body: %v\n", command, err)
		return controlResponse{}, err
	}
	ts, err := bridgeTokenSource()
	if err != nil {
		warn(stderr, "chef-bridge %s: init auth token source: %v\n", command, err)
		return controlResponse{}, err
	}
	resp, usedToken, err := auth.DoWithAuthRetry(ctx, ts, func(tok string) (*http.Request, error) {
		req, reqErr := http.NewRequestWithContext(ctx, method, target, bytes.NewReader(rawPayload))
		if reqErr != nil {
			return nil, reqErr
		}
		req.Header.Set("Content-Type", "application/json")
		configure(req)
		if tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
		return req, nil
	}, client.Do)
	if err != nil {
		warn(stderr, "chef-bridge %s: control request failed: %v\n", command, redactBridgeText(ts, err.Error(), usedToken))
		return controlResponse{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBodyBytes+1))
	if err != nil {
		warn(stderr, "chef-bridge %s: read control response: %v\n", command, redactBridgeText(ts, err.Error(), usedToken))
		return controlResponse{}, err
	}
	out := controlResponse{status: resp.StatusCode}
	if len(raw) > maxResponseBodyBytes {
		out.truncated = true
		raw = raw[:maxResponseBodyBytes]
	}
	out.body = redactBridgeText(ts, string(raw), usedToken)
	return out, nil
}

// postControlJSON posts one JSON payload to a control-plane endpoint with the
// shared bridge HTTP identity, auth header and bounded/redacted response
// handling. Errors written to stderr are redacted before they leave the process.
func postControlJSON(ctx context.Context, command, target string, payload any, idempotencyKey string, client *httpclient.Client, stderr io.Writer) (controlResponse, error) {
	return sendControlMutationJSON(ctx, command, http.MethodPost, target, payload, func(req *http.Request) {
		req.Header.Set("Idempotency-Key", idempotencyKey)
	}, client, stderr)
}

// sendDispatch posts the dry-run body and fills the response fields of report.
func sendDispatch(opts dispatchOptions, job webhookJob, decision routeDecision, report *dispatchReport, stderr io.Writer) (int, error) {
	payload := dispatchBody{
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
	}
	report.Dispatched = true
	idempotencyKey := job.DeliveryID
	if idempotencyKey == "" {
		idempotencyKey = admissionIdempotencyKey(job)
		report.IdempotencyKey = idempotencyKey
	}
	client, err := newControlClient(opts.timeout)
	if err != nil {
		warn(stderr, "chef-bridge dispatch-dryrun: %v\n", err)
		return 0, err
	}
	resp, err := postControlJSON(context.Background(), "dispatch-dryrun", opts.target, payload, idempotencyKey, client, stderr)
	report.HTTPStatus = resp.status
	report.ResponseBody = resp.body
	report.ResponseTruncated = resp.truncated
	if err != nil {
		return 0, err
	}
	return resp.status, nil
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

// controlEndpointURL validates the operator-supplied endpoint and optionally
// forces dry_run=true onto it, preserving any path and existing query parameters.
func controlEndpointURL(endpoint string, forceDryRun bool) (string, error) {
	u, err := url.Parse(endpoint)
	if err != nil {
		return "", fmt.Errorf("invalid endpoint URL: %w", err)
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return "", fmt.Errorf("endpoint must be an absolute http(s) URL")
	}
	if forceDryRun {
		q := u.Query()
		q.Set("dry_run", "true")
		u.RawQuery = q.Encode()
	}
	return u.String(), nil
}

// dispatchURL forces dry_run=true onto the operator-supplied endpoint.
func dispatchURL(endpoint string) (string, error) {
	return controlEndpointURL(endpoint, true)
}
