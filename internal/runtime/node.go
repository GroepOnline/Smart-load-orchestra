package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/controlendpoint"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/runtime/keyedcache"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/httpclient"
	"github.com/coder/websocket"
)

// doer is satisfied by the *http.Client returned by httpclient.New; keeping it
// an interface avoids naming the banned net/http client type at this layer.
type doer interface {
	Do(req *http.Request) (*http.Response, error)
}

// NodeClientConfig configures a runner's control-plane client. Token is the
// node bearer JWT (a Class-B trust root): it is sent on every request and
// never logged or embedded in URLs.
type NodeClientConfig struct {
	// Endpoints is the ordered Class-C control_endpoints[] list; only transport
	// failures fall through to the next endpoint. RequestTimeout bounds the call.
	Endpoints   []string
	SystemID    string
	Token       string
	TokenSource auth.TokenSource
	Version     string
	// MaxResponseBytes bounds every node-plane response body (Class-C limit).
	MaxResponseBytes int64
	// MaxArtifactUploadBytes optionally bounds artifact spooling (0 disables).
	MaxArtifactUploadBytes int64
	// RequestTimeout bounds the entire node-plane call (Class-C timer).
	RequestTimeout time.Duration
}

// NodeClient calls the /v1/node/* plane. Every request carries
// User-Agent: chefgroep-exec-runner/<version> via internal/httpclient, a
// bearer token, an Idempotency-Key and application/problem+json error
// decoding. Redirects are never followed so the bearer token cannot leak to a
// different origin.
type NodeClient struct {
	endpoints         []string
	sysID             string
	tokens            auth.TokenSource
	maxResponse       int64
	maxArtifactUpload int64
	timeout           time.Duration
	version           string
	client            doer
	// dial defaults to httpclient.Dial; tests may wrap it to inspect dialCtx.
	dial          func(ctx context.Context, wsURL, component, version string, subprotocols ...string) (*websocket.Conn, *http.Response, error)
	idem          func() (string, error)
	idemNamespace string
}

func (c *NodeClient) KeyedCacheClient() (keyedcache.Plane, keyedcache.TransferClient) {
	return keyedcache.NewNodePlane(c.do, c.client, c.timeout, c.maxResponse)
}

// NewNodeClient validates cfg and builds the client.
func NewNodeClient(cfg NodeClientConfig) (*NodeClient, error) {
	endpoints, err := normalizeEndpoints(cfg.Endpoints)
	if err != nil {
		return nil, err
	}
	if err := validatePathID("system id", cfg.SystemID); err != nil {
		return nil, err
	}
	tokens := cfg.TokenSource
	if tokens == nil {
		if err := validateBearerToken(cfg.Token); err != nil {
			return nil, err
		}
		tokens = auth.NewStaticTokenSource(cfg.Token)
	}
	if cfg.MaxResponseBytes < 1 {
		return nil, fmt.Errorf("runtime: node max response bytes must be >= 1 (got %d)", cfg.MaxResponseBytes)
	}
	if cfg.MaxArtifactUploadBytes < 0 {
		return nil, fmt.Errorf("runtime: node max artifact upload bytes must be >= 0 (got %d)", cfg.MaxArtifactUploadBytes)
	}
	if cfg.RequestTimeout <= 0 {
		return nil, fmt.Errorf("runtime: node request timeout must be positive (got %s)", cfg.RequestTimeout)
	}
	// httpclient.New is the single User-Agent validator: it only accepts a
	// Version matching ^[A-Za-z0-9][A-Za-z0-9._+-]*$, so CR/LF header injection
	// is refused here (pinned by TestNodeClientConfigValidation).
	hc, err := httpclient.New("runner", cfg.Version)
	if err != nil {
		return nil, err
	}
	hc.CheckRedirect = func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse }
	idemNamespace, err := randomIdemKey()
	if err != nil {
		return nil, fmt.Errorf("runtime: idempotency namespace: %w", err)
	}
	return &NodeClient{
		endpoints:         endpoints,
		sysID:             cfg.SystemID,
		tokens:            tokens,
		maxResponse:       cfg.MaxResponseBytes,
		maxArtifactUpload: cfg.MaxArtifactUploadBytes,
		timeout:           cfg.RequestTimeout,
		version:           cfg.Version,
		client:            hc,
		dial:              httpclient.Dial,
		idem:              randomIdemKey,
		idemNamespace:     idemNamespace,
	}, nil
}

// normalizeEndpoints validates the ordered control-plane endpoints and strips
// trailing slashes.
func normalizeEndpoints(raw []string) ([]string, error) {
	if len(raw) == 0 {
		return nil, errors.New("runtime: at least one control endpoint is required")
	}
	out := make([]string, 0, len(raw))
	for _, candidate := range raw {
		endpoint, err := controlendpoint.Validate(candidate)
		if err != nil {
			return nil, fmt.Errorf("runtime: invalid control endpoint %q: %w", candidate, err)
		}
		out = append(out, endpoint)
	}
	return out, nil
}

// validateBearerToken refuses a token that cannot be sent as a single header
// value. The transport would reject it later; failing at construction keeps
// the failure next to the misconfiguration instead of a request error.
func validateBearerToken(token string) error {
	if token == "" {
		return errors.New("runtime: node token is required")
	}
	if strings.ContainsAny(token, "\r\n\x00") {
		return errors.New("runtime: node token contains a control character")
	}
	return nil
}

// Capacity mirrors the capacity object shared by Enrollment and Heartbeat.
type Capacity struct {
	CPUMillis   int64 `json:"cpu_millis"`
	MemoryBytes int64 `json:"memory_bytes"`
	DiskBytes   int64 `json:"disk_bytes,omitempty"`
}

// Heartbeat is the POST /v1/node/{sysId}/heartbeat request body.
type Heartbeat struct {
	Capacity           Capacity `json:"capacity"`
	AvailableSlots     int64    `json:"available_slots"`
	CPUAvg10Micro      *int64   `json:"cpu_avg10_micro,omitempty"`
	MemoryAvg10Micro   *int64   `json:"memory_avg10_micro,omitempty"`
	IOAvg10Micro       *int64   `json:"io_avg10_micro,omitempty"`
	AsOfMs             *int64   `json:"as_of_ms,omitempty"`
	CachedImageDigests []string `json:"cached_image_digests,omitempty"`
}

// validate mirrors the node-v1 Heartbeat schema minimums (cpu_millis >= 1,
// memory_bytes >= 1, disk_bytes >= 0, available_slots >= 0, optional
// all-or-none PSI fields, and bounded sha256 cached_image_digests) so a runner
// with nonsensical capacity or telemetry fails locally instead of after a 422
// round trip.
func (h Heartbeat) validate() error {
	switch {
	case h.Capacity.CPUMillis < 1:
		return fmt.Errorf("runtime: heartbeat cpu_millis must be >= 1 (got %d)", h.Capacity.CPUMillis)
	case h.Capacity.MemoryBytes < 1:
		return fmt.Errorf("runtime: heartbeat memory_bytes must be >= 1 (got %d)", h.Capacity.MemoryBytes)
	case h.Capacity.DiskBytes < 0:
		return fmt.Errorf("runtime: heartbeat disk_bytes must be >= 0 (got %d)", h.Capacity.DiskBytes)
	case h.AvailableSlots < 0:
		return fmt.Errorf("runtime: heartbeat available_slots must be >= 0 (got %d)", h.AvailableSlots)
	}
	if err := h.validatePSI(); err != nil {
		return err
	}
	return h.validateCachedImages()
}

func (h Heartbeat) validatePSI() error {
	present := 0
	for _, ptr := range []*int64{h.CPUAvg10Micro, h.MemoryAvg10Micro, h.IOAvg10Micro, h.AsOfMs} {
		if ptr != nil {
			present++
		}
	}
	if present == 0 {
		return nil
	}
	if present != 4 {
		return errors.New("runtime: heartbeat PSI fields must all be set together")
	}
	for _, item := range []struct {
		name string
		val  int64
	}{
		{"cpu_avg10_micro", *h.CPUAvg10Micro},
		{"memory_avg10_micro", *h.MemoryAvg10Micro},
		{"io_avg10_micro", *h.IOAvg10Micro},
	} {
		if item.val < 0 || item.val > psiPercentMicroMax {
			return fmt.Errorf("runtime: heartbeat %s must be in [0,%d] (got %d)", item.name, psiPercentMicroMax, item.val)
		}
	}
	if *h.AsOfMs < 1 || *h.AsOfMs > psiSafeInt64Max {
		return fmt.Errorf("runtime: heartbeat as_of_ms must be in [1,%d] (got %d)", psiSafeInt64Max, *h.AsOfMs)
	}
	return nil
}

// validateFenceToken enforces the node-v1 X-Fence-Token minimum (>= 1).
func validateFenceToken(fenceToken int64) error {
	if fenceToken < 1 {
		return fmt.Errorf("runtime: fence token must be >= 1 (got %d)", fenceToken)
	}
	return nil
}

// Attempt mirrors the node Attempt schema returned by claim, renew and
// complete.
type Attempt struct {
	ID                 string            `json:"id"`
	SchemaVersion      string            `json:"schema_version"`
	Revision           int64             `json:"revision"`
	CreatedAt          string            `json:"created_at"`
	UpdatedAt          string            `json:"updated_at"`
	JobID              string            `json:"job_id"`
	SystemID           string            `json:"system_id"`
	FenceToken         int64             `json:"fence_token"`
	LeaseExpiresAtMs   int64             `json:"lease_expires_at_ms"`
	CancelRequested    bool              `json:"cancel_requested,omitempty"`
	HandoffMode        string            `json:"handoff_mode"`
	IsolationClass     string            `json:"isolation_class"`
	EstimatedUnits     int64             `json:"estimated_units"`
	MeasuredUsage      int64             `json:"measured_usage"`
	MeasuredDurationMS *int64            `json:"measured_duration_ms,omitempty"`
	LogComplete        *bool             `json:"log_complete,omitempty"`
	ExecutorDigest     *string           `json:"executor_digest,omitempty"`
	Outputs            map[string]string `json:"outputs,omitempty"`
	State              string            `json:"state"`
}

// AttemptJob is the exact execution identity exposed for a live claimed or
// running attempt. It is input provenance for local derivation, never a
// credential or result.
type AttemptJob struct {
	JobID                 string                            `json:"job_id"`
	SourceID              string                            `json:"source_id"`
	ProfileID             string                            `json:"profile_id"`
	TrustTier             string                            `json:"trust_tier"`
	HandoffMode           string                            `json:"handoff_mode"`
	CancelRequested       bool                              `json:"cancel_requested,omitempty"`
	Resources             *domain.Resources                 `json:"resources,omitempty"`
	CachePolicy           string                            `json:"cache_policy,omitempty"`
	Cache                 *AttemptCacheConfig               `json:"cache,omitempty"`
	IsolationSpec         map[string]any                    `json:"isolation_spec,omitempty"`
	RunnerImageMaxAgeDays int64                             `json:"runner_image_max_age_days,omitempty"`
	ServiceRefs           []string                          `json:"service_refs,omitempty"`
	ServiceTemplates      map[string]domain.ServiceTemplate `json:"service_templates,omitempty"`
	DependsOn             []domain.JobDependency            `json:"depends_on,omitempty"`
	Impact                domain.JobImpact                  `json:"impact"`
	ToolchainBindings     []domain.ToolchainBinding         `json:"toolchain_bindings,omitempty"`
	TriggerContext        *domain.TriggerContext            `json:"trigger_context,omitempty"`
	ResolvedOutputs       *domain.ResolvedJobOutputs        `json:"resolved_outputs,omitempty"`
	Services              []domain.ServiceContainer         `json:"services,omitempty"`
}

// Credentials mirrors the node Credentials schema returned by
// POST /v1/node/attempts/{attId}/credentials.
type Credentials struct {
	SecretRef string    `json:"secret_ref"`
	Token     string    `json:"token"`
	ExpiresAt time.Time `json:"expires_at"`
}

// PresignRequest is the POST /v1/node/attempts/{attId}/artifacts/presign body.
type PresignRequest struct {
	ArtifactPath string `json:"artifact_path"`
	Method       string `json:"method"`
	SHA256       string `json:"sha256,omitempty"`
	SizeBytes    *int64 `json:"size_bytes,omitempty"`
}

// UpstreamArtifactRequest mirrors POST /v1/node/attempts/{attId}/artifacts/upstream.
type UpstreamArtifactRequest struct {
	UpstreamJobID string `json:"upstream_job_id"`
	ArtifactPath  string `json:"artifact_path"`
}

// UpstreamArtifactDownload mirrors one matched upstream artifact download entry.
type UpstreamArtifactDownload struct {
	UpstreamJobID     string    `json:"upstream_job_id"`
	UpstreamAttemptID string    `json:"upstream_attempt_id"`
	ArtifactPath      string    `json:"artifact_path"`
	URL               string    `json:"url"`
	ExpiresAt         time.Time `json:"expires_at"`
	SHA256            string    `json:"sha256,omitempty"`
	SizeBytes         int64     `json:"size_bytes,omitempty"`
}

// UpstreamArtifactDownloadsResponse mirrors the response of PresignUpstreamArtifacts.
type UpstreamArtifactDownloadsResponse struct {
	Items []UpstreamArtifactDownload `json:"items"`
}

// Presign mirrors the node Presign schema returned by
// POST /v1/node/attempts/{attId}/artifacts/presign.
type Presign struct {
	URL       string            `json:"url"`
	ExpiresAt time.Time         `json:"expires_at"`
	Headers   map[string]string `json:"headers,omitempty"`
	UploadID  string            `json:"upload_id,omitempty"`
}

// Completion is the POST /v1/node/attempts/{attId}/complete request body.
type Completion struct {
	ExitCode           int64                         `json:"exit_code"`
	CompletionID       string                        `json:"completion_id"`
	MeasuredUsage      *int64                        `json:"measured_usage,omitempty"`
	MeasuredDurationMS *int64                        `json:"measured_duration_ms,omitempty"`
	LogComplete        *bool                         `json:"log_complete,omitempty"`
	ExecutorDigest     *string                       `json:"executor_digest,omitempty"`
	OutcomeClass       *string                       `json:"outcome_class,omitempty"`
	CacheTelemetry     *domain.AttemptCacheTelemetry `json:"cache_telemetry,omitempty"`
	Outputs            map[string]string             `json:"outputs,omitempty"`
	Summary            string                        `json:"summary,omitempty"`
	Annotations        []domain.AttemptAnnotation    `json:"annotations,omitempty"`
}

type claimRequest struct {
	AttemptID string `json:"attempt_id"`
}

type logBatchRequest struct {
	Offset   int64    `json:"offset"`
	Messages []string `json:"messages"`
}

// Problem mirrors the RFC 9457 problem document returned on errors.
type Problem struct {
	Type     string `json:"type"`
	Title    string `json:"title"`
	Status   int    `json:"status"`
	Detail   string `json:"detail,omitempty"`
	Instance string `json:"instance,omitempty"`
	Code     string `json:"code,omitempty"`
}

// APIError is a non-2xx node-plane response.
type APIError struct {
	Status  int
	Problem Problem
}

func (e *APIError) Error() string {
	if e.Problem.Title != "" {
		return fmt.Sprintf("runtime: node API %d: %s", e.Status, e.Problem.Title)
	}
	return fmt.Sprintf("runtime: node API %d", e.Status)
}

// Heartbeat posts capacity and slot availability; expected status 202.
func (c *NodeClient) Heartbeat(ctx context.Context, hb Heartbeat) error {
	if err := hb.validate(); err != nil {
		return err
	}
	return c.do(ctx, http.MethodPost, "/v1/node/"+c.sysID+"/heartbeat", hb, nil, http.StatusAccepted, nil)
}

type Ticket struct {
	ExpiresAt time.Time `json:"expires_at"`
	Ticket    string    `json:"ticket"`
}

// IssueTicket mints the short-lived one-time ticket used to upgrade the node
// channel. The bearer JWT authorizes issuance; the ticket itself authorizes
// exactly one websocket upgrade.
func (c *NodeClient) IssueTicket(ctx context.Context) (Ticket, error) {
	var ticket Ticket
	err := c.do(ctx, http.MethodPost, "/v1/node/"+c.sysID+"/ws-ticket", nil, &ticket, http.StatusOK, nil)
	return ticket, err
}

// OpenOfferChannel mints a ticket and opens the node channel with endpoint
// fallback. The ticket is carried as a WebSocket subprotocol, never in a URL.
func (c *NodeClient) OpenOfferChannel(ctx context.Context) (*websocket.Conn, error) {
	callCtx, cancelCall := context.WithTimeout(ctx, c.timeout)
	defer cancelCall()
	ticket, err := c.IssueTicket(callCtx)
	if err != nil {
		return nil, fmt.Errorf("runtime: issue node channel ticket: %w", err)
	}
	failures := make([]error, 0, len(c.endpoints))
	for i, endpoint := range c.endpoints {
		wsURL, err := websocketEndpoint(endpoint, "/v1/node/"+c.sysID+"/channel?protocol=2")
		if err != nil {
			return nil, err
		}
		dialCtx, cancelDial := endpointAttemptContext(callCtx, c.timeout, len(c.endpoints)-i)
		conn, res, err := c.dial(dialCtx, wsURL, "runner", c.version, "ticket."+ticket.Ticket)
		cancelDial()
		if res != nil && res.Body != nil {
			_ = res.Body.Close()
		}
		if err == nil {
			return conn, nil
		}
		if res != nil {
			return nil, fmt.Errorf("runtime: node channel rejected with HTTP %d", res.StatusCode)
		}
		failures = append(failures, fmt.Errorf("%s: %w", endpoint, err))
		if callCtx.Err() != nil {
			break
		}
	}
	return nil, fmt.Errorf("runtime: node channel unavailable: %w", errors.Join(failures...))
}

// WaitOffer reads one offer frame and returns the offered attempt ID. The
// channel schema carries a typed payload object; unknown or malformed frames
// are errors rather than silent scheduler guesses.
func WaitOffer(ctx context.Context, conn *websocket.Conn) (string, error) {
	typ, raw, err := conn.Read(ctx)
	if err != nil {
		return "", err
	}
	if typ != websocket.MessageText {
		return "", errors.New("runtime: node channel frame is not text")
	}
	var frame struct {
		Type    string `json:"type"`
		Payload struct {
			Attempt struct {
				ID string `json:"id"`
			} `json:"attempt"`
		} `json:"payload"`
	}
	if err := json.Unmarshal(raw, &frame); err != nil {
		return "", fmt.Errorf("runtime: decode node channel frame: %w", err)
	}
	if frame.Type != "offer" || frame.Payload.Attempt.ID == "" {
		return "", errors.New("runtime: node channel frame is not an offer")
	}
	return frame.Payload.Attempt.ID, nil
}

// ClaimLease claims an offered attempt; expected status 200 with the Attempt.
func (c *NodeClient) ClaimLease(ctx context.Context, attemptID string) (Attempt, error) {
	if err := validatePathID("attempt id", attemptID); err != nil {
		return Attempt{}, err
	}
	var att Attempt
	err := c.do(ctx, http.MethodPost, "/v1/node/"+c.sysID+"/leases/claim",
		claimRequest{AttemptID: attemptID}, &att, http.StatusOK, nil)
	return att, err
}

// GetAttemptJob reads the canonical job impact for a live lease holder;
// expected status 200. This GET does not carry an Idempotency-Key because it
// is not a mutation.
func (c *NodeClient) GetAttemptJob(ctx context.Context, attemptID string) (AttemptJob, error) {
	if err := validatePathID("attempt id", attemptID); err != nil {
		return AttemptJob{}, err
	}
	var out AttemptJob
	err := c.doRead(ctx, http.MethodGet, "/v1/node/attempts/"+attemptID+"/job", &out, http.StatusOK)
	if err != nil {
		return AttemptJob{}, err
	}
	if out.JobID == "" || out.SourceID == "" || out.ProfileID == "" || out.TrustTier == "" || out.HandoffMode == "" {
		return AttemptJob{}, errors.New("runtime: attempt job response missing canonical execution identity")
	}
	if err := domain.ValidateEntityID(domain.KindJob, out.JobID); err != nil {
		return AttemptJob{}, fmt.Errorf("runtime: attempt job response job id: %w", err)
	}
	if err := domain.ValidateEntityID(domain.KindSource, out.SourceID); err != nil {
		return AttemptJob{}, fmt.Errorf("runtime: attempt job response source id: %w", err)
	}
	if err := domain.ValidateEntityID(domain.KindExecutionProfile, out.ProfileID); err != nil {
		return AttemptJob{}, fmt.Errorf("runtime: attempt job response profile id: %w", err)
	}
	if !domain.HandoffMode(out.HandoffMode).Valid() {
		return AttemptJob{}, fmt.Errorf("runtime: attempt job response invalid handoff mode %q", out.HandoffMode)
	}
	return out, nil
}
