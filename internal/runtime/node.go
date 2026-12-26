package runtime

import (
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/controlendpoint"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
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
	// Endpoints is the ordered Class-C control_endpoints[] list: the first
	// endpoint that answers wins, and only a transport failure (no HTTP
	// response at all) falls through to the next one. A status response —
	// including 5xx — is authoritative and is never retried elsewhere, so a
	// fence mismatch or a validation error is reported instead of hidden.
	// RequestTimeout is a budget for the whole call, so the fallback cannot
	// multiply it by the number of endpoints.
	Endpoints   []string
	SystemID    string
	Token       string
	TokenSource auth.TokenSource
	Version     string
	// MaxResponseBytes bounds every node-plane response body the client
	// reads. node-v1.yaml defines no response-size limit, so the bound is
	// Class-C data (PlatformPolicy limits[] "node_response_body") and must be
	// supplied by the caller.
	MaxResponseBytes int64
	// RequestTimeout bounds the whole node-plane call, including every
	// endpoint attempt and reading the response body, so a stalled control
	// plane cannot hang a heartbeat or lease renewal past the self-fence
	// window even when the caller's context carries no deadline. It is
	// Class-C timer data (derived from the RuntimePolicy heartbeat/self-fence
	// budget) and must be supplied by the caller.
	RequestTimeout time.Duration
}

// NodeClient calls the /v1/node/* plane. Every request carries
// User-Agent: chefgroep-exec-runner/<version> via internal/httpclient, a
// bearer token, an Idempotency-Key and application/problem+json error
// decoding. Redirects are never followed so the bearer token cannot leak to a
// different origin.
type NodeClient struct {
	endpoints     []string
	sysID         string
	tokens        auth.TokenSource
	maxResponse   int64
	timeout       time.Duration
	version       string
	client        doer
	idem          func() (string, error)
	idemNamespace string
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
	hc.CheckRedirect = func(_ *http.Request, _ []*http.Request) error {
		return http.ErrUseLastResponse
	}
	idemNamespace, err := randomIdemKey()
	if err != nil {
		return nil, fmt.Errorf("runtime: idempotency namespace: %w", err)
	}
	return &NodeClient{
		endpoints:     endpoints,
		sysID:         cfg.SystemID,
		tokens:        tokens,
		maxResponse:   cfg.MaxResponseBytes,
		timeout:       cfg.RequestTimeout,
		version:       cfg.Version,
		client:        hc,
		idem:          randomIdemKey,
		idemNamespace: idemNamespace,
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
	Capacity       Capacity `json:"capacity"`
	AvailableSlots int64    `json:"available_slots"`
}

// validate mirrors the node-v1 Heartbeat schema minimums (cpu_millis >= 1,
// memory_bytes >= 1, disk_bytes >= 0, available_slots >= 0) so a runner with
// nonsensical capacity fails locally instead of after a 422 round trip.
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
	ID                 string  `json:"id"`
	SchemaVersion      string  `json:"schema_version"`
	Revision           int64   `json:"revision"`
	CreatedAt          string  `json:"created_at"`
	UpdatedAt          string  `json:"updated_at"`
	JobID              string  `json:"job_id"`
	SystemID           string  `json:"system_id"`
	FenceToken         int64   `json:"fence_token"`
	LeaseExpiresAtMs   int64   `json:"lease_expires_at_ms"`
	CancelRequested    bool    `json:"cancel_requested,omitempty"`
	HandoffMode        string  `json:"handoff_mode"`
	IsolationClass     string  `json:"isolation_class"`
	EstimatedUnits     int64   `json:"estimated_units"`
	MeasuredUsage      int64   `json:"measured_usage"`
	MeasuredDurationMS *int64  `json:"measured_duration_ms,omitempty"`
	LogComplete        *bool   `json:"log_complete,omitempty"`
	ExecutorDigest     *string `json:"executor_digest,omitempty"`
	State              string  `json:"state"`
}

// AttemptJob is the exact execution identity exposed for a live claimed or
// running attempt. It is input provenance for local derivation, never a
// credential or result.
type AttemptJob struct {
	JobID             string                    `json:"job_id"`
	SourceID          string                    `json:"source_id"`
	ProfileID         string                    `json:"profile_id"`
	TrustTier         string                    `json:"trust_tier"`
	HandoffMode       string                    `json:"handoff_mode"`
	CancelRequested   bool                      `json:"cancel_requested,omitempty"`
	Impact            domain.JobImpact          `json:"impact"`
	ToolchainBindings []domain.ToolchainBinding `json:"toolchain_bindings,omitempty"`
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
}

// Presign mirrors the node Presign schema returned by
// POST /v1/node/attempts/{attId}/artifacts/presign.
type Presign struct {
	URL       string    `json:"url"`
	ExpiresAt time.Time `json:"expires_at"`
}

// Completion is the POST /v1/node/attempts/{attId}/complete request body.
type Completion struct {
	ExitCode           int64   `json:"exit_code"`
	CompletionID       string  `json:"completion_id"`
	MeasuredUsage      *int64  `json:"measured_usage,omitempty"`
	MeasuredDurationMS *int64  `json:"measured_duration_ms,omitempty"`
	LogComplete        *bool   `json:"log_complete,omitempty"`
	ExecutorDigest     *string `json:"executor_digest,omitempty"`
	OutcomeClass       *string `json:"outcome_class,omitempty"`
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
