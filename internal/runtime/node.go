package runtime

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/controlendpoint"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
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
	ticket, err := c.IssueTicket(ctx)
	if err != nil {
		return nil, fmt.Errorf("runtime: issue node channel ticket: %w", err)
	}
	dialParentCtx, cancelDialParent := context.WithTimeout(ctx, c.timeout)
	defer cancelDialParent()
	failures := make([]error, 0, len(c.endpoints))
	for i, endpoint := range c.endpoints {
		wsURL, err := websocketEndpoint(endpoint, "/v1/node/"+c.sysID+"/channel")
		if err != nil {
			return nil, err
		}
		dialCtx, cancelDial := endpointAttemptContext(dialParentCtx, c.timeout, len(c.endpoints)-i)
		conn, res, err := httpclient.Dial(dialCtx, wsURL, "runner", c.version, "ticket."+ticket.Ticket)
		cancelDial()
		if err == nil {
			return conn, nil
		}
		if res != nil {
			return nil, fmt.Errorf("runtime: node channel rejected with HTTP %d", res.StatusCode)
		}
		failures = append(failures, fmt.Errorf("%s: %w", endpoint, err))
		if dialParentCtx.Err() != nil {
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

// RenewLease renews the attempt lease under the presented fence token;
// expected status 200 with the refreshed Attempt.
func (c *NodeClient) RenewLease(ctx context.Context, attemptID string, fenceToken int64) (Attempt, error) {
	if err := validatePathID("attempt id", attemptID); err != nil {
		return Attempt{}, err
	}
	if err := validateFenceToken(fenceToken); err != nil {
		return Attempt{}, err
	}
	var att Attempt
	err := c.do(ctx, http.MethodPost, "/v1/node/attempts/"+attemptID+"/lease/renew",
		nil, &att, http.StatusOK, &fenceToken)
	return att, err
}

// AppendLogs ships buffered log lines for the attempt; expected status 202.
func (c *NodeClient) AppendLogs(ctx context.Context, attemptID string, fenceToken int64, offset int64, messages []string) error {
	if err := validatePathID("attempt id", attemptID); err != nil {
		return err
	}
	if err := validateFenceToken(fenceToken); err != nil {
		return err
	}
	if offset < 0 {
		return fmt.Errorf("runtime: log offset must be >= 0 (got %d)", offset)
	}
	return c.do(ctx, http.MethodPost, "/v1/node/attempts/"+attemptID+"/logs",
		logBatchRequest{Offset: offset, Messages: messages}, nil, http.StatusAccepted, &fenceToken)
}

// CompleteAttempt finishes the attempt under the presented fence token;
// expected status 200 with the terminal Attempt.
func (c *NodeClient) CompleteAttempt(ctx context.Context, attemptID string, fenceToken int64, completion Completion) (Attempt, error) {
	if err := validatePathID("attempt id", attemptID); err != nil {
		return Attempt{}, err
	}
	if err := validateFenceToken(fenceToken); err != nil {
		return Attempt{}, err
	}
	var att Attempt
	err := c.doWithIdempotencyKey(ctx, http.MethodPost, "/v1/node/attempts/"+attemptID+"/complete",
		completion, &att, http.StatusOK, &fenceToken, completionIdempotencyKey(c.idemNamespace, attemptID, completion.CompletionID))
	return att, err
}

// IssueAttemptCredentials mints a single-repository, lease-bounded ephemeral
// token for the active attempt under the presented fence token; expected status
// 200 with Credentials.
func (c *NodeClient) IssueAttemptCredentials(ctx context.Context, attemptID string, fenceToken int64) (Credentials, error) {
	if err := validatePathID("attempt id", attemptID); err != nil {
		return Credentials{}, err
	}
	if err := validateFenceToken(fenceToken); err != nil {
		return Credentials{}, err
	}
	var creds Credentials
	if err := c.do(ctx, http.MethodPost, "/v1/node/attempts/"+attemptID+"/credentials", nil, &creds, http.StatusOK, &fenceToken); err != nil {
		return Credentials{}, err
	}
	if creds.SecretRef == "" || creds.Token == "" || creds.ExpiresAt.IsZero() {
		return Credentials{}, errors.New("runtime: attempt credentials response missing secret_ref, token or expires_at")
	}
	return creds, nil
}

// PresignArtifact requests an STS-scoped presigned GET or PUT artifact URL for
// the active attempt under the presented fence token; expected status 200.
func (c *NodeClient) PresignArtifact(ctx context.Context, attemptID string, fenceToken int64, req PresignRequest) (Presign, error) {
	if err := validatePathID("attempt id", attemptID); err != nil {
		return Presign{}, err
	}
	if err := validateFenceToken(fenceToken); err != nil {
		return Presign{}, err
	}
	if strings.TrimSpace(req.ArtifactPath) == "" || (req.Method != http.MethodGet && req.Method != http.MethodPut) {
		return Presign{}, errors.New("runtime: presign requires artifact_path and GET or PUT method")
	}
	var out Presign
	if err := c.do(ctx, http.MethodPost, "/v1/node/attempts/"+attemptID+"/artifacts/presign", req, &out, http.StatusOK, &fenceToken); err != nil {
		return Presign{}, err
	}
	if strings.TrimSpace(out.URL) == "" || out.ExpiresAt.IsZero() {
		return Presign{}, errors.New("runtime: presign response missing url or expires_at")
	}
	return out, nil
}

// UploadArtifact requests an STS-scoped presigned PUT URL from Plane 2 and
// streams body directly to object storage without attaching the node bearer
// JWT.
func (c *NodeClient) UploadArtifact(ctx context.Context, attemptID string, fenceToken int64, artifactPath string, body io.Reader) error {
	presigned, err := c.PresignArtifact(ctx, attemptID, fenceToken, PresignRequest{
		ArtifactPath: artifactPath,
		Method:       http.MethodPut,
	})
	if err != nil {
		return err
	}
	reqCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPut, presigned.URL, body)
	if err != nil {
		return fmt.Errorf("runtime: build presigned artifact PUT: %w", err)
	}
	res, err := c.client.Do(req)
	if err != nil {
		return fmt.Errorf("runtime: upload presigned artifact: %w", err)
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, c.maxResponse))
	_ = res.Body.Close()
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return fmt.Errorf("runtime: upload presigned artifact returned HTTP %d", res.StatusCode)
	}
	return nil
}

// DownloadArtifact requests an STS-scoped presigned GET URL from Plane 2 and
// reads the bounded artifact body from object storage without attaching the
// node bearer JWT.
func (c *NodeClient) DownloadArtifact(ctx context.Context, attemptID string, fenceToken int64, artifactPath string) ([]byte, error) {
	presigned, err := c.PresignArtifact(ctx, attemptID, fenceToken, PresignRequest{
		ArtifactPath: artifactPath,
		Method:       http.MethodGet,
	})
	if err != nil {
		return nil, err
	}
	reqCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, presigned.URL, nil)
	if err != nil {
		return nil, fmt.Errorf("runtime: build presigned artifact GET: %w", err)
	}
	res, err := c.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("runtime: download presigned artifact: %w", err)
	}
	defer func() { _ = res.Body.Close() }()
	readCap := c.maxResponse
	if readCap < math.MaxInt64 {
		readCap++
	}
	data, err := io.ReadAll(io.LimitReader(res.Body, readCap))
	if err != nil {
		return nil, fmt.Errorf("runtime: read presigned artifact: %w", err)
	}
	if int64(len(data)) > c.maxResponse {
		return nil, fmt.Errorf("runtime: presigned artifact exceeds %d bytes", c.maxResponse)
	}
	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("runtime: download presigned artifact returned HTTP %d", res.StatusCode)
	}
	return data, nil
}

// Completion retries continue after one client call returns. A client-local
// random namespace keeps that logical completion stable without making its key
// derivable by another runner from public attempt/completion identity.
func completionIdempotencyKey(namespace, attemptID, completionID string) string {
	sum := sha256.Sum256([]byte("node-complete\x00" + namespace + "\x00" + attemptID + "\x00" + completionID))
	return hex.EncodeToString(sum[:])
}

func (c *NodeClient) do(ctx context.Context, method, path string, body any, out any, wantStatus int, fenceToken *int64) error {
	return c.doWithIdempotencyKey(ctx, method, path, body, out, wantStatus, fenceToken, "")
}

func (c *NodeClient) doWithIdempotencyKey(ctx context.Context, method, path string, body any, out any, wantStatus int, fenceToken *int64, stableKey string) error {
	// One budget for the whole call: the per-attempt client timeout bounds a
	// single endpoint, this deadline bounds the fallback as a whole.
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	raw, err := encodeBody(method, path, body)
	if err != nil {
		return err
	}
	key := stableKey
	if key == "" {
		var err error
		key, err = c.idem()
		if err != nil {
			return fmt.Errorf("runtime: idempotency key: %w", err)
		}
	}
	return c.roundTripDecode(ctx, method, path, raw, key, out, wantStatus, fenceToken)
}

func (c *NodeClient) doRead(ctx context.Context, method, path string, out any, wantStatus int) error {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	return c.roundTripDecode(ctx, method, path, nil, "", out, wantStatus, nil)
}

func (c *NodeClient) roundTripDecode(ctx context.Context, method, path string, raw []byte, key string, out any, wantStatus int, fenceToken *int64) error {
	res, cancelAttempt, err := c.roundTrip(ctx, method, path, raw, key, fenceToken)
	if err != nil {
		return err
	}
	defer cancelAttempt()
	return decodeNodeResponse(res, method, path, out, wantStatus, c.maxResponse)
}

// roundTrip tries the configured control endpoints in order and returns the
// first HTTP response. The Idempotency-Key is generated once per logical
// mutation and reused across endpoint attempts, so a replay on a second
// endpoint is safe. Each endpoint attempt receives a child context subdivided
// from the remaining outer budget; only a done parent context stops fallback.
func (c *NodeClient) roundTrip(ctx context.Context, method, path string, raw []byte, key string, fenceToken *int64) (*http.Response, context.CancelFunc, error) {
	failures := make([]error, 0, len(c.endpoints))
	for i, endpoint := range c.endpoints {
		attemptCtx, attemptCancel := endpointAttemptContext(ctx, c.timeout, len(c.endpoints)-i)
		res, transportErr, fatalErr := c.doEndpoint(attemptCtx, method, endpoint+path, raw, key, fenceToken)
		if fatalErr != nil {
			attemptCancel()
			return nil, nil, fatalErr
		}
		if transportErr == nil {
			return res, attemptCancel, nil
		}
		attemptCancel()
		failures = append(failures, fmt.Errorf("%s: %w", endpoint, transportErr))
		if ctx.Err() != nil {
			break
		}
	}
	return nil, nil, fmt.Errorf("runtime: %s %s: no control endpoint answered: %w", method, path, errors.Join(failures...))
}

func (c *NodeClient) doEndpoint(ctx context.Context, method, target string, raw []byte, key string, fenceToken *int64) (*http.Response, error, error) {
	tok, err := c.tokens.Token(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("runtime: acquire node token: %s", auth.RedactTokenSource(c.tokens, err.Error(), ""))
	}
	req, err := c.newRequest(ctx, method, target, raw, key, fenceToken, tok)
	if err != nil {
		return nil, nil, err
	}
	res, err := c.client.Do(req)
	if err != nil {
		return nil, auth.RedactError(c.tokens, err, tok), nil
	}
	if res.StatusCode != http.StatusUnauthorized || !c.tokens.Invalidate(tok) {
		return res, nil, nil
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, 4096))
	_ = res.Body.Close()

	refreshed, err := c.tokens.Token(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("runtime: refresh node token: %s", auth.RedactTokenSource(c.tokens, err.Error(), tok))
	}
	retryReq, err := c.newRequest(ctx, method, target, raw, key, fenceToken, refreshed)
	if err != nil {
		return nil, nil, err
	}
	retryRes, err := c.client.Do(retryReq)
	if err != nil {
		return nil, auth.RedactError(c.tokens, err, refreshed), nil
	}
	return retryRes, nil, nil
}

func (c *NodeClient) newRequest(ctx context.Context, method, target string, raw []byte, key string, fenceToken *int64, bearer string) (*http.Request, error) {
	if err := validateBearerToken(bearer); err != nil {
		return nil, err
	}
	var reader io.Reader
	if raw != nil {
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, target, reader)
	if err != nil {
		return nil, fmt.Errorf("runtime: build %s %s: %w", method, target, err)
	}
	req.Header.Set("Authorization", "Bearer "+bearer)
	req.Header.Set("Accept", "application/json")
	if raw != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if fenceToken != nil {
		req.Header.Set("X-Fence-Token", strconv.FormatInt(*fenceToken, 10))
	}
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	return req, nil
}

func encodeBody(method, path string, body any) ([]byte, error) {
	if body == nil {
		return nil, nil
	}
	raw, err := json.Marshal(body)
	if err != nil {
		return nil, fmt.Errorf("runtime: encode %s %s: %w", method, path, err)
	}
	return raw, nil
}

func decodeNodeResponse(res *http.Response, method, path string, out any, wantStatus int, maxBytes int64) error {
	// Read one byte past the bound so an oversized body is detected rather
	// than silently truncated. The guard keeps readCap at MaxInt64 because
	// there the +1 would wrap to a negative limit.
	readCap := maxBytes
	if readCap < math.MaxInt64 {
		readCap++
	}
	respBody, readErr := io.ReadAll(io.LimitReader(res.Body, readCap))
	closeErr := res.Body.Close()
	if readErr != nil {
		return fmt.Errorf("runtime: read %s %s: %w", method, path, readErr)
	}
	if closeErr != nil {
		return fmt.Errorf("runtime: close %s %s: %w", method, path, closeErr)
	}
	if int64(len(respBody)) > maxBytes {
		return fmt.Errorf("runtime: %s %s: response exceeds %d bytes", method, path, maxBytes)
	}
	if res.StatusCode != wantStatus {
		var prob Problem
		if err := json.Unmarshal(respBody, &prob); err == nil && prob.Title != "" {
			return &APIError{Status: res.StatusCode, Problem: prob}
		}
		return &APIError{Status: res.StatusCode}
	}
	if out == nil {
		return nil
	}
	// A 2xx that promises a body but delivers none is not a success: decoding
	// zero bytes would hand the caller a zero-value Attempt (fence_token 0,
	// lease_expires_at_ms 0) that reads like a valid lease.
	if len(respBody) == 0 {
		return fmt.Errorf("runtime: %s %s: empty response body", method, path)
	}
	if err := json.Unmarshal(respBody, out); err != nil {
		return fmt.Errorf("runtime: decode %s %s: %w", method, path, err)
	}
	return nil
}

// validatePathID accepts only the unreserved URL characters a ULID-prefixed
// identifier is made of. A denylist is not enough here: "%2e%2e" survives a
// slash check and is decoded to ".." by an HTTP server, so anything outside
// this allowlist is refused.
func validatePathID(kind, id string) error {
	if id == "" {
		return fmt.Errorf("runtime: %s is required", kind)
	}
	// Reject dot-segments so an id can never traverse to a different path if
	// this validation is reused beyond ULIDs.
	if id == "." || id == ".." {
		return fmt.Errorf("runtime: invalid %s %q", kind, id)
	}
	for _, r := range id {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
		case r == '_' || r == '-' || r == '.' || r == '~':
		default:
			return fmt.Errorf("runtime: invalid %s %q", kind, id)
		}
	}
	return nil
}

func randomIdemKey() (string, error) {
	var buf [16]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf[:]), nil
}
