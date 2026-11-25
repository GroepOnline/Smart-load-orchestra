package runtime

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode"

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
	BaseURL  string
	SystemID string
	Token    string
	Version  string
	// MaxResponseBytes bounds every node-plane response body the client
	// reads. node-v1.yaml defines no response-size limit, so the bound is
	// Class-C data (PlatformPolicy limits[] "node_response_body") and must be
	// supplied by the caller.
	MaxResponseBytes int64
	// RequestTimeout bounds every node-plane round trip, including reading
	// the response body, so a stalled control plane cannot hang a heartbeat
	// or lease renewal past the self-fence window even when the caller's
	// context carries no deadline. It is Class-C timer data (derived from the
	// RuntimePolicy heartbeat/self-fence budget) and must be supplied by the
	// caller.
	RequestTimeout time.Duration
}

// NodeClient calls the /v1/node/* plane. Every request carries
// User-Agent: chefgroep-exec-runner/<version> via internal/httpclient, a
// bearer token, an Idempotency-Key and application/problem+json error
// decoding. Redirects are never followed so the bearer token cannot leak to a
// different origin.
type NodeClient struct {
	baseURL     string
	sysID       string
	token       string
	maxResponse int64
	client      doer
	idem        func() (string, error)
}

// NewNodeClient validates cfg and builds the client.
func NewNodeClient(cfg NodeClientConfig) (*NodeClient, error) {
	base, err := url.Parse(cfg.BaseURL)
	if err != nil || base.Host == "" || base.User != nil ||
		(base.Scheme != "http" && base.Scheme != "https") {
		return nil, fmt.Errorf("runtime: invalid node base URL %q", cfg.BaseURL)
	}
	if err := validatePathID("system id", cfg.SystemID); err != nil {
		return nil, err
	}
	if cfg.Token == "" {
		return nil, errors.New("runtime: node token is required")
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
	hc.Timeout = cfg.RequestTimeout
	hc.CheckRedirect = func(_ *http.Request, _ []*http.Request) error {
		return http.ErrUseLastResponse
	}
	return &NodeClient{
		baseURL:     strings.TrimRight(cfg.BaseURL, "/"),
		sysID:       cfg.SystemID,
		token:       cfg.Token,
		maxResponse: cfg.MaxResponseBytes,
		client:      hc,
		idem:        randomIdemKey,
	}, nil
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

// Attempt mirrors the node Attempt schema returned by claim, renew and
// complete.
type Attempt struct {
	ID               string `json:"id"`
	SchemaVersion    string `json:"schema_version"`
	Revision         int64  `json:"revision"`
	CreatedAt        string `json:"created_at"`
	UpdatedAt        string `json:"updated_at"`
	JobID            string `json:"job_id"`
	SystemID         string `json:"system_id"`
	FenceToken       int64  `json:"fence_token"`
	LeaseExpiresAtMs int64  `json:"lease_expires_at_ms"`
	HandoffMode      string `json:"handoff_mode"`
	IsolationClass   string `json:"isolation_class"`
	EstimatedUnits   int64  `json:"estimated_units"`
	MeasuredUsage    int64  `json:"measured_usage"`
	State            string `json:"state"`
}

// Completion is the POST /v1/node/attempts/{attId}/complete request body.
type Completion struct {
	ExitCode     int64  `json:"exit_code"`
	CompletionID string `json:"completion_id"`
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
	return c.do(ctx, http.MethodPost, "/v1/node/"+c.sysID+"/heartbeat", hb, nil, http.StatusAccepted, nil)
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

// RenewLease renews the attempt lease under the presented fence token;
// expected status 200 with the refreshed Attempt.
func (c *NodeClient) RenewLease(ctx context.Context, attemptID string, fenceToken int64) (Attempt, error) {
	if err := validatePathID("attempt id", attemptID); err != nil {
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
	return c.do(ctx, http.MethodPost, "/v1/node/attempts/"+attemptID+"/logs",
		logBatchRequest{Offset: offset, Messages: messages}, nil, http.StatusAccepted, &fenceToken)
}

// CompleteAttempt finishes the attempt under the presented fence token;
// expected status 200 with the terminal Attempt.
func (c *NodeClient) CompleteAttempt(ctx context.Context, attemptID string, fenceToken int64, completion Completion) (Attempt, error) {
	if err := validatePathID("attempt id", attemptID); err != nil {
		return Attempt{}, err
	}
	var att Attempt
	err := c.do(ctx, http.MethodPost, "/v1/node/attempts/"+attemptID+"/complete",
		completion, &att, http.StatusOK, &fenceToken)
	return att, err
}

func (c *NodeClient) do(ctx context.Context, method, path string, body any, out any, wantStatus int, fenceToken *int64) error {
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return fmt.Errorf("runtime: encode %s %s: %w", method, path, err)
		}
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, reader)
	if err != nil {
		return fmt.Errorf("runtime: build %s %s: %w", method, path, err)
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if fenceToken != nil {
		req.Header.Set("X-Fence-Token", strconv.FormatInt(*fenceToken, 10))
	}
	key, err := c.idem()
	if err != nil {
		return fmt.Errorf("runtime: idempotency key: %w", err)
	}
	req.Header.Set("Idempotency-Key", key)

	res, err := c.client.Do(req)
	if err != nil {
		return fmt.Errorf("runtime: %s %s: %w", method, path, err)
	}
	return decodeNodeResponse(res, method, path, out, wantStatus, c.maxResponse)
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
	if out != nil && len(respBody) > 0 {
		if err := json.Unmarshal(respBody, out); err != nil {
			return fmt.Errorf("runtime: decode %s %s: %w", method, path, err)
		}
	}
	return nil
}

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
		if r == '/' || r == '\\' || r == '?' || r == '#' || unicode.IsSpace(r) || unicode.IsControl(r) {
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
