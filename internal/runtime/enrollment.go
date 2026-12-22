package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
)

// EnrollmentClientConfig configures an unbound Plane 2 enrollment client.
// Unlike NodeClientConfig, it does not require a bound SystemID because
// enrollment happens before a runner host is bound to a System.
type EnrollmentClientConfig struct {
	Endpoints        []string
	Token            string
	TokenSource      auth.TokenSource
	Version          string
	MaxResponseBytes int64
	RequestTimeout   time.Duration
}

// EnrollmentRequest is the POST /v1/node/enroll payload matching node-v1.yaml.
type EnrollmentRequest struct {
	Capabilities []string `json:"capabilities"`
	Resources    Capacity `json:"resources"`
}

// Registration mirrors the Plane 2 Registration response returned by
// POST /v1/node/enroll and GET /v1/node/enroll/{regId}/status.
type Registration struct {
	ID            string   `json:"id"`
	SchemaVersion string   `json:"schema_version"`
	Revision      int64    `json:"revision"`
	CreatedAt     string   `json:"created_at"`
	UpdatedAt     string   `json:"updated_at"`
	Status        string   `json:"status"`
	Resources     Capacity `json:"resources"`
	Capabilities  []string `json:"capabilities"`
	SystemID      *string  `json:"system_id,omitempty"`
}

// EnrollmentClient calls the unbound Plane 2 enrollment endpoints
// (POST /v1/node/enroll and GET /v1/node/enroll/{regId}/status) while
// preserving httpclient.New("runner", version), no-redirect checks,
// response size caps, and auth.TokenSource refresh/redaction behavior.
type EnrollmentClient struct {
	base *NodeClient
}

// NewEnrollmentClient validates cfg and constructs an unbound enrollment client.
func NewEnrollmentClient(cfg EnrollmentClientConfig) (*EnrollmentClient, error) {
	endpoints, err := normalizeEndpoints(cfg.Endpoints)
	if err != nil {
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
	hc, err := httpclient.New("runner", cfg.Version)
	if err != nil {
		return nil, err
	}
	hc.Timeout = cfg.RequestTimeout
	hc.CheckRedirect = func(_ *http.Request, _ []*http.Request) error {
		return http.ErrUseLastResponse
	}
	return &EnrollmentClient{
		base: &NodeClient{
			endpoints:   endpoints,
			tokens:      tokens,
			maxResponse: cfg.MaxResponseBytes,
			timeout:     cfg.RequestTimeout,
			version:     cfg.Version,
			client:      hc,
			idem:        randomIdemKey,
		},
	}, nil
}

// NewEnrollmentIdempotencyKey generates a random replay-safe Idempotency-Key
// for POST /v1/node/enroll.
func NewEnrollmentIdempotencyKey() (string, error) {
	return randomIdemKey()
}

// Validate checks EnrollmentRequest invariants locally so invalid enrollment
// payloads fail closed before contacting Plane 2.
func (r EnrollmentRequest) Validate() error {
	if len(r.Capabilities) == 0 {
		return errors.New("runtime: enrollment requires at least one capability")
	}
	for _, capName := range r.Capabilities {
		if strings.TrimSpace(capName) == "" {
			return errors.New("runtime: enrollment capability must not be empty")
		}
	}
	if r.Resources.CPUMillis < 1 {
		return fmt.Errorf("runtime: enrollment cpu_millis must be >= 1 (got %d)", r.Resources.CPUMillis)
	}
	if r.Resources.MemoryBytes < 1 {
		return fmt.Errorf("runtime: enrollment memory_bytes must be >= 1 (got %d)", r.Resources.MemoryBytes)
	}
	if r.Resources.DiskBytes < 0 {
		return fmt.Errorf("runtime: enrollment disk_bytes must be >= 0 (got %d)", r.Resources.DiskBytes)
	}
	return nil
}

func validateIdempotencyKey(key string) error {
	if strings.TrimSpace(key) == "" {
		return errors.New("runtime: idempotency key must not be empty")
	}
	if strings.ContainsAny(key, "\r\n\x00") {
		return errors.New("runtime: idempotency key contains a control character")
	}
	return nil
}

// Enroll submits POST /v1/node/enroll with an Idempotency-Key header. If
// idempotencyKey is empty, a fresh random key is generated.
func (c *EnrollmentClient) Enroll(ctx context.Context, req EnrollmentRequest, idempotencyKey string) (Registration, error) {
	if err := req.Validate(); err != nil {
		return Registration{}, err
	}
	key := idempotencyKey
	if key == "" {
		var err error
		key, err = c.base.idem()
		if err != nil {
			return Registration{}, fmt.Errorf("runtime: idempotency key: %w", err)
		}
	} else if err := validateIdempotencyKey(key); err != nil {
		return Registration{}, err
	}

	reqCtx, cancel := context.WithTimeout(ctx, c.base.timeout)
	defer cancel()

	path := "/v1/node/enroll"
	raw, err := encodeBody(http.MethodPost, path, req)
	if err != nil {
		return Registration{}, err
	}
	res, err := c.base.roundTrip(reqCtx, http.MethodPost, path, raw, key, nil)
	if err != nil {
		return Registration{}, err
	}
	var reg Registration
	if err := decodeEnrollmentResponse(res, http.MethodPost, path, &reg, c.base.maxResponse); err != nil {
		return Registration{}, err
	}
	if err := validateRegistrationResponse(reg); err != nil {
		return Registration{}, err
	}
	return reg, nil
}

// GetEnrollment queries GET /v1/node/enroll/{regId}/status for an existing
// enrollment registration.
func (c *EnrollmentClient) GetEnrollment(ctx context.Context, regID string) (Registration, error) {
	if err := validatePathID("registration id", regID); err != nil {
		return Registration{}, err
	}
	var reg Registration
	if err := c.base.doRead(ctx, http.MethodGet, "/v1/node/enroll/"+regID+"/status", &reg, http.StatusOK); err != nil {
		return Registration{}, err
	}
	if err := validateRegistrationResponse(reg); err != nil {
		return Registration{}, err
	}
	if reg.ID != regID {
		return Registration{}, errors.New("enrollment response registration ID mismatch")
	}
	return reg, nil
}

func decodeEnrollmentResponse(res *http.Response, method, path string, out *Registration, maxBytes int64) error {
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
	if res.StatusCode != http.StatusOK && res.StatusCode != http.StatusCreated && res.StatusCode != http.StatusAccepted {
		var prob Problem
		if err := json.Unmarshal(respBody, &prob); err == nil && prob.Title != "" {
			return &APIError{Status: res.StatusCode, Problem: prob}
		}
		return &APIError{Status: res.StatusCode}
	}
	if len(respBody) == 0 {
		return fmt.Errorf("runtime: %s %s: empty response body", method, path)
	}
	if err := json.Unmarshal(respBody, out); err != nil {
		return fmt.Errorf("runtime: decode %s %s: %w", method, path, err)
	}
	return nil
}

func validateRegistrationResponse(reg Registration) error {
	if strings.TrimSpace(reg.ID) == "" {
		return errors.New("runtime: enrollment response missing registration id")
	}
	if !domain.RegistrationStatus(reg.Status).Valid() {
		return fmt.Errorf("runtime: enrollment response invalid status %q", reg.Status)
	}
	return nil
}
