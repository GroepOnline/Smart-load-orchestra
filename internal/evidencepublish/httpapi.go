package evidencepublish

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
)

const maxAPIResponseBytes = 4 << 20

type apiDoer interface {
	Do(req *http.Request) (*http.Response, error)
}

// APIClient is the bounded read-only control/telemetry HTTP client used by
// the evidence projection command. Bearer tokens are fetched from tokens per
// request and are never included in errors.
type APIClient struct {
	base   string
	tokens auth.TokenSource
	client apiDoer
}

func validAPIBase(raw string) bool {
	parsed, err := url.Parse(strings.TrimSuffix(raw, "/"))
	if err != nil {
		return false
	}
	return parsed.Hostname() != "" && (parsed.Scheme == "http" || parsed.Scheme == "https") && parsed.User == nil && parsed.RawQuery == "" && parsed.Fragment == ""
}

// NewAPIClient constructs a bounded read-only API client. Token may be empty
// for loopback test planes.
func NewAPIClient(baseURL, token, version string, timeout time.Duration) (*APIClient, error) {
	return NewAPIClientWithTokenSource(baseURL, auth.NewStaticTokenSource(token), version, timeout)
}

// NewAPIClientWithTokenSource constructs a bounded control/telemetry API client
// backed by a shared auth.TokenSource.
func NewAPIClientWithTokenSource(baseURL string, tokens auth.TokenSource, version string, timeout time.Duration) (*APIClient, error) {
	base := strings.TrimSuffix(baseURL, "/")
	if !validAPIBase(base) {
		return nil, errors.New("evidence API client requires a valid HTTP(S) base URL without userinfo or query")
	}
	if timeout <= 0 {
		return nil, errors.New("evidence API client timeout must be positive")
	}
	hc, err := httpclient.New("evidence-publisher", version)
	if err != nil {
		return nil, err
	}
	hc.Timeout = timeout
	hc.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	if tokens == nil {
		tokens = auth.NewStaticTokenSource("")
	}
	return &APIClient{base: base, tokens: tokens, client: hc}, nil
}

// StatusError preserves the control-plane status needed for lease contention
// decisions. The response snippet is bounded and token-redacted before it is
// stored in the error value.
type StatusError struct {
	Method string
	Path   string
	Status int
	Code   string
	Body   string
}

func (e *StatusError) Error() string {
	return fmt.Sprintf("%s %s: status %d: %s", e.Method, e.Path, e.Status, e.Body)
}

func (c *APIClient) redactSecretMaterial(text, usedToken string) string {
	return auth.RedactTokenSource(c.tokens, text, usedToken)
}

func encodeJSONRequestBody(body any) ([]byte, error) {
	if body == nil {
		return nil, nil
	}
	return json.Marshal(body)
}

func statusAllowed(status int, expected ...int) bool {
	if len(expected) == 0 {
		return status >= http.StatusOK && status < http.StatusMultipleChoices
	}
	for _, want := range expected {
		if status == want {
			return true
		}
	}
	return false
}

func unexpectedStatusError(method, path string, status int, raw []byte, redact func(string) string) error {
	snippet := string(raw)
	if len(snippet) > 1024 {
		snippet = snippet[:1024]
	}
	problem := struct {
		Code string `json:"code"`
	}{}
	_ = json.Unmarshal(raw, &problem)
	return &StatusError{Method: method, Path: path, Status: status, Code: problem.Code, Body: redact(snippet)}
}

func (c *APIClient) requestJSON(ctx context.Context, method, path string, body any, out any, headers map[string]string, expected ...int) (http.Header, error) {
	payload, err := encodeJSONRequestBody(body)
	if err != nil {
		return nil, fmt.Errorf("encode %s %s request: %w", method, path, err)
	}
	resp, usedToken, err := auth.DoWithAuthRetry(ctx, c.tokens, func(tok string) (*http.Request, error) {
		var reader io.Reader
		if payload != nil {
			reader = bytes.NewReader(payload)
		}
		req, reqErr := http.NewRequestWithContext(ctx, method, c.base+path, reader)
		if reqErr != nil {
			return nil, fmt.Errorf("build %s %s request: %w", method, path, reqErr)
		}
		req.Header.Set("Accept", "application/json")
		if payload != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		for key, value := range headers {
			req.Header.Set(key, value)
		}
		if tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
		return req, nil
	}, c.client.Do)
	if err != nil {
		return nil, fmt.Errorf("%s %s: %s", method, path, c.redactSecretMaterial(err.Error(), usedToken))
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxAPIResponseBytes))
	if err != nil {
		return nil, fmt.Errorf("read %s %s response: %s", method, path, c.redactSecretMaterial(err.Error(), usedToken))
	}
	if !statusAllowed(resp.StatusCode, expected...) {
		return nil, unexpectedStatusError(method, path, resp.StatusCode, raw, func(s string) string {
			return c.redactSecretMaterial(s, usedToken)
		})
	}
	if out != nil {
		if err := json.Unmarshal(raw, out); err != nil {
			return nil, fmt.Errorf("decode %s %s response: %w", method, path, err)
		}
	}
	return resp.Header, nil
}

func (c *APIClient) getJSON(ctx context.Context, path string, out any) error {
	_, err := c.requestJSON(ctx, http.MethodGet, path, nil, out, nil, http.StatusOK)
	return err
}

// GetJob implements ControlPlane against GET /v1/control/jobs/{id}.
func (c *APIClient) GetJob(ctx context.Context, jobID string) (domain.Job, error) {
	var job domain.Job
	if strings.TrimSpace(jobID) == "" {
		return job, errors.New("job id is required")
	}
	if err := c.getJSON(ctx, "/v1/control/jobs/"+url.PathEscape(jobID), &job); err != nil {
		return job, err
	}
	return job, nil
}

// EventPage is one telemetry event page. Cursor semantics are either the
// canonical exclusive event id cursor (lex order) or the opaque monotonic
// sequence cursor (seq order) exposed by telemetry.
type EventPage struct {
	Items          []domain.Event `json:"items"`
	NextCursor     *string        `json:"next_cursor"`
	SequenceCursor *string        `json:"sequence_cursor,omitempty"`
}

// ListEvents implements a telemetry event source against GET
// /v1/telemetry/events.
func (c *APIClient) ListEvents(ctx context.Context, cursor string) (EventPage, error) {
	path := "/v1/telemetry/events"
	if cursor != "" {
		path += "?cursor=" + url.QueryEscape(cursor)
	}
	var page EventPage
	if err := c.getJSON(ctx, path, &page); err != nil {
		return page, err
	}
	return page, nil
}

type exclusiveLeaseAcquireBody struct {
	Key      string `json:"key"`
	HolderID string `json:"holder_id"`
	TTLMS    int64  `json:"ttl_ms"`
}

type exclusiveLeaseRenewBody struct {
	TTLMS int64 `json:"ttl_ms"`
}

func responseETag(headers http.Header) (string, error) {
	values := headers.Values("ETag")
	if len(values) != 1 || values[0] == "" {
		return "", errors.New("control-plane lease response must contain exactly one ETag")
	}
	return values[0], nil
}

// AcquireExclusiveLease atomically allocates the next worker-lease fence in
// the control plane. No Idempotency-Key is sent: lock acquisition is
// deliberately non-idempotent because replaying it after expiry is unsafe.
func (c *APIClient) AcquireExclusiveLease(ctx context.Context, key, holderID string, ttlMS int64) (domain.ExclusiveLease, string, error) {
	if strings.TrimSpace(key) == "" || strings.TrimSpace(holderID) == "" || ttlMS < 1 {
		return domain.ExclusiveLease{}, "", errors.New("exclusive lease key, holder id and positive ttl are required")
	}
	var created domain.ExclusiveLease
	headers, err := c.requestJSON(ctx, http.MethodPost, "/v1/control/exclusive-leases/acquire", exclusiveLeaseAcquireBody{Key: key, HolderID: holderID, TTLMS: ttlMS}, &created, nil, http.StatusCreated)
	if err != nil {
		return domain.ExclusiveLease{}, "", err
	}
	etag, err := responseETag(headers)
	if err != nil {
		return domain.ExclusiveLease{}, "", err
	}
	return created, etag, nil
}

// RenewExclusiveLease renews one held worker lease through optimistic
// concurrency. The control plane computes the new expiry from its own clock.
func (c *APIClient) RenewExclusiveLease(ctx context.Context, id string, ttlMS int64, etag string) (domain.ExclusiveLease, string, error) {
	if strings.TrimSpace(id) == "" {
		return domain.ExclusiveLease{}, "", errors.New("exclusive lease id is required")
	}
	if ttlMS < 1 {
		return domain.ExclusiveLease{}, "", errors.New("exclusive lease ttl must be positive")
	}
	if strings.TrimSpace(etag) == "" {
		return domain.ExclusiveLease{}, "", errors.New("exclusive lease ETag is required")
	}
	var updated domain.ExclusiveLease
	headers, err := c.requestJSON(ctx, http.MethodPost, "/v1/control/exclusive-leases/"+url.PathEscape(id)+"/renew", exclusiveLeaseRenewBody{TTLMS: ttlMS}, &updated, map[string]string{"If-Match": etag}, http.StatusOK)
	if err != nil {
		return domain.ExclusiveLease{}, "", err
	}
	nextETag, err := responseETag(headers)
	if err != nil {
		return domain.ExclusiveLease{}, "", err
	}
	return updated, nextETag, nil
}

// ReleaseExclusiveLease releases one held worker lease through the control
// plane's journaled delete projection. The exact strong ETag binds the release
// to the last renewal observed by this holder. Because this client acquired the
// exact entity earlier, a 404 here means the deletion path has already begun or
// completed and therefore represents the desired terminal state.
func (c *APIClient) ReleaseExclusiveLease(ctx context.Context, id string, etag string) error {
	if strings.TrimSpace(id) == "" {
		return errors.New("exclusive lease id is required")
	}
	if strings.TrimSpace(etag) == "" {
		return errors.New("exclusive lease ETag is required")
	}
	_, err := c.requestJSON(ctx, http.MethodPost, "/v1/control/exclusive-leases/"+url.PathEscape(id)+"/release", nil, nil, map[string]string{"If-Match": etag}, http.StatusNoContent)
	var statusErr *StatusError
	if errors.As(err, &statusErr) && statusErr.Status == http.StatusNotFound {
		return nil
	}
	return err
}
