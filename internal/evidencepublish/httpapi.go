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
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/httpclient"
)

const (
	maxAPIResponseBytes     = 4 << 20
	maxPooledResponseBufCap = 256 << 10
	upperHexDigits          = "0123456789ABCDEF"
)

var (
	responseBufPool = sync.Pool{
		New: func() any {
			return bytes.NewBuffer(make([]byte, 0, 4096))
		},
	}
	jsonHeaderValue = []string{"application/json"}
)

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

func validHTTPBaseURLSlow(trimmed string) bool {
	parsed, err := url.Parse(trimmed)
	if err != nil {
		return false
	}
	return parsed.Hostname() != "" && (parsed.Scheme == "http" || parsed.Scheme == "https") && parsed.User == nil && parsed.RawQuery == "" && parsed.Fragment == ""
}

func validHTTPBaseURL(trimmed string) bool {
	var rest string
	switch {
	case strings.HasPrefix(trimmed, "https://"):
		rest = trimmed[len("https://"):]
	case strings.HasPrefix(trimmed, "http://"):
		rest = trimmed[len("http://"):]
	default:
		return validHTTPBaseURLSlow(trimmed)
	}
	if rest == "" {
		return false
	}
	slash := strings.IndexByte(rest, '/')
	authority := rest
	path := ""
	if slash >= 0 {
		authority = rest[:slash]
		path = rest[slash:]
	}
	if !isSimpleHostPort(authority) {
		return validHTTPBaseURLSlow(trimmed)
	}
	for i := range len(path) {
		c := path[i]
		if c == '?' || c == '#' || c == '%' || c <= 0x20 || c >= 0x7f {
			return validHTTPBaseURLSlow(trimmed)
		}
	}
	return true
}

func isSimpleHostByte(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '.' || c == '-'
}

func isSimpleHostPort(authority string) bool {
	if authority == "" {
		return false
	}
	colon := -1
	for i := range len(authority) {
		c := authority[i]
		if c == ':' {
			if colon >= 0 {
				return false
			}
			colon = i
			continue
		}
		if colon >= 0 {
			if c < '0' || c > '9' {
				return false
			}
			continue
		}
		if !isSimpleHostByte(c) {
			return false
		}
	}
	return colon != 0
}

func validAPIBase(raw string) bool {
	return validHTTPBaseURL(strings.TrimSuffix(raw, "/"))
}

func appendQueryEscaped(dst []byte, s string) []byte {
	start := 0
	for i := range len(s) {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.' || c == '~' {
			continue
		}
		if i > start {
			dst = append(dst, s[start:i]...)
		}
		if c == ' ' {
			dst = append(dst, '+')
		} else {
			dst = append(dst, '%', upperHexDigits[c>>4], upperHexDigits[c&0x0f])
		}
		start = i + 1
	}
	if start < len(s) {
		dst = append(dst, s[start:]...)
	}
	return dst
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
	if renew, ok := body.(exclusiveLeaseRenewBody); ok {
		buf := make([]byte, 0, 32)
		buf = append(buf, `{"ttl_ms":`...)
		buf = strconv.AppendInt(buf, renew.TTLMS, 10)
		buf = append(buf, '}')
		return buf, nil
	}
	return json.Marshal(body)
}

func statusAllowed(status int, expected ...int) bool {
	if len(expected) == 0 {
		return status >= http.StatusOK && status < http.StatusMultipleChoices
	}
	return slices.Contains(expected, status)
}

func unexpectedStatusError(method, path string, status int, raw []byte, redact func(string) string) error {
	snippetLen := min(len(raw), 1024)
	snippet := string(raw[:snippetLen])
	var code string
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) > 0 && trimmed[0] == '{' {
		var problem struct {
			Code string `json:"code"`
		}
		if json.Unmarshal(raw, &problem) == nil {
			code = problem.Code
		}
	}
	return &StatusError{Method: method, Path: path, Status: status, Code: code, Body: redact(snippet)}
}

func (c *APIClient) requestJSON(ctx context.Context, method, path string, body any, out any, ifMatch string, expected ...int) (http.Header, error) {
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
		req.Header["Accept"] = jsonHeaderValue
		if payload != nil {
			req.Header["Content-Type"] = jsonHeaderValue
		}
		if ifMatch != "" {
			req.Header["If-Match"] = []string{ifMatch}
		}
		if tok != "" {
			req.Header["Authorization"] = []string{"Bearer " + tok}
		}
		return req, nil
	}, c.client.Do)
	if err != nil {
		return nil, fmt.Errorf("%s %s: %s", method, path, c.redactSecretMaterial(err.Error(), usedToken))
	}
	defer func() { _ = resp.Body.Close() }()
	buf := responseBufPool.Get().(*bytes.Buffer)
	buf.Reset()
	defer func() {
		if buf.Cap() <= maxPooledResponseBufCap {
			buf.Reset()
			responseBufPool.Put(buf)
		}
	}()
	if _, err := buf.ReadFrom(io.LimitReader(resp.Body, maxAPIResponseBytes)); err != nil {
		return nil, fmt.Errorf("read %s %s response: %s", method, path, c.redactSecretMaterial(err.Error(), usedToken))
	}
	raw := buf.Bytes()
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
	_, err := c.requestJSON(ctx, http.MethodGet, path, nil, out, "", http.StatusOK)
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

// GetAttempt implements AttemptReader against GET /v1/telemetry/attempts/{id}.
func (c *APIClient) GetAttempt(ctx context.Context, attemptID string) (domain.Attempt, error) {
	var att domain.Attempt
	if strings.TrimSpace(attemptID) == "" {
		return att, errors.New("attempt id is required")
	}
	if err := c.getJSON(ctx, "/v1/telemetry/attempts/"+url.PathEscape(attemptID), &att); err != nil {
		return att, err
	}
	return att, nil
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
		var buf [128]byte
		b := append(buf[:0], "/v1/telemetry/events?cursor="...)
		b = appendQueryEscaped(b, cursor)
		path = string(b)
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
	headers, err := c.requestJSON(ctx, http.MethodPost, "/v1/control/exclusive-leases/acquire", exclusiveLeaseAcquireBody{Key: key, HolderID: holderID, TTLMS: ttlMS}, &created, "", http.StatusCreated)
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
	headers, err := c.requestJSON(ctx, http.MethodPost, "/v1/control/exclusive-leases/"+url.PathEscape(id)+"/renew", exclusiveLeaseRenewBody{TTLMS: ttlMS}, &updated, etag, http.StatusOK)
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
	_, err := c.requestJSON(ctx, http.MethodPost, "/v1/control/exclusive-leases/"+url.PathEscape(id)+"/release", nil, nil, etag, http.StatusNoContent)
	var statusErr *StatusError
	if errors.As(err, &statusErr) && statusErr.Status == http.StatusNotFound {
		return nil
	}
	return err
}
