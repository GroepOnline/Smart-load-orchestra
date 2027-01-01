package statussdk

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const (
	// DefaultTimeout is the default request timeout for ChefStatus Go SDK calls.
	DefaultTimeout = 10 * time.Second
	// DefaultMaxBytes caps response bodies read by the SDK.
	DefaultMaxBytes int64 = 1024 * 1024
)

// ErrTokenUnavailable is returned when a TokenProvider fails without exposing raw provider error details.
var ErrTokenUnavailable = errors.New("statussdk: resolve access token")

type redactedError struct {
	msg       string
	sentinels []error
	timeout   bool
}

func (e *redactedError) Error() string { return e.msg }

func (e *redactedError) Is(target error) bool {
	for _, s := range e.sentinels {
		if errors.Is(s, target) {
			return true
		}
	}
	return false
}

func (e *redactedError) Timeout() bool   { return e.timeout }
func (e *redactedError) Temporary() bool { return false }

var transportSentinels = []error{
	context.DeadlineExceeded,
	context.Canceled,
	io.EOF,
	io.ErrUnexpectedEOF,
	net.ErrClosed,
}

func sanitizeTransportError(err error, token string) error {
	if err == nil {
		return nil
	}
	if urlErr, ok := errors.AsType[*url.Error](err); ok {
		return &url.Error{
			Op:  urlErr.Op,
			URL: RedactToken(urlErr.URL, token),
			Err: sanitizeTransportError(urlErr.Err, token),
		}
	}
	for _, s := range transportSentinels {
		if errors.Is(err, s) {
			return s
		}
	}
	var timeout bool
	if netErr, ok := errors.AsType[net.Error](err); ok {
		timeout = netErr.Timeout()
	}
	return &redactedError{
		msg:     RedactToken(err.Error(), token),
		timeout: timeout,
	}
}

// TokenProvider returns a bearer token for outbound ChefStatus API requests.
type TokenProvider func(ctx context.Context) (string, error)

// APIError represents an HTTP error returned by ChefStatus with bearer tokens redacted.
type APIError struct {
	StatusCode int
	Message    string
}

func (e *APIError) Error() string {
	if e.Message == "" {
		return fmt.Sprintf("chefstatus api error: status %d", e.StatusCode)
	}
	return fmt.Sprintf("chefstatus api error: status %d: %s", e.StatusCode, e.Message)
}

// Client is a slim, stdlib-only Go client for the ChefStatus Operations API.
type Client struct {
	baseURL       string
	httpClient    *http.Client
	timeout       time.Duration
	tokenProvider TokenProvider
	maxBytes      int64
	userAgent     string
}

// Option customizes a Client.
type Option func(*Client)

// WithHTTPClient sets a custom *http.Client.
func WithHTTPClient(hc *http.Client) Option {
	return func(c *Client) {
		if hc != nil {
			c.httpClient = hc
		}
	}
}

// WithTimeout configures the HTTP client timeout without mutating a caller-supplied *http.Client.
func WithTimeout(d time.Duration) Option {
	return func(c *Client) {
		if d > 0 {
			c.timeout = d
		}
	}
}

// WithMaxBytes configures the response body cap in bytes.
func WithMaxBytes(limit int64) Option {
	return func(c *Client) {
		if limit > 0 {
			c.maxBytes = limit
		}
	}
}

// WithTokenProvider configures a caller-injected bearer token callback.
func WithTokenProvider(fn TokenProvider) Option {
	return func(c *Client) {
		c.tokenProvider = fn
	}
}

func isLoopbackHost(host string) bool {
	normalized := strings.ToLower(strings.Trim(strings.TrimSpace(host), "[]"))
	if normalized == "localhost" {
		return true
	}
	if ip := net.ParseIP(normalized); ip != nil {
		return ip.IsLoopback()
	}
	return false
}

// NewClient constructs a ChefStatus Go SDK client targeting baseURL.
func NewClient(baseURL string, opts ...Option) (*Client, error) {
	parsed, err := url.Parse(strings.TrimSpace(baseURL))
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return nil, errors.New("statussdk: invalid baseURL")
	}
	switch parsed.Scheme {
	case "https":
	case "http":
		if !isLoopbackHost(parsed.Hostname()) {
			return nil, errors.New("statussdk: non-loopback http baseURL is not allowed")
		}
	default:
		return nil, fmt.Errorf("statussdk: unsupported scheme %q", parsed.Scheme)
	}
	c := &Client{
		baseURL:   strings.TrimRight(parsed.String(), "/"),
		maxBytes:  DefaultMaxBytes,
		userAgent: "groeponline-status-go-sdk/0.1.0",
	}
	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}
	if c.httpClient == nil {
		timeout := DefaultTimeout
		if c.timeout > 0 {
			timeout = c.timeout
		}
		c.httpClient = &http.Client{Timeout: timeout}
	} else if c.timeout > 0 {
		cloned := *c.httpClient
		cloned.Timeout = c.timeout
		c.httpClient = &cloned
	}
	return c, nil
}

// RedactToken replaces any occurrence of token in text with [REDACTED].
func RedactToken(text, token string) string {
	if token == "" || text == "" {
		return text
	}
	return strings.ReplaceAll(text, token, "[REDACTED]")
}

// DoJSON sends a JSON HTTP request to path, enforces maxBytes, and decodes the response into out.
func (c *Client) DoJSON(ctx context.Context, method, path string, body any, out any) error {
	req, err := c.buildJSONRequest(ctx, method, path, body)
	if err != nil {
		return err
	}
	token, err := c.applyBearerToken(ctx, req)
	if err != nil {
		return err
	}
	client := *c.httpClient
	client.CheckRedirect = func(_ *http.Request, _ []*http.Request) error {
		return http.ErrUseLastResponse
	}
	resp, err := client.Do(req)
	if err != nil {
		return sanitizeTransportError(err, token)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return c.readAPIError(resp, token)
	}
	return c.readJSONResponse(resp.Body, token, out)
}

func (c *Client) buildJSONRequest(ctx context.Context, method, path string, body any) (*http.Request, error) {
	var bodyReader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return nil, fmt.Errorf("statussdk: marshal request: %w", err)
		}
		bodyReader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, bodyReader)
	if err != nil {
		return nil, fmt.Errorf("statussdk: build request: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", c.userAgent)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	return req, nil
}

func (c *Client) applyBearerToken(ctx context.Context, req *http.Request) (string, error) {
	if c.tokenProvider == nil {
		return "", nil
	}
	token, err := c.tokenProvider(ctx)
	if err != nil {
		return "", ErrTokenUnavailable
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	return token, nil
}

func (c *Client) readAPIError(resp *http.Response, token string) error {
	errReadLimit := max(c.maxBytes+int64(len(token)), c.maxBytes)
	errRaw, err := io.ReadAll(io.LimitReader(resp.Body, errReadLimit))
	if err != nil {
		return sanitizeTransportError(err, token)
	}
	msg := RedactToken(strings.TrimSpace(string(errRaw)), token)
	if int64(len(msg)) > c.maxBytes {
		msg = msg[:c.maxBytes]
	}
	return &APIError{
		StatusCode: resp.StatusCode,
		Message:    msg,
	}
}

func (c *Client) readJSONResponse(body io.Reader, token string, out any) error {
	raw, err := io.ReadAll(io.LimitReader(body, c.maxBytes+1))
	if err != nil {
		return sanitizeTransportError(err, token)
	}
	if int64(len(raw)) > c.maxBytes {
		return fmt.Errorf("statussdk: response exceeds max bytes (%d)", c.maxBytes)
	}
	if out == nil || len(raw) == 0 {
		return nil
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return fmt.Errorf("statussdk: decode response: %s", RedactToken(err.Error(), token))
	}
	return nil
}

// ListProjects calls the canonical listProjects OpenAPI operation.
func (c *Client) ListProjects(ctx context.Context) (map[string]any, error) {
	var out map[string]any
	if err := c.DoJSON(ctx, http.MethodGet, OpListProjectsPath, nil, &out); err != nil {
		return nil, err
	}
	return out, nil
}
