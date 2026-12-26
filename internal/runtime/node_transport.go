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

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
)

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
