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
	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"io"
	"math"
	"net/http"
	"os"
	"strconv"
	"strings"
)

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

// UploadArtifact requests an STS-scoped presigned PUT URL from Plane 2 (carrying
// the computed SHA-256 digest and byte size for downstream verification) and
// streams body directly to object storage without attaching the node bearer
// JWT.
func (c *NodeClient) UploadArtifact(ctx context.Context, attemptID string, fenceToken int64, artifactPath string, body io.Reader) error {
	uploadBody, sha256Hex, sizeBytes, cleanup, err := measureArtifactUploadBody(body)
	if err != nil {
		return err
	}
	defer cleanup()
	presigned, err := c.PresignArtifact(ctx, attemptID, fenceToken, PresignRequest{
		ArtifactPath: artifactPath,
		Method:       http.MethodPut,
		SHA256:       sha256Hex,
		SizeBytes:    sizeBytes,
	})
	if err != nil {
		return err
	}
	reqCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPut, presigned.URL, uploadBody)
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

func measureArtifactUploadBody(body io.Reader) (io.Reader, string, int64, func(), error) {
	noop := func() {}
	if body == nil {
		sum := sha256.Sum256(nil)
		return bytes.NewReader(nil), hex.EncodeToString(sum[:]), 0, noop, nil
	}
	if rs, ok := body.(io.ReadSeeker); ok {
		pos, err := rs.Seek(0, io.SeekCurrent)
		if err == nil {
			h := sha256.New()
			n, copyErr := io.Copy(h, rs)
			if copyErr != nil {
				return nil, "", 0, noop, fmt.Errorf("runtime: hash artifact body: %w", copyErr)
			}
			if _, seekErr := rs.Seek(pos, io.SeekStart); seekErr != nil {
				return nil, "", 0, noop, fmt.Errorf("runtime: rewind artifact body: %w", seekErr)
			}
			return rs, hex.EncodeToString(h.Sum(nil)), n, noop, nil
		}
	}
	return spoolArtifactUploadBody(body)
}

func spoolArtifactUploadBody(body io.Reader) (io.Reader, string, int64, func(), error) {
	noop := func() {}
	tmp, err := os.CreateTemp("", "chef-artifact-upload-*")
	if err != nil {
		return nil, "", 0, noop, fmt.Errorf("runtime: create artifact upload spool: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
	}
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(tmp, h), body)
	if err != nil {
		cleanup()
		return nil, "", 0, noop, fmt.Errorf("runtime: spool artifact body: %w", err)
	}
	if _, err := tmp.Seek(0, io.SeekStart); err != nil {
		cleanup()
		return nil, "", 0, noop, fmt.Errorf("runtime: rewind artifact upload spool: %w", err)
	}
	return tmp, hex.EncodeToString(h.Sum(nil)), n, cleanup, nil
}

// PresignUpstreamArtifacts requests lease-fenced read-only presigned GET URLs
// and stored SHA-256 digests for artifacts produced by a direct upstream
// dependency job.
func (c *NodeClient) PresignUpstreamArtifacts(ctx context.Context, attemptID string, fenceToken int64, req UpstreamArtifactRequest) ([]UpstreamArtifactDownload, error) {
	if err := validatePathID("attempt id", attemptID); err != nil {
		return nil, err
	}
	if err := validateFenceToken(fenceToken); err != nil {
		return nil, err
	}
	if strings.TrimSpace(req.UpstreamJobID) == "" || strings.TrimSpace(req.ArtifactPath) == "" {
		return nil, errors.New("runtime: upstream artifact presign requires upstream_job_id and artifact_path")
	}
	var out UpstreamArtifactDownloadsResponse
	if err := c.do(ctx, http.MethodPost, "/v1/node/attempts/"+attemptID+"/artifacts/upstream", req, &out, http.StatusOK, &fenceToken); err != nil {
		return nil, err
	}
	return out.Items, nil
}

// FetchPresignedArtifact streams a presigned read-only artifact URL directly
// into dst without attaching the node bearer JWT.
func (c *NodeClient) FetchPresignedArtifact(ctx context.Context, rawURL string, dst io.Writer) (int64, error) {
	reqCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, rawURL, nil)
	if err != nil {
		return 0, fmt.Errorf("runtime: build presigned upstream artifact GET: %w", err)
	}
	res, err := c.client.Do(req)
	if err != nil {
		return 0, fmt.Errorf("runtime: fetch presigned upstream artifact: %w", err)
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, c.maxResponse))
		return 0, fmt.Errorf("runtime: fetch presigned upstream artifact returned HTTP %d", res.StatusCode)
	}
	n, err := io.Copy(dst, res.Body)
	if err != nil {
		return n, fmt.Errorf("runtime: stream presigned upstream artifact: %w", err)
	}
	return n, nil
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

type endpointTransportError struct {
	err error
}

func (e *endpointTransportError) Error() string { return e.err.Error() }
func (e *endpointTransportError) Unwrap() error { return e.err }

func (c *NodeClient) doEndpoint(ctx context.Context, method, target string, raw []byte, key string, fenceToken *int64) (*http.Response, error, error) {
	res, usedToken, err := auth.DoWithAuthRetry(
		ctx,
		c.tokens,
		func(tok string) (*http.Request, error) {
			return c.newRequest(ctx, method, target, raw, key, fenceToken, tok)
		},
		func(req *http.Request) (*http.Response, error) {
			resp, doErr := c.client.Do(req)
			if doErr != nil {
				return nil, &endpointTransportError{err: doErr}
			}
			return resp, nil
		},
	)
	if err != nil {
		var transportErr *endpointTransportError
		if errors.As(err, &transportErr) {
			return nil, auth.RedactError(c.tokens, transportErr.err, usedToken), nil
		}
		return nil, nil, auth.RedactError(c.tokens, err, usedToken)
	}
	return res, nil, nil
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
