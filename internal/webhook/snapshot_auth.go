package webhook

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	pkgauth "github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
)

var reservedSnapshotHeaders = map[string]struct{}{
	"host":              {},
	"content-length":    {},
	"content-type":      {},
	"transfer-encoding": {},
	"trailer":           {},
	"authorization":     {},
	"user-agent":        {},
	"idempotency-key":   {},
	"webhook-id":        {},
	"webhook-timestamp": {},
	"webhook-signature": {},
}

func validateSnapshotCustomHeaders(headers, headerFiles map[string]string) error {
	if len(headers)+len(headerFiles) > domain.MaxWebhookHeaders {
		return fmt.Errorf("webhook: total snapshot custom headers must not exceed %d", domain.MaxWebhookHeaders)
	}
	seen := make(map[string]struct{}, len(headers)+len(headerFiles))
	for name, value := range headers {
		if err := validateSnapshotHeaderName("headers", name, seen); err != nil {
			return err
		}
		if strings.ContainsAny(value, "\r\n\x00") {
			return fmt.Errorf("webhook: snapshot header %q value must not contain CR, LF, or NUL", name)
		}
	}
	for name, rawPath := range headerFiles {
		if err := validateSnapshotHeaderName("header_files", name, seen); err != nil {
			return err
		}
		if err := validateSnapshotHeaderFilePath(name, rawPath); err != nil {
			return err
		}
	}
	if len(headers) > 0 {
		if err := domain.ValidateResolvedWebhookHeadersSize(headers, nil); err != nil {
			return fmt.Errorf("webhook: %w", err)
		}
	}
	return nil
}

func validateSnapshotHeaderName(field, name string, seen map[string]struct{}) error {
	if name == "" || !isSnapshotHeaderToken(name) {
		return fmt.Errorf("webhook: invalid snapshot %s header name %q", field, name)
	}
	lower := strings.ToLower(name)
	if _, reserved := reservedSnapshotHeaders[lower]; reserved {
		return fmt.Errorf("webhook: snapshot %s header %q is reserved", field, name)
	}
	if _, dup := seen[lower]; dup {
		return fmt.Errorf("webhook: duplicate snapshot header name %q", name)
	}
	seen[lower] = struct{}{}
	return nil
}

var snapshotHeaderTokenTable = func() [256]bool {
	var t [256]bool
	for _, b := range []byte("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789!#$%&'*+-.^_`|~") {
		t[b] = true
	}
	return t
}()

func isSnapshotHeaderToken(s string) bool {
	for i := 0; i < len(s); i++ {
		if !snapshotHeaderTokenTable[s[i]] {
			return false
		}
	}
	return true
}

func validateSnapshotHeaderFilePath(headerName, rawPath string) error {
	if strings.ContainsAny(rawPath, "\r\n\x00") {
		return fmt.Errorf("webhook: snapshot header file path for %q must not contain CR, LF, or NUL", headerName)
	}
	trimmed := strings.TrimSpace(rawPath)
	if trimmed == "" {
		return fmt.Errorf("webhook: snapshot header file path for %q must not be blank", headerName)
	}
	if slices.Contains(strings.FieldsFunc(trimmed, func(r rune) bool { return r == '/' || r == '\\' }), "..") {
		return fmt.Errorf("webhook: snapshot header file path for %q must not contain path traversal segments", headerName)
	}
	return nil
}

type preparedSnapshotAuth struct {
	headers      map[string]string
	tokenSource  pkgauth.TokenSource
	secretValues []string
}

func (e *SnapshotEmitter) preparePushSignerAndAuth(ctx context.Context) (*Signer, *preparedSnapshotAuth, error) {
	secrets, err := e.resolveSecrets(ctx)
	if err != nil {
		return nil, nil, err
	}
	signer, err := NewSigner(secrets)
	if err != nil {
		return nil, nil, err
	}
	prep, err := e.prepareSnapshotAuth()
	if err != nil {
		return nil, nil, prep.redactError(err, "")
	}
	return signer, prep, nil
}

func (e *SnapshotEmitter) prepareSnapshotAuth() (*preparedSnapshotAuth, error) {
	prep := &preparedSnapshotAuth{
		tokenSource: e.tokenSource,
	}
	if len(e.headers) == 0 && len(e.headerFiles) == 0 {
		return prep, nil
	}
	resolvedFiles := make(map[string]string, len(e.headerFiles))
	if len(e.headerFiles) > 0 {
		names := make([]string, 0, len(e.headerFiles))
		for k := range e.headerFiles {
			names = append(names, k)
		}
		slices.Sort(names)
		for _, name := range names {
			val, err := readSnapshotHeaderFile(name, e.headerFiles[name])
			if err != nil {
				return prep, err
			}
			resolvedFiles[name] = val
			prep.secretValues = append(prep.secretValues, val)
		}
	}
	if err := domain.ValidateResolvedWebhookHeadersSize(e.headers, resolvedFiles); err != nil {
		return prep, fmt.Errorf("webhook: %w", err)
	}
	prep.headers = make(map[string]string, len(e.headers)+len(resolvedFiles))
	maps.Copy(prep.headers, e.headers)
	maps.Copy(prep.headers, resolvedFiles)
	return prep, nil
}

func readSnapshotHeaderFile(headerName, rawPath string) (string, error) {
	clean := filepath.Clean(strings.TrimSpace(rawPath))
	raw, err := os.ReadFile(clean)
	if err != nil {
		return "", fmt.Errorf("webhook: read snapshot header file for %q: %w", headerName, err)
	}
	if strings.ContainsRune(string(raw), 0) {
		return "", fmt.Errorf("webhook: snapshot header file for %q contains NUL byte", headerName)
	}
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || strings.ContainsAny(trimmed, "\r\n") {
		return "", fmt.Errorf("webhook: invalid snapshot header file for %q", headerName)
	}
	return trimmed, nil
}

func (p *preparedSnapshotAuth) applyHeaders(dst http.Header) {
	if p == nil || len(p.headers) == 0 {
		return
	}
	names := make([]string, 0, len(p.headers))
	for name := range p.headers {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		dst.Set(name, p.headers[name])
	}
}

func (p *preparedSnapshotAuth) fetchBearerToken(ctx context.Context) (string, error) {
	if p == nil || p.tokenSource == nil {
		return "", nil
	}
	tok, err := p.tokenSource.Token(ctx)
	if err != nil {
		return "", p.redactError(fmt.Errorf("%w: %w", errTokenExchange, err), "")
	}
	tok = strings.TrimSpace(tok)
	if tok == "" || strings.ContainsAny(tok, "\r\n\x00") {
		return "", p.redactError(fmt.Errorf("%w: empty or malformed bearer token", errTokenExchange), tok)
	}
	return tok, nil
}

func (p *preparedSnapshotAuth) redactError(err error, extraToken string) error {
	if err == nil {
		return nil
	}
	msg := err.Error()
	redacted := msg
	if p != nil {
		if redactor, ok := p.tokenSource.(pkgauth.SecretRedactor); ok {
			redacted = redactor.Redact(redacted)
		}
		for _, secret := range p.secretValues {
			if secret != "" {
				redacted = strings.ReplaceAll(redacted, secret, "[redacted]")
			}
		}
	}
	if extraToken != "" {
		redacted = strings.ReplaceAll(redacted, extraToken, "[redacted]")
	}
	if redacted == msg {
		return err
	}
	return &redactedError{
		msg:      redacted,
		sentinel: snapshotSafeErrorSentinel(err),
	}
}

func snapshotSafeErrorSentinel(err error) error {
	if errors.Is(err, ErrSnapshotPushRejected) {
		return ErrSnapshotPushRejected
	}
	return safeErrorSentinel(err)
}

func (e *SnapshotEmitter) sendSignedSnapshot(
	ctx context.Context,
	signer *Signer,
	prep *preparedSnapshotAuth,
	bearerToken string,
	msgID string,
	ts time.Time,
	body []byte,
	seqID int64,
	allowRefresh bool,
) (SnapshotPushResult, bool, time.Duration, bool) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.endpoint, bytes.NewReader(body))
	if err != nil {
		return SnapshotPushResult{SequenceID: seqID, Err: prep.redactError(err, bearerToken)}, false, 0, false
	}
	prep.applyHeaders(req.Header)
	if bearerToken != "" {
		req.Header.Set("Authorization", "Bearer "+bearerToken)
	}
	req.Header.Set("Content-Type", eventJSONContentType)
	if err := signer.ApplyHeaders(req.Header, msgID, ts, body); err != nil {
		return SnapshotPushResult{SequenceID: seqID, Err: prep.redactError(err, bearerToken)}, false, 0, false
	}

	resp, err := e.client.Do(req)
	if err != nil {
		retryable := ctx.Err() == nil && !errors.Is(err, ErrInvalidEndpoint) && !errors.Is(err, ErrBlockedAddress)
		return SnapshotPushResult{MessageID: msgID, SequenceID: seqID, Err: prep.redactError(err, bearerToken)}, retryable, 0, false
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, deadLetterSnippetBytes))
	_ = resp.Body.Close()

	if resp.StatusCode == http.StatusUnauthorized && allowRefresh && prep != nil && prep.tokenSource != nil && prep.tokenSource.Invalidate(bearerToken) {
		return SnapshotPushResult{}, false, 0, true
	}
	if resp.StatusCode >= http.StatusOK && resp.StatusCode < http.StatusMultipleChoices {
		return SnapshotPushResult{MessageID: msgID, OK: true, StatusCode: resp.StatusCode, SequenceID: seqID}, false, 0, false
	}
	retryable := isRetryableSnapshotStatus(resp.StatusCode)
	var retryAfter time.Duration
	if retryable {
		retryAfter, _ = parseRetryAfter(resp.Header.Get(retryAfterHeader), ts)
	}
	err = fmt.Errorf("%w: HTTP %d", ErrSnapshotPushRejected, resp.StatusCode)
	return SnapshotPushResult{
		MessageID:  msgID,
		StatusCode: resp.StatusCode,
		SequenceID: seqID,
		Err:        err,
	}, retryable, retryAfter, false
}

type snapshotFenceGuard struct {
	mu sync.RWMutex
	fn func(ctx context.Context) error
}

func (g *snapshotFenceGuard) set(fn func(ctx context.Context) error) {
	g.mu.Lock()
	g.fn = fn
	g.mu.Unlock()
}

func (g *snapshotFenceGuard) validate(ctx context.Context) error {
	g.mu.RLock()
	fn := g.fn
	g.mu.RUnlock()
	if fn == nil {
		return nil
	}
	return fn(ctx)
}
