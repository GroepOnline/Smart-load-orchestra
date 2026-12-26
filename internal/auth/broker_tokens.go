package auth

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
	"strings"
	"time"
)

// IssueAttemptToken resolves req.SecretRef through the configured auth.Resolver
// (enforcing AllowedBindings), mints a single-repository installation token
// bounded by req.LeaseTTL, and records the revocation handle for req.AttemptID.
func (b *GitHubAppBroker) IssueAttemptToken(ctx context.Context, req AttemptCredentialRequest) (MintedCredential, error) {
	if strings.TrimSpace(req.AttemptID) == "" || strings.TrimSpace(req.SecretRefID) == "" {
		return MintedCredential{}, fmt.Errorf("%w: attempt_id and secret_ref are required", ErrInvalidSecretRef)
	}
	if req.LeaseTTL <= 0 {
		return MintedCredential{}, fmt.Errorf("%w: lease TTL must be positive", ErrInvalidSecretRef)
	}
	repoName, err := parseRepositoryName(req.Repository)
	if err != nil {
		return MintedCredential{}, err
	}
	resolved, err := b.resolver.Resolve(ctx, req.SecretRef, b.binding)
	if err != nil {
		return MintedCredential{}, err
	}
	mat, err := parseGitHubAppSecret(resolved.RevealBytes())
	if err != nil {
		return MintedCredential{}, err
	}
	aeadKeys, err := b.resolveHandleKeys(ctx)
	if err != nil {
		return MintedCredential{}, err
	}
	now := b.now().UTC()
	appJWT, err := signGitHubAppJWT(mat, now, req.LeaseTTL)
	if err != nil {
		return MintedCredential{}, err
	}
	token, expiresAt, upstreamExpiresAt, err := b.mintInstallationToken(ctx, mat.InstallationID, repoName, appJWT, now, req.LeaseTTL)
	if err != nil {
		return MintedCredential{}, err
	}
	ttl := handleLedgerTTL(now, upstreamExpiresAt)
	handleID, err := generateHandleID()
	if err != nil {
		return MintedCredential{}, b.compensateUnpersistedToken(ctx, req.AttemptID, token, now.Add(ttl), err)
	}
	sealed, err := sealTokenHandle(aeadKeys[0], req.AttemptID, sealedHandlePayload{
		Token:     token,
		ExpiresAt: expiresAt,
	})
	if err != nil {
		return MintedCredential{}, b.compensateUnpersistedToken(ctx, req.AttemptID, token, now.Add(ttl), err)
	}
	if err := b.handleStore.Put(ctx, req.AttemptID, handleID, sealed, ttl); err != nil {
		return MintedCredential{}, b.compensateUnpersistedToken(ctx, req.AttemptID, token, now.Add(ttl), fmt.Errorf("auth: persist token handle: %w", err))
	}
	return MintedCredential{
		SecretRef: req.SecretRefID,
		Token:     token,
		ExpiresAt: expiresAt,
		HandleID:  handleID,
	}, nil
}

func (b *GitHubAppBroker) recordFallbackToken(attemptID, token string, expiresAt time.Time) {
	now := b.now().UTC()
	b.fallbackMu.Lock()
	defer b.fallbackMu.Unlock()
	if b.fallbackTokens == nil {
		b.fallbackTokens = make(map[string][]fallbackRevocationToken)
	}
	for id, entries := range b.fallbackTokens {
		kept := entries[:0]
		for _, entry := range entries {
			if entry.expiresAt.After(now) {
				kept = append(kept, entry)
			}
		}
		if len(kept) == 0 {
			delete(b.fallbackTokens, id)
		} else {
			b.fallbackTokens[id] = kept
		}
	}
	b.fallbackTokens[attemptID] = append(b.fallbackTokens[attemptID], fallbackRevocationToken{
		token:     token,
		expiresAt: expiresAt,
	})
}

func (b *GitHubAppBroker) compensateUnpersistedToken(ctx context.Context, attemptID, token string, expiresAt time.Time, primaryErr error) error {
	if revErr := b.revokeSingleToken(context.WithoutCancel(ctx), token); revErr != nil {
		b.recordFallbackToken(attemptID, token, expiresAt)
		return errors.Join(primaryErr, fmt.Errorf("auth: compensating revoke failed: %w", revErr))
	}
	return primaryErr
}

func (b *GitHubAppBroker) mintInstallationToken(ctx context.Context, installationID, repoName, appJWT string, now time.Time, leaseTTL time.Duration) (string, time.Time, time.Time, error) {
	payload, err := json.Marshal(struct {
		Repositories []string          `json:"repositories"`
		Permissions  map[string]string `json:"permissions"`
	}{
		Repositories: []string{repoName},
		Permissions:  map[string]string{"contents": "read"},
	})
	if err != nil {
		return "", time.Time{}, time.Time{}, err
	}
	reqCtx, cancel := context.WithTimeout(ctx, b.timeout)
	defer cancel()
	endpoint := b.apiBaseURL + "/app/installations/" + url.PathEscape(installationID) + "/access_tokens"
	httpReq, err := http.NewRequestWithContext(reqCtx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return "", time.Time{}, time.Time{}, fmt.Errorf("auth: build github token request: %w", err)
	}
	httpReq.Header.Set("Authorization", "Bearer "+appJWT)
	httpReq.Header.Set("Accept", "application/vnd.github+json")
	httpReq.Header.Set("Content-Type", "application/json")
	res, err := b.client.Do(httpReq)
	if err != nil {
		return "", time.Time{}, time.Time{}, fmt.Errorf("auth: mint github installation token: %w", err)
	}
	defer func() { _ = res.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(res.Body, b.maxBytes+1))
	if err != nil {
		return "", time.Time{}, time.Time{}, fmt.Errorf("auth: read github token response: %w", err)
	}
	if int64(len(raw)) > b.maxBytes {
		return "", time.Time{}, time.Time{}, errors.New("auth: github token response exceeds configured byte limit")
	}
	if res.StatusCode != http.StatusCreated && res.StatusCode != http.StatusOK {
		return "", time.Time{}, time.Time{}, fmt.Errorf("auth: github token endpoint returned HTTP %d", res.StatusCode)
	}
	var body struct {
		Token     string    `json:"token"`
		ExpiresAt time.Time `json:"expires_at"`
	}
	if err := json.Unmarshal(raw, &body); err != nil || strings.TrimSpace(body.Token) == "" || body.ExpiresAt.IsZero() {
		return "", time.Time{}, time.Time{}, errors.New("auth: github token response missing token or expires_at")
	}
	upstreamExpiresAt := body.ExpiresAt.UTC()
	leaseBound := now.Add(leaseTTL).UTC()
	expiresAt := upstreamExpiresAt
	if expiresAt.After(leaseBound) {
		expiresAt = leaseBound
	}
	return body.Token, expiresAt, upstreamExpiresAt, nil
}

// LoadAttemptToken loads and decrypts one stored handle for (attemptID,
// handleID) in memory so idempotent credential replays during a live lease
// never require storing plaintext tokens in IdempotencyStore.
func (b *GitHubAppBroker) LoadAttemptToken(ctx context.Context, attemptID, handleID string) (string, error) {
	if strings.TrimSpace(attemptID) == "" || strings.TrimSpace(handleID) == "" {
		return "", fmt.Errorf("%w: attempt_id and handle_id are required", ErrInvalidSecretRef)
	}
	sealed, ok, err := b.handleStore.Get(ctx, attemptID, handleID)
	if err != nil {
		return "", fmt.Errorf("auth: load token handle: %w", err)
	}
	if !ok {
		return "", fmt.Errorf("%w: handle %q", ErrSecretNotFound, handleID)
	}
	aeadKeys, err := b.resolveHandleKeys(ctx)
	if err != nil {
		return "", err
	}
	payload, err := openTokenHandleWithKeys(aeadKeys, attemptID, sealed)
	if err != nil {
		return "", err
	}
	if !payload.ExpiresAt.IsZero() && !b.now().Before(payload.ExpiresAt) {
		return "", fmt.Errorf("%w: handle %q expired", ErrSecretNotFound, handleID)
	}
	return payload.Token, nil
}

func (b *GitHubAppBroker) revokeSingleToken(ctx context.Context, token string) error {
	reqCtx, cancel := context.WithTimeout(ctx, b.timeout)
	defer cancel()
	endpoint := b.apiBaseURL + "/installation/token"
	httpReq, err := http.NewRequestWithContext(reqCtx, http.MethodDelete, endpoint, nil)
	if err != nil {
		return fmt.Errorf("auth: build github revoke request: %w", err)
	}
	httpReq.Header.Set("Authorization", "Bearer "+token)
	httpReq.Header.Set("Accept", "application/vnd.github+json")
	res, err := b.client.Do(httpReq)
	if err != nil {
		return fmt.Errorf("auth: revoke github installation token: %w", err)
	}
	defer func() { _ = res.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, b.maxBytes))
	if res.StatusCode == http.StatusNoContent || res.StatusCode == http.StatusOK || res.StatusCode == http.StatusUnauthorized {
		return nil
	}
	return fmt.Errorf("auth: github token revocation returned HTTP %d", res.StatusCode)
}

func (b *GitHubAppBroker) revokeOneHandle(ctx context.Context, aeadKeys [][]byte, attemptID, handleID string, sealed []byte) error {
	payload, err := openTokenHandleWithKeys(aeadKeys, attemptID, sealed)
	if err != nil {
		return fmt.Errorf("auth: unseal handle %s: %w", handleID, err)
	}
	if err := b.revokeSingleToken(ctx, payload.Token); err != nil {
		return fmt.Errorf("auth: revoke handle %s: %w", handleID, err)
	}
	if err := b.handleStore.Delete(ctx, attemptID, handleID); err != nil {
		return fmt.Errorf("auth: delete confirmed handle %s: %w", handleID, err)
	}
	return nil
}

func (b *GitHubAppBroker) takeFallbackTokens(attemptID string) []fallbackRevocationToken {
	now := b.now().UTC()
	b.fallbackMu.Lock()
	defer b.fallbackMu.Unlock()
	entries := b.fallbackTokens[attemptID]
	if len(entries) == 0 {
		return nil
	}
	delete(b.fallbackTokens, attemptID)
	live := make([]fallbackRevocationToken, 0, len(entries))
	for _, entry := range entries {
		if entry.expiresAt.After(now) {
			live = append(live, entry)
		}
	}
	return live
}

func (b *GitHubAppBroker) requeueFallbackTokens(attemptID string, entries []fallbackRevocationToken) {
	if len(entries) == 0 {
		return
	}
	b.fallbackMu.Lock()
	defer b.fallbackMu.Unlock()
	if b.fallbackTokens == nil {
		b.fallbackTokens = make(map[string][]fallbackRevocationToken)
	}
	b.fallbackTokens[attemptID] = append(b.fallbackTokens[attemptID], entries...)
}

func (b *GitHubAppBroker) revokeFallbackTokens(ctx context.Context, attemptID string) (int, []error) {
	entries := b.takeFallbackTokens(attemptID)
	if len(entries) == 0 {
		return 0, nil
	}
	var (
		failed []fallbackRevocationToken
		errs   []error
	)
	for _, entry := range entries {
		if err := b.revokeSingleToken(ctx, entry.token); err != nil {
			failed = append(failed, entry)
			errs = append(errs, fmt.Errorf("auth: revoke fallback token: %w", err))
		}
	}
	b.requeueFallbackTokens(attemptID, failed)
	return len(entries), errs
}

// RevokeAttemptHandle loads, decrypts, revokes, and deletes a single handle
// for (attemptID, handleID) without touching other handles for the same
// attempt.
func (b *GitHubAppBroker) RevokeAttemptHandle(ctx context.Context, attemptID, handleID string) error {
	if strings.TrimSpace(attemptID) == "" || strings.TrimSpace(handleID) == "" {
		return fmt.Errorf("%w: attempt_id and handle_id are required", ErrInvalidSecretRef)
	}
	sealed, ok, err := b.handleStore.Get(ctx, attemptID, handleID)
	if err != nil {
		return fmt.Errorf("auth: load token handle: %w", err)
	}
	if !ok {
		return nil
	}
	aeadKeys, err := b.resolveHandleKeys(ctx)
	if err != nil {
		return err
	}
	return b.revokeOneHandle(ctx, aeadKeys, attemptID, handleID, sealed)
}

// RevokeAttemptToken revokes all minted handles for attemptID, returning any
// store, decryption, or upstream revocation error. Callers that need to
// distinguish confirmed revocation from no-op attempts should use
// RevokeAttemptTokenWithOutcome.
func (b *GitHubAppBroker) RevokeAttemptToken(ctx context.Context, attemptID string) error {
	_, err := b.RevokeAttemptTokenWithOutcome(ctx, attemptID)
	return err
}

// RevokeAttemptTokenWithOutcome loads all sealed handles (plus any in-memory
// fallback tokens whose initial handle persistence and revoke both failed) for
// attemptID, calls DELETE /installation/token for each, removes only confirmed
// handles (204, 200, or 401), and retains failed handles while returning
// RevocationOutcomeFailed and a non-nil error.
func (b *GitHubAppBroker) RevokeAttemptTokenWithOutcome(ctx context.Context, attemptID string) (RevocationOutcome, error) {
	if strings.TrimSpace(attemptID) == "" {
		return RevocationOutcomeFailed, fmt.Errorf("%w: attempt_id is required", ErrInvalidSecretRef)
	}
	sealedHandles, listErr := b.handleStore.List(ctx, attemptID)
	fallbackAttempted, errs := b.revokeFallbackTokens(ctx, attemptID)
	if listErr != nil {
		errs = append([]error{fmt.Errorf("auth: list token handles: %w", listErr)}, errs...)
		return RevocationOutcomeFailed, errors.Join(errs...)
	}
	if len(sealedHandles) == 0 && fallbackAttempted == 0 {
		return RevocationOutcomeNoneIssued, nil
	}
	if len(sealedHandles) > 0 {
		aeadKeys, err := b.resolveHandleKeys(ctx)
		if err != nil {
			errs = append(errs, err)
			return RevocationOutcomeFailed, errors.Join(errs...)
		}
		ids := make([]string, 0, len(sealedHandles))
		for handleID := range sealedHandles {
			ids = append(ids, handleID)
		}
		slices.Sort(ids)
		for _, handleID := range ids {
			if err := b.revokeOneHandle(ctx, aeadKeys, attemptID, handleID, sealedHandles[handleID]); err != nil {
				errs = append(errs, err)
			}
		}
	}
	if len(errs) > 0 {
		return RevocationOutcomeFailed, errors.Join(errs...)
	}
	return RevocationOutcomeRevoked, nil
}
