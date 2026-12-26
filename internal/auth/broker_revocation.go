package auth

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"time"
)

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
		sort.Strings(ids)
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
