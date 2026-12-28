package auth

import (
	"context"
	"net/http"
	"strings"
	"time"
)

func checkWebhookReplay(
	ctx context.Context,
	store *ValkeyRevocationStore,
	local *webhookReplayStore,
	metrics *RevocationMetrics,
	webhookID string,
	ttl time.Duration,
	now time.Time,
) int {
	if store != nil {
		outcome, err := store.CheckAndRecordWebhookID(ctx, webhookID, ttl)
		if err != nil || outcome == WebhookReplayUnavailable {
			metrics.RecordWebhookStoreError()
			return http.StatusServiceUnavailable
		}
		if outcome == WebhookReplayDuplicate {
			return http.StatusUnauthorized
		}
		return 0
	}
	if local != nil && !local.checkAndRecord(webhookID, now) {
		return http.StatusUnauthorized
	}
	return 0
}

func forgetWebhookReplay(ctx context.Context, store *ValkeyRevocationStore, local *webhookReplayStore, webhookID string) {
	if store != nil {
		_ = store.ForgetWebhookID(ctx, webhookID)
		return
	}
	local.forget(webhookID)
}

func applyLifecycleRevocation(
	ctx context.Context,
	store *ValkeyRevocationStore,
	denylist *RevocationDenylist,
	ttl time.Duration,
	payload lifecycleWebhookPayload,
	eventTime time.Time,
) lifecycleRevocationResult {
	switch payload.EventType {
	case "account.suspended", "group.membership_changed":
		return revokeIdentifiers(ctx, store, denylist, ttl, payload.SubjectID, "", eventTime)
	case "session.revoked":
		return revokeIdentifiers(ctx, store, denylist, ttl, payload.SubjectID, payload.SessionID, eventTime)
	case "grant.revoked":
		return revokeIdentifiers(ctx, store, denylist, ttl, payload.SubjectID, payload.GrantID, eventTime)
	case "account.resumed":
		return unrevokeSubject(ctx, store, denylist, ttl, payload.SubjectID, eventTime)
	case "group.created", "group.updated", "group.removed":
		return lifecycleRevocationResult{action: "acknowledged", ok: true}
	default:
		return lifecycleRevocationResult{action: "ignored", ok: true}
	}
}

func unrevokeSubject(
	ctx context.Context,
	store *ValkeyRevocationStore,
	denylist *RevocationDenylist,
	ttl time.Duration,
	subjectID string,
	eventTime time.Time,
) lifecycleRevocationResult {
	if store != nil {
		cleared, ok, _, err := store.UnrevokeSubjectAt(ctx, subjectID, ttl, eventTime)
		if err != nil {
			return lifecycleRevocationResult{ok: false, storeErr: err}
		}
		if !ok {
			return lifecycleRevocationResult{ok: false}
		}
		_, _ = denylist.unrevokeSubjectAt(subjectID, ttl, eventTime)
		return lifecycleRevocationResult{action: "resumed", cleared: cleared, ok: true}
	}
	cleared, ok := denylist.unrevokeSubjectAt(subjectID, ttl, eventTime)
	if !ok {
		return lifecycleRevocationResult{ok: false}
	}
	return lifecycleRevocationResult{action: "resumed", cleared: cleared, ok: true}
}

func revokeIdentifiers(
	ctx context.Context,
	store *ValkeyRevocationStore,
	denylist *RevocationDenylist,
	ttl time.Duration,
	subjectID, tokenID string,
	eventTime time.Time,
) lifecycleRevocationResult {
	sub := strings.TrimSpace(subjectID)
	tokID := strings.TrimSpace(tokenID)
	revoked := false
	if sub != "" {
		subRevoked, ok, err := revokeSubjectBacked(ctx, store, denylist, sub, ttl, eventTime)
		if err != nil {
			return lifecycleRevocationResult{ok: false, storeErr: err}
		}
		if !ok {
			return lifecycleRevocationResult{ok: false}
		}
		if subRevoked {
			revoked = true
		}
	}
	if tokID != "" {
		ok, err := revokeJTIBacked(ctx, store, denylist, tokID, ttl)
		if err != nil {
			return lifecycleRevocationResult{ok: false, storeErr: err}
		}
		if !ok {
			return lifecycleRevocationResult{ok: false}
		}
		revoked = true
	}
	action := "revoked"
	if !revoked {
		action = "ignored"
	}
	return lifecycleRevocationResult{action: action, revoked: revoked, ok: true}
}

func revokeSubjectBacked(
	ctx context.Context,
	store *ValkeyRevocationStore,
	denylist *RevocationDenylist,
	sub string,
	ttl time.Duration,
	eventTime time.Time,
) (revoked, ok bool, err error) {
	if store != nil {
		revoked, ok, _, err = store.RevokeSubjectAt(ctx, sub, ttl, eventTime)
		if err != nil || !ok {
			return false, false, err
		}
		_, _ = denylist.revokeSubjectAt(sub, ttl, eventTime)
		return revoked, true, nil
	}
	revoked, ok = denylist.revokeSubjectAt(sub, ttl, eventTime)
	return revoked, ok, nil
}

func revokeJTIBacked(
	ctx context.Context,
	store *ValkeyRevocationStore,
	denylist *RevocationDenylist,
	jti string,
	ttl time.Duration,
) (ok bool, err error) {
	if store != nil {
		ok, _, err = store.RevokeJTI(ctx, jti, ttl)
		if err != nil || !ok {
			return false, err
		}
		_ = denylist.RevokeJTI(jti, ttl)
		return true, nil
	}
	return denylist.RevokeJTI(jti, ttl), nil
}
