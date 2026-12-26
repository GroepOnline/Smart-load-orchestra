package redisstore

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func tenantQuotaNoneIndexKey() (string, error) {
	base, err := TenantKey("ctl-" + string(domain.KindTenantQuota))
	if err != nil {
		return "", err
	}
	return base + ":idx:tenant:none", nil
}

func optionalTenantQuotaIndexKey(tenantID string) (string, error) {
	if tenantID == "" {
		return tenantQuotaNoneIndexKey()
	}
	return TenantQuotaTenantIndexKey(tenantID)
}

// CreateTenantQuota atomically creates a TenantQuota entity, advances its
// incarnation counter, and adds its ID to both the primary entity index and its
// same-slot tenant secondary index.
func (s *EntityStore) CreateTenantQuota(ctx context.Context, payload json.RawMessage, tenantID string) error {
	id, err := extractPayloadID(payload)
	if err != nil {
		return err
	}
	entKey, err := EntitySlotKey(domain.KindTenantQuota, id)
	if err != nil {
		return err
	}
	idxKey, err := EntityIndexKey(domain.KindTenantQuota)
	if err != nil {
		return err
	}
	lifeKey, err := EntityLifecycleKey(domain.KindTenantQuota, id)
	if err != nil {
		return err
	}
	tenantIdxKey, err := TenantQuotaTenantIndexKey(tenantID)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	stamped, err := stampPayloadRevision(payload, 1)
	if err != nil {
		return err
	}
	_, err = s.pin.Run(ctx, ControlTenantQuotaCreate,
		[]string{entKey, idxKey, lifeKey, tenantIdxKey},
		[]any{s.nowMs(), id, string(stamped)},
		s.writePin)
	return translateControl(err)
}

// SaveTenantQuotaWithJournal atomically updates a TenantQuota entity under
// If-Match CAS, updates its same-slot tenant secondary index, and appends its
// mutation journal.
func (s *EntityStore) SaveTenantQuotaWithJournal(
	ctx context.Context,
	payload json.RawMessage,
	ifMatch int64,
	prevTenantID, nextTenantID, mutationID string,
	journal json.RawMessage,
	journalTTL time.Duration,
	lifecycle string,
) (int64, error) {
	if ifMatch < 1 {
		return 0, ErrPreconditionRequired
	}
	if ifMatch == math.MaxInt64 {
		return 0, fmt.Errorf("%w: revision overflow", ErrBadInput)
	}
	if mutationID == "" || len(journal) == 0 || journalTTL < time.Millisecond {
		return 0, ErrBadInput
	}
	id, err := extractPayloadID(payload)
	if err != nil {
		return 0, err
	}
	entKey, err := EntitySlotKey(domain.KindTenantQuota, id)
	if err != nil {
		return 0, err
	}
	idxKey, err := EntityIndexKey(domain.KindTenantQuota)
	if err != nil {
		return 0, err
	}
	itemsKey, err := EntityOutboxItemsKey(domain.KindTenantQuota)
	if err != nil {
		return 0, err
	}
	pendingKey, err := EntityOutboxPendingKey(domain.KindTenantQuota)
	if err != nil {
		return 0, err
	}
	expiresKey, err := EntityOutboxExpiresKey(domain.KindTenantQuota)
	if err != nil {
		return 0, err
	}
	metaKey, err := EntityOutboxMetaKey(domain.KindTenantQuota)
	if err != nil {
		return 0, err
	}
	prevIdxKey, err := optionalTenantQuotaIndexKey(prevTenantID)
	if err != nil {
		return 0, fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	nextIdxKey, err := TenantQuotaTenantIndexKey(nextTenantID)
	if err != nil {
		return 0, fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	stamped, err := stampPayloadRevision(payload, ifMatch+1)
	if err != nil {
		return 0, err
	}
	reply, err := s.pin.Run(ctx, ControlTenantQuotaSaveJournal,
		[]string{entKey, idxKey, itemsKey, pendingKey, expiresKey, metaKey, prevIdxKey, nextIdxKey},
		[]any{s.nowMs(), id, ifMatch, string(stamped), mutationID, string(journal), journalTTL.Milliseconds(), lifecycle},
		s.writePin)
	if err != nil {
		return 0, translateControl(err)
	}
	return int64Reply(reply)
}

// RemoveTenantQuotaWithJournal atomically deletes a TenantQuota entity under
// If-Match CAS, removes its ID from its same-slot tenant secondary index, and
// appends its mutation journal.
func (s *EntityStore) RemoveTenantQuotaWithJournal(
	ctx context.Context,
	id string,
	ifMatch int64,
	prevTenantID, mutationID string,
	journal json.RawMessage,
	journalTTL time.Duration,
	lifecycle string,
) error {
	if ifMatch < 1 {
		return ErrPreconditionRequired
	}
	if mutationID == "" || len(journal) == 0 || journalTTL < time.Millisecond {
		return ErrBadInput
	}
	entKey, err := EntitySlotKey(domain.KindTenantQuota, id)
	if err != nil {
		return err
	}
	idxKey, err := EntityIndexKey(domain.KindTenantQuota)
	if err != nil {
		return err
	}
	itemsKey, err := EntityOutboxItemsKey(domain.KindTenantQuota)
	if err != nil {
		return err
	}
	pendingKey, err := EntityOutboxPendingKey(domain.KindTenantQuota)
	if err != nil {
		return err
	}
	expiresKey, err := EntityOutboxExpiresKey(domain.KindTenantQuota)
	if err != nil {
		return err
	}
	metaKey, err := EntityOutboxMetaKey(domain.KindTenantQuota)
	if err != nil {
		return err
	}
	prevIdxKey, err := optionalTenantQuotaIndexKey(prevTenantID)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	_, err = s.pin.Run(ctx, ControlTenantQuotaRemoveJournal,
		[]string{entKey, idxKey, itemsKey, pendingKey, expiresKey, metaKey, prevIdxKey},
		[]any{id, ifMatch, s.nowMs(), mutationID, string(journal), journalTTL.Milliseconds(), lifecycle},
		s.writePin)
	return translateControl(err)
}
