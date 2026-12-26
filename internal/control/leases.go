package control

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func (s *Service) releaseLeaseProjection(ctx context.Context, l domain.ExclusiveLease) error {
	err := s.deps.Leases.Release(ctx, l.Key, l.HolderID, l.FenceToken)
	if err != nil {
		err = translateError(err)
		// Missing, expired or superseded fence state already means this exact
		// lease no longer authorizes anything; retrying that post-delete projection
		// must converge without touching the newer fence.
		if ce, ok := AsControlError(err); ok && (ce.Code == ErrCodeLeaseExpired || ce.Code == ErrCodeStateConflict || ce.Code == ErrCodeFenceMismatch) {
			return nil
		}
		return err
	}
	return nil
}

// --- ExclusiveLeases ---

func (s *Service) ListExclusiveLeases(ctx context.Context, cursor string, limit int) (ListPage[domain.ExclusiveLease], error) {
	return listEntities[domain.ExclusiveLease](ctx, s, domain.KindExclusiveLease, cursor, limit)
}

func validWorkerLeaseKey(key string) bool {
	prefix, rest, ok := strings.Cut(key, ":")
	if !ok || prefix != "worker" {
		return false
	}
	component, duty, found := strings.Cut(rest, ":")
	return found && component != "" && duty != "" && !strings.Contains(duty, ":")
}

func validateWorkerLeaseTTL(ttlMS int64) error {
	if ttlMS < 1 || ttlMS > math.MaxInt64/int64(time.Millisecond) {
		return unprocessable(ErrCodeUnprocessable, "worker lease ttl_ms is outside the portable duration range", nil)
	}
	return nil
}

// AcquireWorkerLease atomically allocates the next Redis fence and records a
// worker singleton lease entity. It is deliberately non-idempotent: retrying a
// timed-out acquisition as a new request can never replay an expired lock as
// success. If entity persistence fails after the atomic acquire, the service
// best-effort releases exactly the holder+fence it just created; expiry remains
// the safe fallback when compensation is impossible.
func (s *Service) AcquireWorkerLease(ctx context.Context, key, holderID string, ttlMS int64) (domain.ExclusiveLease, int64, error) {
	if !validWorkerLeaseKey(key) {
		return domain.ExclusiveLease{}, 0, unprocessable(ErrCodeUnprocessable, "worker lease key must match worker:<component>:<duty>", nil)
	}
	if strings.TrimSpace(holderID) == "" {
		return domain.ExclusiveLease{}, 0, unprocessable(ErrCodeUnprocessable, "worker lease holder_id is required", nil)
	}
	if err := validateWorkerLeaseTTL(ttlMS); err != nil {
		return domain.ExclusiveLease{}, 0, err
	}
	expiresAt := s.nowUTC().Add(time.Duration(ttlMS) * time.Millisecond)
	fence, err := s.deps.Leases.AcquireNext(ctx, key, holderID, expiresAt)
	if err != nil {
		return domain.ExclusiveLease{}, 0, translateError(err)
	}
	id, err := s.deps.IDs.NewEntityID(domain.KindExclusiveLease)
	if err != nil {
		if releaseErr := s.deps.Leases.Release(ctx, key, holderID, fence); releaseErr != nil {
			return domain.ExclusiveLease{}, 0, fmt.Errorf("allocate worker lease entity id: %w; compensation release failed: %v", err, translateError(releaseErr))
		}
		return domain.ExclusiveLease{}, 0, fmt.Errorf("allocate worker lease entity id: %w", err)
	}
	candidate := domain.ExclusiveLease{
		Envelope:   domain.Envelope{ID: id},
		Key:        key,
		HolderID:   holderID,
		FenceToken: fence,
		ExpiresAt:  expiresAt,
	}
	created, rev, err := createEntity(ctx, s, domain.KindExclusiveLease, MutateOptions{IdempotencyKey: "worker-lease-acquire:" + id + ":" + strconv.FormatInt(fence, 10)}, candidate,
		func(v *domain.ExclusiveLease) *domain.Envelope { return &v.Envelope }, nil)
	if err != nil {
		if releaseErr := s.deps.Leases.Release(ctx, key, holderID, fence); releaseErr != nil {
			return domain.ExclusiveLease{}, 0, fmt.Errorf("persist worker lease entity: %w; compensation release failed: %v", err, translateError(releaseErr))
		}
		return domain.ExclusiveLease{}, 0, err
	}
	if created.Key != key || created.HolderID != holderID || created.FenceToken != fence || !created.ExpiresAt.Equal(expiresAt) {
		return domain.ExclusiveLease{}, 0, fmt.Errorf("worker lease persistence returned inconsistent lease identity")
	}
	return created, rev, nil
}

// CreateExclusiveLease enforces ApprovalPolicy(deploy:prod) for lease keys inside the configured deploy approval boundary and acquires the lease.
func (s *Service) CreateExclusiveLease(ctx context.Context, opts MutateOptions, l domain.ExclusiveLease) (domain.ExclusiveLease, int64, error) {
	var guards []func(context.Context) error
	if s.cfg.ApprovalPolicy.GuardsDeployKey(l.Key) {
		reqHash, err := canonicalRequestHash("create:exclusive_lease", l.Key, l)
		if err != nil {
			return domain.ExclusiveLease{}, 0, err
		}
		operation := "create:exclusive_lease:" + reqHash
		guards = append(guards, func(ctx context.Context) error {
			return s.requireApproval(ctx, domain.ApprovalDeployProd, l.Key, opts, operation)
		})
	}
	return createEntity(ctx, s, domain.KindExclusiveLease, opts, l, func(v *domain.ExclusiveLease) *domain.Envelope { return &v.Envelope },
		func(ctx context.Context, created domain.ExclusiveLease) error {
			_, err := s.deps.Leases.Acquire(ctx, created.Key, created.HolderID, created.FenceToken, created.ExpiresAt)
			return translateError(err)
		}, guards...)
}

func (s *Service) GetExclusiveLease(ctx context.Context, id string) (domain.ExclusiveLease, int64, error) {
	return getEntity[domain.ExclusiveLease](ctx, s, domain.KindExclusiveLease, id)
}

// RenewWorkerLease extends one worker singleton lease using a server-side TTL.
// It reuses the ordinary lease update path so Redis renewal, If-Match,
// optimistic revisioning and mutation journaling remain identical, while the
// worker-only key boundary keeps this endpoint outside deploy lease administration.
func (s *Service) RenewWorkerLease(ctx context.Context, id string, opts MutateOptions, ttlMS int64) (domain.ExclusiveLease, int64, error) {
	if err := validateWorkerLeaseTTL(ttlMS); err != nil {
		return domain.ExclusiveLease{}, 0, err
	}
	cur, _, err := s.GetExclusiveLease(ctx, id)
	if err != nil {
		return domain.ExclusiveLease{}, 0, err
	}
	if !validWorkerLeaseKey(cur.Key) {
		return domain.ExclusiveLease{}, 0, unprocessable(ErrCodeUnprocessable, "lease is not a worker singleton lease", nil)
	}
	candidate := cur
	candidate.ExpiresAt = s.nowUTC().Add(time.Duration(ttlMS) * time.Millisecond)
	return s.PutExclusiveLease(ctx, id, opts, candidate)
}

// ReleaseWorkerLease releases one held worker singleton lease through the
// ordinary journaled lease-delete mutation. The worker-only key check happens
// before delegation; the delete path then owns If-Match validation, crash
// recovery and Redis release replay. Removing the current-state entity does
// not erase fence authority because Redis retains last_fence independently in
// the lease hash, while the mutation journal/outbox remain the audit evidence.
func (s *Service) ReleaseWorkerLease(ctx context.Context, id string, opts MutateOptions) error {
	cur, _, err := s.GetExclusiveLease(ctx, id)
	if err != nil {
		return err
	}
	if !validWorkerLeaseKey(cur.Key) {
		return unprocessable(ErrCodeUnprocessable, "lease is not a worker singleton lease", nil)
	}
	return s.DeleteExclusiveLease(ctx, id, opts)
}

// PutExclusiveLease updates/renews an ExclusiveLease behind fence checks and the configured deploy approval boundary.
func (s *Service) PutExclusiveLease(ctx context.Context, id string, opts MutateOptions, l domain.ExclusiveLease) (domain.ExclusiveLease, int64, error) {
	cur, _, err := getEntity[domain.ExclusiveLease](ctx, s, domain.KindExclusiveLease, id)
	if err != nil {
		return domain.ExclusiveLease{}, 0, err
	}
	if l.Key != cur.Key || l.HolderID != cur.HolderID || l.FenceToken != cur.FenceToken {
		return domain.ExclusiveLease{}, 0, unprocessable(ErrCodeUnprocessable, "lease key, holder_id and fence_token are immutable", nil)
	}
	var validationGuards, commitGuards []func(context.Context) error
	if s.cfg.ApprovalPolicy.GuardsDeployKey(cur.Key) {
		reqHash, err := canonicalRequestHash("put:exclusive_lease", id, l)
		if err != nil {
			return domain.ExclusiveLease{}, 0, err
		}
		operation := "put:exclusive_lease:" + reqHash
		validationOpts := opts
		validationOpts.DryRun = true
		validationGuards = append(validationGuards, func(ctx context.Context) error {
			return s.requireApprovalMode(ctx, domain.ApprovalDeployProd, cur.Key, validationOpts, operation, false)
		})
		commitGuards = append(commitGuards, func(ctx context.Context) error {
			return s.requireApproval(ctx, domain.ApprovalDeployProd, cur.Key, opts, operation)
		})
	}
	// Renew the Redis lease before committing the entity update using only the
	// persisted key/holder/fence tuple. Renewal is idempotent for the same
	// expiry so a retry after a post-renew save failure can converge.
	if !opts.DryRun {
		validationOpts := opts
		validationOpts.DryRun = true
		// The validation pass checks approval presence without spending it after
		// the If-Match and domain checks and before the Redis lease is renewed,
		// so a 412/422 never consumes one and renewal never happens without an
		// approvable mutation. The commit pass spends it only after renewal.
		if _, _, err := putEntity(ctx, s, domain.KindExclusiveLease, id, validationOpts, l, func(v *domain.ExclusiveLease) *domain.Envelope { return &v.Envelope }, nil, validationGuards...); err != nil {
			return domain.ExclusiveLease{}, 0, err
		}
		if err := translateError(s.deps.Leases.Renew(ctx, cur.Key, cur.HolderID, cur.FenceToken, l.ExpiresAt)); err != nil {
			return domain.ExclusiveLease{}, 0, err
		}
	}
	return putEntity(ctx, s, domain.KindExclusiveLease, id, opts, l, func(v *domain.ExclusiveLease) *domain.Envelope { return &v.Envelope }, nil, commitGuards...)
}

func (s *Service) DeleteExclusiveLease(ctx context.Context, id string, opts MutateOptions) error {
	return deleteEntity(ctx, s, domain.KindExclusiveLease, id, opts, func(ctx context.Context, prevRaw json.RawMessage) error {
		var prev domain.ExclusiveLease
		if err := json.Unmarshal(prevRaw, &prev); err != nil {
			return err
		}
		return s.releaseLeaseProjection(ctx, prev)
	})
}
