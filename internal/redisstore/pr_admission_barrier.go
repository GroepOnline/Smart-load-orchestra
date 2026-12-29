package redisstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// AcquirePullRequestAdmissionBarrier acquires or refreshes the temporary
// same-job-slot admission barrier for one exact repository/pull pair. It
// returns the expiry timestamp in milliseconds. A different live holder fails
// closed with ErrAdmissionBarrierHeld; the same holder may refresh its lease.
func (s *jobAdmissionStore) AcquirePullRequestAdmissionBarrier(ctx context.Context, repositoryID, pullNumber int64, holderID string, ttl time.Duration) (int64, error) {
	if repositoryID < 1 || pullNumber < 1 || holderID == "" || ttl < time.Millisecond {
		return 0, ErrBadInput
	}
	key, err := PullRequestAdmissionBarrierKey(repositoryID, pullNumber)
	if err != nil {
		return 0, err
	}
	reply, err := s.store.pin.Run(ctx, ControlPRAdmissionBarrierAcquire,
		[]string{key, JobAdmissionCountersKey()},
		[]any{s.store.nowMs(), repositoryID, pullNumber, holderID, ttl.Milliseconds()},
		s.store.writePin)
	if err != nil {
		return 0, translateControl(err)
	}
	return int64Reply(reply)
}

// ReleasePullRequestAdmissionBarrier releases the exact barrier holder. It
// reports false when the barrier is absent or already expired; a different
// live holder fails closed.
func (s *jobAdmissionStore) ReleasePullRequestAdmissionBarrier(ctx context.Context, repositoryID, pullNumber int64, holderID string) (bool, error) {
	return s.store.ReleasePullRequestAdmissionBarrierWithReport(ctx, repositoryID, pullNumber, holderID, nil, 0)
}

// ReleasePullRequestAdmissionBarrierWithReport atomically releases the exact
// barrier holder and, when report is non-empty, persists the cancellation
// report for the bounded idempotency recovery window. Both keys are in the
// control-job hash slot, so there is no crash window between release and
// recovery evidence.
func (s *jobAdmissionStore) ReleasePullRequestAdmissionBarrierWithReport(ctx context.Context, repositoryID, pullNumber int64, holderID string, report json.RawMessage, reportTTL time.Duration) (bool, error) {
	if repositoryID < 1 || pullNumber < 1 || holderID == "" || (len(report) > 0 && reportTTL < time.Millisecond) {
		return false, ErrBadInput
	}
	key, err := PullRequestAdmissionBarrierKey(repositoryID, pullNumber)
	if err != nil {
		return false, err
	}
	reportKey, err := PullRequestCancellationReportKey(repositoryID, pullNumber, holderID)
	if err != nil {
		return false, err
	}
	reply, err := s.store.pin.Run(ctx, ControlPRAdmissionBarrierRelease,
		[]string{key, JobAdmissionCountersKey(), reportKey},
		[]any{s.store.nowMs(), repositoryID, pullNumber, holderID, string(report), reportTTL.Milliseconds()},
		s.store.writePin)
	if err != nil {
		return false, translateControl(err)
	}
	n, err := int64Reply(reply)
	return n == 1, err
}

// LoadPullRequestCancellationReport reads the durable recovery report for one
// exact cancellation pass holder. It is recovery evidence only; admission
// ordering remains owned by the live barrier checked atomically in Lua.
func (s *jobAdmissionStore) LoadPullRequestCancellationReport(ctx context.Context, repositoryID, pullNumber int64, holderID string) (json.RawMessage, bool, error) {
	if repositoryID < 1 || pullNumber < 1 || holderID == "" {
		return nil, false, ErrBadInput
	}
	reportKey, err := PullRequestCancellationReportKey(repositoryID, pullNumber, holderID)
	if err != nil {
		return nil, false, err
	}
	c, err := s.store.pin.Cmdable(ctx, reportKey)
	if err != nil {
		return nil, false, err
	}
	raw, err := c.Get(ctx, reportKey).Result()
	if errors.Is(err, redis.Nil) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	return json.RawMessage(raw), true, nil
}

// PullRequestAdmissionBarrierActive reads whether the exact barrier is live.
// It is used only for dry-run validation; every real admission decision is
// revalidated atomically in the job admission Lua transition.
func (s *jobAdmissionStore) PullRequestAdmissionBarrierActive(ctx context.Context, repositoryID, pullNumber int64) (bool, error) {
	if repositoryID < 1 || pullNumber < 1 {
		return false, ErrBadInput
	}
	key, err := PullRequestAdmissionBarrierKey(repositoryID, pullNumber)
	if err != nil {
		return false, err
	}
	c, err := s.store.pin.Cmdable(ctx, key)
	if err != nil {
		return false, err
	}
	expiresAt, err := c.HGet(ctx, key, "expires_at_ms").Result()
	if errors.Is(err, redis.Nil) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	ms, err := strconv.ParseInt(expiresAt, 10, 64)
	if err != nil {
		return false, fmt.Errorf("%w: malformed pull-request admission barrier expiry", ErrAdmissionBarrierHeld)
	}
	return ms > s.store.nowMs(), nil
}
