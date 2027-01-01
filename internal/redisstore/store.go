package redisstore

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/sigstoreverify"
)

// Outcome is the terminal state an attempt settles into.
type Outcome string

const (
	OutcomeSucceeded Outcome = "succeeded"
	OutcomeFailed    Outcome = "failed"
	OutcomeCancelled Outcome = "cancelled"
)

type budgetActionStore struct{ store *Store }

// Store is the typed single-slot API on top of DurabilityPin. All timing is
// derived from the injected clock — never wall-clock inside scripts.
type Store struct {
	pin             DurabilityPin
	clock           domain.Clock
	ledgerRetention atomicLedgerRetention
	push            atomicPushPublisher
	sysLeasesReady  sync.Map

	budgetActionStore
}

// NewStore wires a DurabilityPin and clock into the typed store API.
func NewStore(pin DurabilityPin, clock domain.Clock) (*Store, error) {
	if pin == nil {
		return nil, errors.New("redisstore: nil DurabilityPin")
	}
	if clock == nil {
		return nil, errors.New("redisstore: nil Clock")
	}
	s := &Store{pin: pin, clock: clock}
	s.push.Set(NewPushFabric(pin))
	s.budgetActionStore = budgetActionStore{store: s}
	return s, nil
}

// SetPushPublisher overrides the best-effort Valkey push publisher used by
// Store mutations (primarily for tests using MemoryPushFabric).
func (s *Store) SetPushPublisher(pub PushPublisher) {
	s.push.Set(pub)
}

func (s *Store) nowMs() int64 { return s.clock.Now().UnixMilli() }

// NowMs exposes the same store clock used inside every lease script so callers
// can coordinate a deadline across pool and budget slots without a second clock.
func (s *Store) NowMs() int64 { return s.nowMs() }

func int64At(reply any, i int) (int64, error) {
	items, ok := reply.([]any)
	if !ok || i >= len(items) {
		return 0, fmt.Errorf("redisstore: malformed reply %T %v", reply, reply)
	}
	switch v := items[i].(type) {
	case int64:
		return v, nil
	case string:
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return 0, fmt.Errorf("redisstore: non-numeric reply %q", v)
		}
		return n, nil
	default:
		return 0, fmt.Errorf("redisstore: non-numeric reply %T %v", items[i], items[i])
	}
}

func int64Reply(reply any) (int64, error) {
	switch v := reply.(type) {
	case int64:
		return v, nil
	case string:
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return 0, fmt.Errorf("redisstore: non-numeric reply %q", v)
		}
		return n, nil
	default:
		return 0, fmt.Errorf("redisstore: non-numeric reply %T %v", reply, reply)
	}
}

// OfferAttemptInput is the validated admission boundary for one atomic dispatch offer.
type OfferAttemptInput struct {
	PoolID               string
	SystemID             string
	AttemptID            string
	JobID                string
	BudgetID             string // Original reservation owner; empty means no reservation.
	PolicyRole           string // Optional ILB policy role ("active" or "canary").
	PolicyDigest         string // Optional ILB policy digest for execution SLO attribution.
	PolicyEpoch          int64  // Optional monotonic ILB rollout epoch (>= 0).
	HandoffMode          domain.HandoffMode
	Isolation            string
	EstimatedUnits       int64
	Resources            domain.Resources
	RequiredCapabilities []string
	AcceptTTL            time.Duration
	AcceptDeadlineMs     int64
}

// OfferedAttempt is the authoritative pool-slot placement returned by the atomic offer.
type OfferedAttempt struct {
	SystemID         string
	FenceToken       int64
	LeaseExpiresAtMs int64
}

func stringAt(reply any, i int) (string, error) {
	items, ok := reply.([]any)
	if !ok || i >= len(items) {
		return "", fmt.Errorf("redisstore: malformed reply %T %v", reply, reply)
	}
	v, ok := items[i].(string)
	if !ok || v == "" {
		return "", fmt.Errorf("redisstore: malformed string reply %T %v", items[i], items[i])
	}
	return v, nil
}

func validateOfferAttemptInput(in OfferAttemptInput) (int64, error) {
	if in.JobID == "" || in.Isolation == "" || in.EstimatedUnits < 1 || in.AcceptTTL < time.Millisecond || in.Resources.CPUMillis < 1 || in.Resources.MemoryBytes < 1 || in.AcceptDeadlineMs < 0 || in.PolicyEpoch < 0 {
		return 0, ErrBadInput
	}
	disk := int64(0)
	if in.Resources.DiskBytes != nil {
		if *in.Resources.DiskBytes < 0 {
			return 0, ErrBadInput
		}
		disk = *in.Resources.DiskBytes
	}
	if slices.Contains(in.RequiredCapabilities, "") {
		return 0, ErrBadInput
	}
	return disk, nil
}

func parseOfferedAttempt(reply any) (OfferedAttempt, error) {
	var zero OfferedAttempt
	systemID, err := stringAt(reply, 0)
	if err != nil {
		return zero, err
	}
	fence, err := int64At(reply, 1)
	if err != nil {
		return zero, err
	}
	expires, err := int64At(reply, 2)
	if err != nil {
		return zero, err
	}
	return OfferedAttempt{SystemID: systemID, FenceToken: fence, LeaseExpiresAtMs: expires}, nil
}

// OfferAttempt atomically validates current system admission, initializes the
// accept lease/fence, reserves one capacity slot, and creates or replays the
// offered attempt in one pool-slot compare-and-act mutation.
func (s *Store) OfferAttempt(ctx context.Context, in OfferAttemptInput, pin Pin) (OfferedAttempt, error) {
	var zero OfferedAttempt
	disk, err := validateOfferAttemptInput(in)
	if err != nil {
		return zero, err
	}
	ctr, sys, att, leases, err := poolKeys(in.PoolID, in.SystemID, in.AttemptID)
	if err != nil {
		return zero, err
	}
	offers, err := PoolSystemOffersKey(in.PoolID, in.SystemID)
	if err != nil {
		return zero, err
	}
	sysLeases, err := PoolSystemLeasesKey(in.PoolID, in.SystemID)
	if err != nil {
		return zero, err
	}
	now := s.nowMs()
	leaseExpiresAt := in.AcceptDeadlineMs
	if leaseExpiresAt == 0 {
		leaseExpiresAt = now + in.AcceptTTL.Milliseconds()
	}
	args := make([]any, 0, 16+len(in.RequiredCapabilities))
	args = append(args, now, leaseExpiresAt, in.SystemID, in.AttemptID, in.JobID, string(in.HandoffMode), in.Isolation, in.EstimatedUnits, in.Resources.CPUMillis, in.Resources.MemoryBytes, disk, len(in.RequiredCapabilities))
	for _, capability := range in.RequiredCapabilities {
		args = append(args, capability)
	}
	args = append(args, in.BudgetID)
	if in.PolicyRole != "" || in.PolicyDigest != "" || in.PolicyEpoch > 0 {
		args = append(args, in.PolicyRole, in.PolicyDigest, in.PolicyEpoch)
	}
	reply, err := s.pin.Run(ctx, OfferAttempt, []string{ctr, sys, att, leases, offers, sysLeases}, args, pin)
	if err != nil {
		return zero, translate(err)
	}
	offered, err := parseOfferedAttempt(reply)
	if err != nil {
		return zero, err
	}
	publishNodeSignalBestEffort(ctx, s.push.Get(), NodePushSignal{
		Type:      "offer",
		PoolID:    in.PoolID,
		SystemID:  offered.SystemID,
		AttemptID: in.AttemptID,
		JobID:     in.JobID,
	})
	return offered, nil
}

// LeaseExpiryMs converts a policy TTL to the store clock deadline that a
// coordinated cross-slot budget protection and pool mutation must share.
func (s *Store) LeaseExpiryMs(leaseTTL time.Duration) (int64, error) {
	if leaseTTL < time.Millisecond {
		return 0, ErrBadInput
	}
	now := s.nowMs()
	ttl := leaseTTL.Milliseconds()
	if ttl > (1<<53-1)-now {
		return 0, ErrBadInput
	}
	return now + ttl, nil
}

// ClaimAttemptWithRecoveryAt leases an offered attempt at a caller-owned exact
// deadline and can replay a still-live claim using claimRequest. The same
// deadline must first be installed in the budget slot.
func (s *Store) ClaimAttemptWithRecoveryAt(ctx context.Context, poolID, sysID, attemptID string, leaseExpiresAt int64, claimRequest string, pin Pin) (int64, int64, error) {
	if leaseExpiresAt < 1 {
		return 0, 0, ErrBadInput
	}
	ctr, sys, att, leases, err := poolKeys(poolID, sysID, attemptID)
	if err != nil {
		return 0, 0, err
	}
	actions, err := PoolBudgetActionsKey(poolID)
	if err != nil {
		return 0, 0, err
	}
	offers, err := PoolSystemOffersKey(poolID, sysID)
	if err != nil {
		return 0, 0, err
	}
	sysLeases, err := PoolSystemLeasesKey(poolID, sysID)
	if err != nil {
		return 0, 0, err
	}
	reply, err := s.pin.Run(ctx, ClaimAttempt,
		[]string{ctr, sys, att, leases, actions, offers, sysLeases},
		[]any{s.nowMs(), leaseExpiresAt, sysID, attemptID, claimRequest},
		pin)
	if err != nil {
		return 0, 0, err
	}
	fence, err := int64At(reply, 0)
	if err != nil {
		return 0, 0, err
	}
	exp, err := int64At(reply, 1)
	if err != nil {
		return 0, 0, err
	}
	return fence, exp, nil
}

// RenewLeaseAt renews at the exact deadline already protected in the budget slot.
func (s *Store) RenewLeaseAt(ctx context.Context, poolID, sysID, attemptID string, fence int64, leaseExpiresAt int64, pin Pin) (int64, error) {
	if leaseExpiresAt < 1 {
		return 0, ErrBadInput
	}
	_, sys, att, leases, err := poolKeys(poolID, sysID, attemptID)
	if err != nil {
		return 0, err
	}
	actions, err := PoolBudgetActionsKey(poolID)
	if err != nil {
		return 0, err
	}
	sysLeases, err := PoolSystemLeasesKey(poolID, sysID)
	if err != nil {
		return 0, err
	}
	reply, err := s.pin.Run(ctx, RenewLease,
		[]string{sys, att, leases, actions, sysLeases},
		[]any{s.nowMs(), leaseExpiresAt, fence, sysID, attemptID},
		pin)
	if err != nil {
		return 0, err
	}
	return int64At(reply, 0)
}

// HeartbeatPSI carries optional Linux PSI avg10 readings in micro-percent
// (0..100_000_000) and their observation timestamp in Unix milliseconds.
type HeartbeatPSI struct {
	CPUAvg10Micro    int64
	MemoryAvg10Micro int64
	IOAvg10Micro     int64
	AsOfMs           int64
}

const (
	psiPercentMicroMax       int64 = 100_000_000
	psiSafeInt64Max          int64 = 1<<53 - 1
	maxHeartbeatCachedImages       = 64
)

func validateHeartbeatPSI(psi *HeartbeatPSI) error {
	if psi == nil {
		return nil
	}
	if psi.CPUAvg10Micro < 0 || psi.CPUAvg10Micro > psiPercentMicroMax ||
		psi.MemoryAvg10Micro < 0 || psi.MemoryAvg10Micro > psiPercentMicroMax ||
		psi.IOAvg10Micro < 0 || psi.IOAvg10Micro > psiPercentMicroMax ||
		psi.AsOfMs < 1 || psi.AsOfMs > psiSafeInt64Max {
		return ErrBadInput
	}
	return nil
}

func validateCachedImageDigests(digests []string) (string, error) {
	if len(digests) == 0 {
		return "", nil
	}
	if len(digests) > maxHeartbeatCachedImages {
		return "", ErrBadInput
	}
	seen := make(map[string]struct{}, len(digests))
	out := make([]string, 0, len(digests))
	for _, raw := range digests {
		d := strings.TrimSpace(raw)
		if !sigstoreverify.IsValidSHA256Digest(d) {
			return "", ErrBadInput
		}
		if _, dup := seen[d]; dup {
			continue
		}
		seen[d] = struct{}{}
		out = append(out, d)
	}
	return strings.Join(out, ","), nil
}

// ProjectHeartbeat writes live node capacity through the same pinned script
// boundary as lease mutations, so WAITAOF covers the acknowledged heartbeat.
func (s *Store) ProjectHeartbeat(ctx context.Context, poolID, sysID string, status domain.SystemStatus, availableSlots int64, resources domain.Resources, pin Pin) error {
	return s.ProjectHeartbeatWithTelemetry(ctx, poolID, sysID, status, availableSlots, resources, nil, nil, pin)
}

// ProjectHeartbeatWithPSI writes live node capacity and optional Linux PSI
// telemetry into {pool:<pid>}:sys:<sid> through the pinned heartbeat script.
func (s *Store) ProjectHeartbeatWithPSI(ctx context.Context, poolID, sysID string, status domain.SystemStatus, availableSlots int64, resources domain.Resources, psi *HeartbeatPSI, pin Pin) error {
	return s.ProjectHeartbeatWithTelemetry(ctx, poolID, sysID, status, availableSlots, resources, psi, nil, pin)
}

// ProjectHeartbeatWithTelemetry writes live node capacity, optional Linux PSI
// telemetry, and optional bounded cached OCI image digests into
// {pool:<pid>}:sys:<sid> through the pinned heartbeat script.
func (s *Store) ProjectHeartbeatWithTelemetry(ctx context.Context, poolID, sysID string, status domain.SystemStatus, availableSlots int64, resources domain.Resources, psi *HeartbeatPSI, cachedImageDigests []string, pin Pin) error {
	if availableSlots < 0 || resources.CPUMillis < 1 || resources.MemoryBytes < 1 || status == "" {
		return ErrBadInput
	}
	if err := validateHeartbeatPSI(psi); err != nil {
		return err
	}
	cachedCSV, err := validateCachedImageDigests(cachedImageDigests)
	if err != nil {
		return err
	}
	sys, err := PoolSystemKey(poolID, sysID)
	if err != nil {
		return err
	}
	disk := ""
	if resources.DiskBytes != nil {
		if *resources.DiskBytes < 1 {
			return ErrBadInput
		}
		disk = strconv.FormatInt(*resources.DiskBytes, 10)
	}
	args := []any{
		string(status), availableSlots, resources.CPUMillis, resources.MemoryBytes, s.nowMs(), disk,
	}
	if psi != nil {
		args = append(args, psi.CPUAvg10Micro, psi.MemoryAvg10Micro, psi.IOAvg10Micro, psi.AsOfMs)
	} else {
		args = append(args, "", "", "", "")
	}
	args = append(args, cachedCSV)
	_, err = s.pin.Run(ctx, HeartbeatSystem, []string{sys}, args, pin)
	return err
}

// AppendAttemptLogs atomically validates holder, fence, mutable state, and
// lease expiry before writing monotonically keyed log fields in the same slot.
func (s *Store) AppendAttemptLogs(ctx context.Context, poolID, sysID, attemptID string, fence, offset int64, messages []string, maxTotal int64, retention time.Duration, pin Pin) error {
	if fence < 1 || offset < 0 || len(messages) == 0 || maxTotal < 1 || retention < time.Millisecond {
		return ErrBadInput
	}
	_, sys, att, _, err := poolKeys(poolID, sysID, attemptID)
	if err != nil {
		return err
	}
	args := make([]any, 0, len(messages)+6)
	args = append(args, s.nowMs(), strconv.FormatInt(fence, 10), sysID, attemptID, offset, len(messages), maxTotal, retention.Milliseconds())
	for _, msg := range messages {
		args = append(args, msg)
	}
	_, err = s.pin.Run(ctx, AppendAttemptLogs, []string{sys, att, att + ":logs"}, args, pin)
	if err != nil {
		return translate(err)
	}
	appendAttemptLogStreamBestEffort(ctx, s.pin, poolID, attemptID, offset, messages, maxTotal, retention)
	publishAttemptLogSignalBestEffort(ctx, s.push.Get(), poolID, AttemptLogPushSignal{
		Type:      "logs",
		AttemptID: attemptID,
		MaxOffset: offset + int64(len(messages)) - 1,
	})
	return nil
}
