package workerlease

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
)

// ErrLeaseLost is the typed cancellation cause and guard error reported when a
// worker replica loses leadership authoritatively or self-fences before its
// confirmed lease deadline expires.
var ErrLeaseLost = errors.New("workerlease: lease lost")

// Fence identifies an active, monotonically fenced worker lease epoch.
type Fence struct {
	Key       string
	HolderID  string
	Token     int64
	ExpiresAt time.Time
}

// Valid reports whether the fence carries a complete key, holder, positive
// token, and non-zero expiration timestamp.
func (f Fence) Valid() bool {
	return f.Key != "" && f.HolderID != "" && f.Token > 0 && !f.ExpiresAt.IsZero()
}

// Expired reports whether now has reached or passed the fence's confirmed
// expiration timestamp.
func (f Fence) Expired(now time.Time) bool {
	if f.ExpiresAt.IsZero() {
		return true
	}
	return !f.ExpiresAt.After(now)
}

type fenceContextKey struct{}

type liveFence struct {
	current atomic.Pointer[Fence]
}

func newLiveFence(initial Fence) *liveFence {
	cell := &liveFence{}
	f := initial
	cell.current.Store(&f)
	return cell
}

func (l *liveFence) load() (Fence, bool) {
	if l == nil {
		return Fence{}, false
	}
	f := l.current.Load()
	if f == nil {
		return Fence{}, false
	}
	return *f, f.Valid()
}

func (l *liveFence) updateExpiry(token int64, expiresAt time.Time) {
	if l == nil {
		return
	}
	cur := l.current.Load()
	if cur == nil || cur.Token != token {
		return
	}
	updated := *cur
	updated.ExpiresAt = expiresAt
	l.current.Store(&updated)
}

func withLiveFence(ctx context.Context, cell *liveFence) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, fenceContextKey{}, cell)
}

// WithFence returns a derived context carrying the active worker lease Fence.
func WithFence(ctx context.Context, fence Fence) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, fenceContextKey{}, fence)
}

// FenceFromContext extracts the active worker lease Fence from ctx, if present.
func FenceFromContext(ctx context.Context) (Fence, bool) {
	if ctx == nil {
		return Fence{}, false
	}
	switch v := ctx.Value(fenceContextKey{}).(type) {
	case *liveFence:
		return v.load()
	case Fence:
		return v, v.Valid()
	default:
		return Fence{}, false
	}
}

// FenceVerifier authoritatively validates that a lease key is still held by
// holderID under fenceToken and has not expired. *redisstore.ExclusiveLeaseStore
// satisfies this interface directly.
type FenceVerifier interface {
	Verify(ctx context.Context, key, holderID string, fenceToken int64) error
}

// VerifyContextFence validates the active Fence in ctx against now (when
// non-zero) and, when verifier is non-nil, authoritatively against the backing
// lease store. If ctx carries no Fence, VerifyContextFence returns ctx's
// cancellation cause (or nil).
func VerifyContextFence(ctx context.Context, verifier FenceVerifier, now time.Time) error {
	if ctx == nil {
		return nil
	}
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	fence, ok := FenceFromContext(ctx)
	if !ok {
		return nil
	}
	if !now.IsZero() && fence.Expired(now) {
		return fmt.Errorf("%w: fence expired for %s token %d", ErrLeaseLost, fence.Key, fence.Token)
	}
	if verifier != nil {
		if err := verifier.Verify(ctx, fence.Key, fence.HolderID, fence.Token); err != nil {
			if isLeaseLost(err) {
				return fmt.Errorf("%w: %w", ErrLeaseLost, err)
			}
			return err
		}
	}
	return nil
}

func recordFenceRejection(metrics *Metrics, logger *slog.Logger, boundary string, fence Fence, err error) {
	metrics.RecordFenceRejection(fence.Key, boundary)
	if logger != nil {
		logger.Warn("worker lease fence rejected",
			"lease_key", fence.Key,
			"holder_id", fence.HolderID,
			"fence_token", fence.Token,
			"boundary", boundary,
			"error", err,
		)
	}
}

// NewFenceGuard returns a boundary guard function that validates the active
// context Fence against store (when store implements FenceVerifier), records
// fencing rejection metrics, and emits a structured warning on rejection.
func NewFenceGuard(store LeaseStore, metrics *Metrics, logger *slog.Logger, boundary string) func(context.Context) error {
	verifier, _ := store.(FenceVerifier)
	return func(ctx context.Context) error {
		err := VerifyContextFence(ctx, verifier, clock.NowUTC())
		if err == nil {
			return nil
		}
		if errors.Is(err, ErrLeaseLost) {
			fence, _ := FenceFromContext(ctx)
			recordFenceRejection(metrics, logger, boundary, fence, err)
		}
		return err
	}
}

func (c *Coordinator) checkCoordinatorFence(ctx context.Context, verifier FenceVerifier, logger *slog.Logger, boundary string) error {
	if ctx == nil {
		return nil
	}
	if ctx.Err() != nil {
		err := context.Cause(ctx)
		if errors.Is(err, ErrLeaseLost) {
			fence, _ := FenceFromContext(ctx)
			if fence.Key == "" {
				fence.Key = c.cfg.Key
			}
			recordFenceRejection(c.cfg.Metrics, logger, boundary, fence, err)
		}
		return err
	}
	fence, ok := FenceFromContext(ctx)
	if !ok {
		return nil
	}
	if err := c.verifyLocalFence(fence); err != nil {
		recordFenceRejection(c.cfg.Metrics, logger, boundary, fence, err)
		return err
	}
	err := VerifyContextFence(ctx, verifier, time.Time{})
	if err != nil && errors.Is(err, ErrLeaseLost) {
		c.mu.Lock()
		if c.held && c.fence == fence.Token {
			c.selfFenceLocked("authoritative_loss", err)
		}
		c.mu.Unlock()
		recordFenceRejection(c.cfg.Metrics, logger, boundary, fence, err)
	}
	return err
}

func (c *Coordinator) verifyLocalFence(fence Fence) error {
	if fence.Key != c.cfg.Key || fence.HolderID != c.cfg.HolderID {
		return fmt.Errorf("%w: fence identity mismatch for %s token %d", ErrLeaseLost, fence.Key, fence.Token)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.held || c.fence < 1 || c.fence != fence.Token {
		return fmt.Errorf("%w: coordinator lost leadership for %s token %d", ErrLeaseLost, fence.Key, fence.Token)
	}
	if c.remainingUntilDeadlineLocked() <= 0 {
		c.selfFenceLocked("deadline_margin", nil)
		return fmt.Errorf("%w: coordinator deadline reached for %s token %d", ErrLeaseLost, fence.Key, fence.Token)
	}
	return nil
}

// CheckGuard reports whether ctx is still active and passes guard (when non-nil).
func CheckGuard(ctx context.Context, guard func(context.Context) error) bool {
	if guard == nil {
		return ctx.Err() == nil
	}
	return guard(ctx) == nil
}

// FirstMetrics returns the first element of metrics, or nil if empty.
func FirstMetrics(metrics ...*Metrics) *Metrics {
	if len(metrics) > 0 {
		return metrics[0]
	}
	return nil
}
