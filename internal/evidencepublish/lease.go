package evidencepublish

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// ErrSingletonLeaseUnavailable means another projector candidate currently
// owns the worker lease or the control plane rejected the fencing transition.
var ErrSingletonLeaseUnavailable = errors.New("singleton evidence lease unavailable")

// ExclusiveLeaseClient is the narrow control-plane surface needed for fenced
// singleton-worker leasing. It deliberately excludes deploy lease CRUD, job
// mutation and unrelated control-plane writes.
type ExclusiveLeaseClient interface {
	AcquireExclusiveLease(ctx context.Context, key, holderID string, ttlMS int64) (domain.ExclusiveLease, string, error)
	RenewExclusiveLease(ctx context.Context, id string, ttlMS int64, etag string) (domain.ExclusiveLease, string, error)
	ReleaseExclusiveLease(ctx context.Context, id string, etag string) error
}

// SingletonLeaseConfig carries the complete Class-C lease policy for one
// worker candidate. HolderID must be unique for every process invocation;
// reusing one collapses distinct workers into one lock owner and is not a safe
// restart or standby strategy.
type SingletonLeaseConfig struct {
	Key           string
	HolderID      string
	TTL           time.Duration
	RenewInterval time.Duration
}

func durationMilliseconds(name string, value time.Duration) (int64, error) {
	if value <= 0 {
		return 0, fmt.Errorf("singleton lease %s must be positive", name)
	}
	if value%time.Millisecond != 0 {
		return 0, fmt.Errorf("singleton lease %s must be a whole number of milliseconds", name)
	}
	return int64(value / time.Millisecond), nil
}

func (c SingletonLeaseConfig) validate() error {
	if strings.TrimSpace(c.Key) == "" {
		return errors.New("singleton lease key is required")
	}
	if strings.TrimSpace(c.HolderID) == "" {
		return errors.New("singleton lease holder id is required")
	}
	if c.TTL <= 0 || c.RenewInterval <= 0 {
		return errors.New("singleton lease ttl and renew interval must be positive")
	}
	if c.RenewInterval*2 > c.TTL {
		return errors.New("singleton lease ttl must be at least twice the renew interval")
	}
	if _, err := durationMilliseconds("ttl", c.TTL); err != nil {
		return err
	}
	return nil
}

// SingletonLeaseGuard is one acquired fenced lease. Explicit release retains
// the entity as canonical audit projection while freeing the Redis lock; crash
// or release failure still fails closed through lease expiry. The Redis lease
// retains the monotonic fence even if the entity projection is later removed.
type SingletonLeaseGuard struct {
	client ExclusiveLeaseClient
	cfg    SingletonLeaseConfig
	ttlMS  int64
	lease  domain.ExclusiveLease
	etag   string
	mu     sync.Mutex
}

func leaseUnavailable(err error) error {
	return fmt.Errorf("%w: %w", ErrSingletonLeaseUnavailable, err)
}

// AcquireSingletonLease atomically acquires the control-plane worker lease.
// Fence allocation is non-idempotent and control-plane-owned: a timed-out
// request is never replayed as a successful lock after expiry.
func AcquireSingletonLease(ctx context.Context, client ExclusiveLeaseClient, cfg SingletonLeaseConfig) (*SingletonLeaseGuard, error) {
	if client == nil {
		return nil, errors.New("singleton lease client is required")
	}
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	ttlMS, err := durationMilliseconds("ttl", cfg.TTL)
	if err != nil {
		return nil, err
	}
	created, etag, err := client.AcquireExclusiveLease(ctx, cfg.Key, cfg.HolderID, ttlMS)
	if err != nil {
		return nil, leaseUnavailable(err)
	}
	if created.ID == "" || created.Key != cfg.Key || created.HolderID != cfg.HolderID || created.FenceToken < 1 || created.ExpiresAt.IsZero() {
		return nil, errors.New("control-plane lease acquisition returned inconsistent lease identity")
	}
	return &SingletonLeaseGuard{client: client, cfg: cfg, ttlMS: ttlMS, lease: created, etag: etag}, nil
}

// Release frees the Redis worker lease using the latest strong entity ETag.
// Successful release removes the current-state lease entity through the
// control-plane journaled delete projection, so a later one-shot projector can
// acquire the next fence without waiting for TTL expiry.
func (g *SingletonLeaseGuard) Release(ctx context.Context) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if err := g.client.ReleaseExclusiveLease(ctx, g.lease.ID, g.etag); err != nil {
		return fmt.Errorf("release singleton evidence lease: %w", err)
	}
	return nil
}

func (g *SingletonLeaseGuard) renew(ctx context.Context) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	ttlMS := g.ttlMS
	if ttlMS <= 0 {
		var err error
		ttlMS, err = durationMilliseconds("ttl", g.cfg.TTL)
		if err != nil {
			return err
		}
	}
	previousExpiry := g.lease.ExpiresAt
	updated, etag, err := g.client.RenewExclusiveLease(ctx, g.lease.ID, ttlMS, g.etag)
	if err != nil {
		return fmt.Errorf("renew singleton evidence lease: %w", err)
	}
	if updated.ID != g.lease.ID || updated.Key != g.lease.Key || updated.HolderID != g.lease.HolderID || updated.FenceToken != g.lease.FenceToken || !updated.ExpiresAt.After(previousExpiry) {
		return errors.New("control-plane lease renewal returned inconsistent lease identity")
	}
	g.lease = updated
	g.etag = etag
	return nil
}

func (g *SingletonLeaseGuard) renewDeadline() time.Time {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.lease.ExpiresAt
}

func (g *SingletonLeaseGuard) renewAttempt(parentCtx context.Context) error {
	renewCtx, cancel := context.WithTimeout(parentCtx, g.cfg.TTL)
	defer cancel()
	if leaseDeadline := g.renewDeadline(); !leaseDeadline.IsZero() {
		if existing, ok := renewCtx.Deadline(); !ok || leaseDeadline.Before(existing) {
			var cancelDeadline context.CancelFunc
			renewCtx, cancelDeadline = context.WithDeadline(renewCtx, leaseDeadline)
			defer cancelDeadline()
		}
	}
	return g.renew(renewCtx)
}

// renewUntilStop renews the lease every interval until stop closes or runDone
// closes. Each renewal attempt runs on a bounded context derived from parentCtx
// and capped by the current lease's ExpiresAt (as well as g.cfg.TTL) so normal
// workload shutdown lets an in-flight renewal finish reading its response and
// updating g.etag before Release runs, while stalled renewals cannot outlive
// the lease's remaining validity and parent context cancellation aborts
// promptly. Any renewal failure cancels runCtx and is propagated even if
// shutdown has already started, because shutdown no longer cancels renewals.
func (g *SingletonLeaseGuard) renewUntilStop(parentCtx context.Context, runDone, stop <-chan struct{}, renewErr chan<- error, cancel context.CancelFunc) {
	ticker := time.NewTicker(g.cfg.RenewInterval)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-runDone:
			return
		case <-ticker.C:
			if closedChan(stop) || closedChan(runDone) {
				return
			}
			if err := g.renewAttempt(parentCtx); err != nil {
				renewErr <- err
				cancel()
				return
			}
			if closedChan(stop) {
				return
			}
		}
	}
}

func closedChan(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// Run executes fn while continuously proving lease ownership. A renewal
// failure cancels fn and is returned (even if observed after shutdown starts),
// because shutdown does not cancel in-flight renewals and GitHub evidence
// mutation after losing the lease cannot be proven impossible. On normal
// workload completion, any in-flight renewal is allowed to finish updating
// g.etag (bounded by the lease's remaining validity, g.cfg.TTL, and parentCtx)
// before Release runs so Release sends the latest ETag.
func (g *SingletonLeaseGuard) Run(ctx context.Context, fn func(context.Context) error) error {
	if g == nil || g.client == nil {
		return errors.New("singleton lease guard is required")
	}
	if fn == nil {
		return errors.New("singleton lease workload is required")
	}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := make(chan struct{})
	renewErr := make(chan error, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		g.renewUntilStop(ctx, runCtx.Done(), stop, renewErr, cancel)
	}()
	runResult := fn(runCtx)
	close(stop)
	cancel()
	<-done
	var renewalErr error
	select {
	case renewalErr = <-renewErr:
	default:
	}
	// Releasing is part of the singleton contract for one-shot projector runs:
	// without it every bounded reconciliation pass would block the next process
	// until TTL expiry even though no GitHub mutation remains in flight.
	releaseErr := g.Release(context.Background())
	if renewalErr != nil {
		if releaseErr != nil {
			return fmt.Errorf("%w; additionally release failed: %w", renewalErr, releaseErr)
		}
		return renewalErr
	}
	if releaseErr != nil {
		if runResult != nil {
			return fmt.Errorf("singleton lease workload failed: %w; additionally release failed: %w", runResult, releaseErr)
		}
		return releaseErr
	}
	return runResult
}
