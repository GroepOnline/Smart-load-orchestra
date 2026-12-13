package webhook

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

// OutboxReader scans and acknowledges pending domain events across shards.
type OutboxReader interface {
	Pending(ctx context.Context, shard int64, afterID string, limit int) ([]domain.Event, error)
	Ack(ctx context.Context, ids []string) error
}

// DestinationScanner paginates active WebhookDestination entities.
type DestinationScanner interface {
	Scan(ctx context.Context, kind domain.EntityKind, cursor string, limit int) ([]json.RawMessage, string, error)
}

// LeaseCoordinator serializes outbox draining across server replicas.
type LeaseCoordinator interface {
	AcquireNext(ctx context.Context, key, holderID string, expiresAt time.Time) (int64, error)
	Renew(ctx context.Context, key, holderID string, fenceToken int64, expiresAt time.Time) error
	Release(ctx context.Context, key, holderID string, fenceToken int64) error
}

// Deliverer signs and dispatches one outbound webhook delivery.
type Deliverer interface {
	Deliver(ctx context.Context, del Delivery) Result
}

// OutboxWorkerConfig holds Class-C settings for the in-process outbox worker.
type OutboxWorkerConfig struct {
	ShardCount     int
	BatchSize      int
	ScanPageLimit  int
	PollInterval   time.Duration
	LeaseKey       string
	LeaseTTL       time.Duration
	HolderID       string
	ReleaseTimeout time.Duration
}

func (c OutboxWorkerConfig) validate() error {
	switch {
	case !domain.ValidEventShardCount(c.ShardCount):
		return fmt.Errorf("webhook: invalid event shard count %d", c.ShardCount)
	case c.BatchSize < 1:
		return fmt.Errorf("webhook: outbox batch size must be positive")
	case c.ScanPageLimit < 1:
		return fmt.Errorf("webhook: destination scan page limit must be positive")
	case c.PollInterval < time.Millisecond:
		return fmt.Errorf("webhook: outbox poll interval must be at least 1ms")
	case strings.TrimSpace(c.LeaseKey) == "":
		return fmt.Errorf("webhook: outbox lease key is required")
	case c.LeaseTTL <= c.PollInterval:
		return fmt.Errorf("webhook: outbox lease ttl must exceed poll interval")
	case strings.TrimSpace(c.HolderID) == "":
		return fmt.Errorf("webhook: outbox holder id is required")
	case c.ReleaseTimeout < time.Millisecond:
		return fmt.Errorf("webhook: outbox release timeout must be at least 1ms")
	}
	return nil
}

// OutboxWorkerDeps supplies the collaborating ports for OutboxWorker.
type OutboxWorkerDeps struct {
	Outbox       OutboxReader
	Destinations DestinationScanner
	Leases       LeaseCoordinator
	Deliverer    Deliverer
	Clock        domain.Clock
	Logger       *slog.Logger
}

func (d OutboxWorkerDeps) validate() error {
	switch {
	case d.Outbox == nil:
		return fmt.Errorf("webhook: outbox reader is required")
	case d.Destinations == nil:
		return fmt.Errorf("webhook: destination scanner is required")
	case d.Leases == nil:
		return fmt.Errorf("webhook: lease coordinator is required")
	case d.Deliverer == nil:
		return fmt.Errorf("webhook: deliverer is required")
	case d.Clock == nil:
		return fmt.Errorf("webhook: clock is required")
	}
	return nil
}

// OutboxWorker drains pending domain events from OutboxStore shards under an
// ExclusiveLease and dispatches matching events to active WebhookDestinations.
type OutboxWorker struct {
	cfg  OutboxWorkerConfig
	deps OutboxWorkerDeps

	mu             sync.Mutex
	fence          int64
	leaseExpiresAt time.Time
}

// NewOutboxWorker constructs a validated OutboxWorker.
func NewOutboxWorker(cfg OutboxWorkerConfig, deps OutboxWorkerDeps) (*OutboxWorker, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if err := deps.validate(); err != nil {
		return nil, err
	}
	if deps.Logger == nil {
		deps.Logger = slog.Default()
	}
	return &OutboxWorker{cfg: cfg, deps: deps}, nil
}

// Run executes an immediate drain pass and then drains on each PollInterval
// tick until ctx is canceled, releasing any held lease on shutdown.
func (w *OutboxWorker) Run(ctx context.Context) {
	defer w.releaseLease(ctx)
	w.runPass(ctx)
	ticker := time.NewTicker(w.cfg.PollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			w.runPass(ctx)
		}
	}
}

func (w *OutboxWorker) runPass(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	if err := w.DrainOnce(ctx); err != nil && ctx.Err() == nil {
		w.deps.Logger.Warn("webhook outbox drain pass failed", "error", err)
	}
}

// DrainOnce acquires or renews the worker ExclusiveLease and drains up to
// BatchSize pending events from each configured shard. If another replica holds
// the lease, DrainOnce stands by and returns nil.
func (w *OutboxWorker) DrainOnce(ctx context.Context) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	held, err := w.ensureLeaseLocked(ctx)
	if err != nil || !held {
		return err
	}
	destinations, err := w.loadDestinations(ctx)
	if err != nil {
		return err
	}
	var errs []error
	for shard := int64(0); shard < int64(w.cfg.ShardCount); shard++ {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err := w.drainShard(ctx, shard, destinations); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (w *OutboxWorker) ensureLeaseLocked(ctx context.Context) (bool, error) {
	expiresAt := w.deps.Clock.Now().UTC().Add(w.cfg.LeaseTTL)
	if w.fence > 0 {
		if !expiresAt.After(w.leaseExpiresAt) {
			expiresAt = w.leaseExpiresAt.Add(time.Millisecond)
		}
		err := w.deps.Leases.Renew(ctx, w.cfg.LeaseKey, w.cfg.HolderID, w.fence, expiresAt)
		if err == nil {
			w.leaseExpiresAt = expiresAt
			return true, nil
		}
		if !isLeaseLostError(err) {
			return false, fmt.Errorf("webhook: renew outbox lease: %w", err)
		}
		w.fence = 0
		w.leaseExpiresAt = time.Time{}
	}
	fence, err := w.deps.Leases.AcquireNext(ctx, w.cfg.LeaseKey, w.cfg.HolderID, expiresAt)
	if err != nil {
		if errors.Is(err, redisstore.ErrLeaseHeld) {
			return false, nil
		}
		return false, fmt.Errorf("webhook: acquire outbox lease: %w", err)
	}
	w.fence = fence
	w.leaseExpiresAt = expiresAt
	return true, nil
}

func isLeaseLostError(err error) bool {
	return errors.Is(err, domain.ErrLeaseExpired) ||
		errors.Is(err, redisstore.ErrNoLease) ||
		errors.Is(err, redisstore.ErrNotHolder) ||
		errors.Is(err, redisstore.ErrFenceMismatch)
}

func (w *OutboxWorker) releaseLease(parent context.Context) {
	w.mu.Lock()
	fence := w.fence
	w.fence = 0
	w.leaseExpiresAt = time.Time{}
	w.mu.Unlock()
	if fence == 0 {
		return
	}
	releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(parent), w.cfg.ReleaseTimeout)
	defer cancel()
	if err := w.deps.Leases.Release(releaseCtx, w.cfg.LeaseKey, w.cfg.HolderID, fence); err != nil && !isLeaseLostError(err) {
		w.deps.Logger.Warn("webhook outbox lease release failed", "error", err)
	}
}

func (w *OutboxWorker) loadDestinations(ctx context.Context) ([]domain.WebhookDestination, error) {
	var destinations []domain.WebhookDestination
	cursor := ""
	for {
		raws, next, err := w.deps.Destinations.Scan(ctx, domain.KindWebhookDestination, cursor, w.cfg.ScanPageLimit)
		if err != nil {
			return nil, fmt.Errorf("webhook: scan destinations: %w", err)
		}
		for _, raw := range raws {
			var dest domain.WebhookDestination
			if err := json.Unmarshal(raw, &dest); err != nil {
				return nil, fmt.Errorf("webhook: decode destination: %w", err)
			}
			destinations = append(destinations, dest)
		}
		if next == "" {
			return destinations, nil
		}
		cursor = next
	}
}

func (w *OutboxWorker) drainShard(ctx context.Context, shard int64, destinations []domain.WebhookDestination) error {
	events, err := w.deps.Outbox.Pending(ctx, shard, "", w.cfg.BatchSize)
	if err != nil {
		return fmt.Errorf("webhook: pending shard %d: %w", shard, err)
	}
	if len(events) == 0 {
		return nil
	}
	acked := make([]string, 0, len(events))
	for _, ev := range events {
		if ctx.Err() != nil {
			break
		}
		if w.processEvent(ctx, ev, destinations) {
			acked = append(acked, ev.ID)
		}
	}
	if len(acked) == 0 {
		return nil
	}
	if err := w.deps.Outbox.Ack(ctx, acked); err != nil {
		return fmt.Errorf("webhook: ack shard %d: %w", shard, err)
	}
	return nil
}

func (w *OutboxWorker) processEvent(ctx context.Context, ev domain.Event, destinations []domain.WebhookDestination) bool {
	matched := matchingDestinations(ev.Type, destinations)
	if len(matched) == 0 {
		return true
	}
	payload, err := json.Marshal(ev)
	if err != nil {
		w.deps.Logger.Warn("webhook outbox marshal event failed", "event_id", ev.ID, "error", err)
		return true
	}
	allHandled := true
	for _, dest := range matched {
		res := w.deps.Deliverer.Deliver(ctx, Delivery{
			ID:         DeliveryID(dest.ID, ev.ID),
			Endpoint:   dest.Endpoint,
			EventType:  ev.Type,
			Payload:    payload,
			SecretRefs: dest.SecretRefs,
		})
		if !deliveryHandled(res) {
			allHandled = false
			w.deps.Logger.Warn("webhook delivery not durably handled; retaining outbox event",
				"destination_id", dest.ID, "event_id", ev.ID, "error", res.Err)
			continue
		}
		if res.DeadLettered {
			w.deps.Logger.Warn("webhook delivery dead-lettered",
				"destination_id", dest.ID, "event_id", ev.ID, "status_code", res.StatusCode)
		} else if !res.OK {
			w.deps.Logger.Warn("webhook delivery failed permanently",
				"destination_id", dest.ID, "event_id", ev.ID, "status_code", res.StatusCode, "error", res.Err)
		}
	}
	return allHandled
}

func matchingDestinations(eventType string, destinations []domain.WebhookDestination) []domain.WebhookDestination {
	var out []domain.WebhookDestination
	for _, dest := range destinations {
		if slices.Contains(dest.EventTypes, eventType) {
			out = append(out, dest)
		}
	}
	return out
}

func deliveryHandled(res Result) bool {
	return res.OK || !res.Retryable || res.DeadLettered
}
