package relay

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
)

// OutboxStore is the subset of redisstore.OutboxStore needed to bridge pending
// events into per-shard Valkey Streams.
type OutboxStore interface {
	Pending(ctx context.Context, shard int64, afterID string, limit int) ([]domain.Event, error)
	BridgeToStream(ctx context.Context, shard int, events []domain.Event) (int64, error)
}

// DestinationStore reads configured WebhookDestination entities.
type DestinationStore interface {
	Scan(ctx context.Context, kind domain.EntityKind, cursor string, limit int) ([]json.RawMessage, string, error)
}

// Deliverer sends signed webhooks and persists exhausted retryable failures to
// per-subscription "{dlq:<subId>}" queues.
type Deliverer interface {
	DeliverWithRetries(ctx context.Context, subID string, del webhook.Delivery, maxAttempts int) (webhook.Result, error)
}

// Dependencies wires the Valkey stores, webhook deliverer, and logger into Worker.
type Dependencies struct {
	Slots        redisstore.SlotClientProvider
	Outbox       OutboxStore
	Destinations DestinationStore
	Deliverer    Deliverer
	Logger       *slog.Logger
	Metrics      *Metrics
}

func (d Dependencies) validate() error {
	switch {
	case d.Slots == nil:
		return errors.New("relay: nil slot client provider")
	case d.Outbox == nil:
		return errors.New("relay: nil outbox store")
	case d.Destinations == nil:
		return errors.New("relay: nil destination store")
	case d.Deliverer == nil:
		return errors.New("relay: nil deliverer")
	}
	return nil
}

// Worker bridges OutboxStore shards into per-shard Valkey Streams
// ("{ev:<shard>}:stream"), consumes entries via Valkey consumer groups,
// reclaims stalled pending messages after the configured idle timeout, and
// fans out signed webhooks to matching WebhookDestination endpoints.
type Worker struct {
	cfg           Config
	deps          Dependencies
	shards        []int
	logger        *slog.Logger
	metrics       *Metrics
	reclaimMu     sync.Mutex
	reclaimStarts map[int]string
}

// NewWorker validates cfg and deps and constructs a relay Worker.
func NewWorker(cfg Config, deps Dependencies) (*Worker, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if err := deps.validate(); err != nil {
		return nil, err
	}
	shards := slices.Clone(cfg.Shards)
	if len(shards) == 0 {
		shards = make([]int, cfg.EventShardCount)
		for i := range shards {
			shards[i] = i
		}
	}
	logger := deps.Logger
	if logger == nil {
		logger = slog.Default()
	}
	metrics := deps.Metrics
	if metrics == nil {
		metrics = NewMetrics()
	}
	return &Worker{
		cfg:           cfg,
		deps:          deps,
		shards:        shards,
		logger:        logger,
		metrics:       metrics,
		reclaimStarts: make(map[int]string, len(shards)),
	}, nil
}

// Metrics returns the worker's delivery metrics tracker.
func (w *Worker) Metrics() *Metrics { return w.metrics }

// EnsureGroups creates the Valkey Streams consumer group on every configured
// shard stream ("{ev:<shard>}:stream"), tolerating already-existing groups.
func (w *Worker) EnsureGroups(ctx context.Context) error {
	for _, shard := range w.shards {
		if err := w.ensureShardGroup(ctx, shard); err != nil {
			return err
		}
	}
	return nil
}

func (w *Worker) ensureShardGroup(ctx context.Context, shard int) error {
	streamKey, err := redisstore.OutboxStreamKey(shard)
	if err != nil {
		return err
	}
	c, err := w.deps.Slots.Cmdable(ctx, streamKey)
	if err != nil {
		return err
	}
	err = c.XGroupCreateMkStream(ctx, streamKey, w.cfg.StreamGroup, "0").Err()
	if err != nil && !isBusyGroupError(err) {
		return fmt.Errorf("relay: create consumer group %q on %q: %w", w.cfg.StreamGroup, streamKey, err)
	}
	return nil
}

func isBusyGroupError(err error) bool {
	return err != nil && strings.Contains(err.Error(), "BUSYGROUP")
}

// BridgeShard drains up to OutboxBatchSize pending records from shard's
// OutboxStore into "{ev:<shard>}:stream". The store performs stream insertion
// and outbox removal in one pinned single-slot Valkey script.
func (w *Worker) BridgeShard(ctx context.Context, shard int) (int64, error) {
	events, err := w.deps.Outbox.Pending(ctx, int64(shard), "", w.cfg.OutboxBatchSize)
	if err != nil {
		return 0, fmt.Errorf("relay: pending outbox shard %d: %w", shard, err)
	}
	if len(events) == 0 {
		return 0, nil
	}
	bridged, err := w.deps.Outbox.BridgeToStream(ctx, shard, events)
	if err != nil {
		return 0, fmt.Errorf("relay: bridge outbox shard %d: %w", shard, err)
	}
	return bridged, nil
}

// ConsumeShard reads one batch of new messages from shard's consumer group,
// fans out webhooks to matching destinations, and acknowledges processed entries.
func (w *Worker) ConsumeShard(ctx context.Context, shard int) (int, error) {
	streamKey, err := redisstore.OutboxStreamKey(shard)
	if err != nil {
		return 0, err
	}
	c, err := w.deps.Slots.Cmdable(ctx, streamKey)
	if err != nil {
		return 0, err
	}
	streams, err := c.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group:    w.cfg.StreamGroup,
		Consumer: w.cfg.ConsumerName,
		Streams:  []string{streamKey, ">"},
		Count:    int64(w.cfg.StreamReadBatchSize),
		Block:    w.cfg.StreamReadBlock,
	}).Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return 0, nil
		}
		return 0, fmt.Errorf("relay: xreadgroup %q: %w", streamKey, err)
	}
	var dests batchDestinations
	processed := 0
	for _, stream := range streams {
		n, err := w.processMessageBatch(ctx, c, streamKey, stream.Messages, &dests)
		processed += n
		if err != nil {
			return processed, err
		}
	}
	return processed, nil
}

// ReclaimShard recovers pending entries on shard that have been idle for at
// least StreamClaimMinIdle via XAUTOCLAIM and processes them.
func (w *Worker) ReclaimShard(ctx context.Context, shard int) (int, error) {
	streamKey, err := redisstore.OutboxStreamKey(shard)
	if err != nil {
		return 0, err
	}
	c, err := w.deps.Slots.Cmdable(ctx, streamKey)
	if err != nil {
		return 0, err
	}
	w.reclaimMu.Lock()
	start := w.reclaimStarts[shard]
	if start == "" {
		start = "0-0"
	}
	w.reclaimMu.Unlock()
	msgs, next, err := c.XAutoClaim(ctx, &redis.XAutoClaimArgs{
		Stream:   streamKey,
		Group:    w.cfg.StreamGroup,
		Consumer: w.cfg.ConsumerName,
		MinIdle:  w.cfg.StreamClaimMinIdle,
		Start:    start,
		Count:    int64(w.cfg.StreamClaimBatchSize),
	}).Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return 0, nil
		}
		return 0, fmt.Errorf("relay: xautoclaim %q: %w", streamKey, err)
	}
	var dests batchDestinations
	processed, err := w.processMessageBatch(ctx, c, streamKey, msgs, &dests)
	if err != nil {
		w.reclaimMu.Lock()
		w.reclaimStarts[shard] = "0-0"
		w.reclaimMu.Unlock()
		return processed, err
	}
	w.reclaimMu.Lock()
	if next == "" {
		next = "0-0"
	}
	w.reclaimStarts[shard] = next
	w.reclaimMu.Unlock()
	return processed, nil
}

type batchDestinations struct {
	loaded bool
	items  []domain.WebhookDestination
}

func (b *batchDestinations) get(ctx context.Context, w *Worker) ([]domain.WebhookDestination, error) {
	if b.loaded {
		return b.items, nil
	}
	dests, err := w.loadDestinations(ctx)
	if err != nil {
		return nil, err
	}
	b.items = dests
	b.loaded = true
	return b.items, nil
}

func (w *Worker) processMessageBatch(ctx context.Context, c redis.Cmdable, streamKey string, msgs []redis.XMessage, dests *batchDestinations) (int, error) {
	processed := 0
	for _, msg := range msgs {
		rawPayload, ev, valid, err := w.decodeOrDropMessage(ctx, c, streamKey, msg)
		if err != nil {
			return processed, err
		}
		if !valid {
			processed++
			continue
		}
		destinations, err := dests.get(ctx, w)
		if err != nil {
			return processed, err
		}
		if err := w.processMessage(ctx, c, streamKey, msg.ID, rawPayload, ev, destinations); err != nil {
			return processed, err
		}
		processed++
	}
	return processed, nil
}

func (w *Worker) decodeOrDropMessage(ctx context.Context, c redis.Cmdable, streamKey string, msg redis.XMessage) (string, domain.Event, bool, error) {
	rawPayload, ok := msg.Values["payload"].(string)
	if !ok || rawPayload == "" {
		w.logger.LogAttrs(ctx, slog.LevelWarn, "relay dropping malformed stream entry without payload",
			slog.String("stream", streamKey), slog.String("message_id", msg.ID))
		return "", domain.Event{}, false, c.XAck(ctx, streamKey, w.cfg.StreamGroup, msg.ID).Err()
	}
	var ev domain.Event
	if err := json.Unmarshal([]byte(rawPayload), &ev); err != nil {
		w.logger.LogAttrs(ctx, slog.LevelWarn, "relay dropping undecodable event payload",
			slog.String("stream", streamKey), slog.String("message_id", msg.ID), slog.String("error", err.Error()))
		return "", domain.Event{}, false, c.XAck(ctx, streamKey, w.cfg.StreamGroup, msg.ID).Err()
	}
	return rawPayload, ev, true, nil
}

func (w *Worker) processMessage(ctx context.Context, c redis.Cmdable, streamKey, msgID, rawPayload string, ev domain.Event, destinations []domain.WebhookDestination) error {
	for _, dest := range destinations {
		if !slices.Contains(dest.EventTypes, ev.Type) {
			continue
		}
		del := webhook.Delivery{
			ID:         ev.ID,
			Endpoint:   dest.Endpoint,
			EventType:  ev.Type,
			Payload:    []byte(rawPayload),
			SecretRefs: dest.SecretRefs,
		}
		res, dlqErr := w.deps.Deliverer.DeliverWithRetries(ctx, dest.ID, del, w.cfg.MaxDeliveryAttempts)
		if dlqErr != nil {
			w.logger.LogAttrs(ctx, slog.LevelError, "relay failed to store dead letter; leaving stream entry pending",
				slog.String("destination_id", dest.ID), slog.String("event_id", ev.ID), slog.String("error", dlqErr.Error()))
			return dlqErr
		}
		w.recordOutcome(ctx, dest.ID, ev.ID, res)
	}
	if err := c.XAck(ctx, streamKey, w.cfg.StreamGroup, msgID).Err(); err != nil {
		return fmt.Errorf("relay: xack %q %q: %w", streamKey, msgID, err)
	}
	return nil
}

func (w *Worker) recordOutcome(ctx context.Context, subID, eventID string, res webhook.Result) {
	switch {
	case res.OK:
		w.metrics.RecordDelivery(subID, OutcomeOK)
	case res.Retryable:
		w.metrics.RecordDelivery(subID, OutcomeRetryableDLQ)
		w.logger.LogAttrs(ctx, slog.LevelWarn, "webhook delivery dead-lettered",
			slog.String("destination_id", subID),
			slog.String("event_id", eventID),
			slog.Int("attempt_count", w.cfg.MaxDeliveryAttempts),
			slog.Int("status_code", res.StatusCode))
	default:
		w.metrics.RecordDelivery(subID, OutcomePermanentError)
		w.logger.LogAttrs(ctx, slog.LevelWarn, "webhook delivery permanently failed",
			slog.String("destination_id", subID),
			slog.String("event_id", eventID),
			slog.Int("status_code", res.StatusCode))
	}
}

func (w *Worker) loadDestinations(ctx context.Context) ([]domain.WebhookDestination, error) {
	var all []domain.WebhookDestination
	cursor := ""
	for {
		raws, next, err := w.deps.Destinations.Scan(ctx, domain.KindWebhookDestination, cursor, w.cfg.DestinationScanPageLimit)
		if err != nil {
			return nil, fmt.Errorf("relay: scan webhook destinations: %w", err)
		}
		for _, raw := range raws {
			var dest domain.WebhookDestination
			if err := json.Unmarshal(raw, &dest); err != nil {
				return nil, fmt.Errorf("relay: decode webhook destination: %w", err)
			}
			all = append(all, dest)
		}
		if next == "" {
			return all, nil
		}
		cursor = next
	}
}

// Run ensures consumer groups exist and runs per-shard bridge, consume, and
// idle-reclaim loops concurrently until ctx is canceled.
func (w *Worker) Run(ctx context.Context) error {
	if err := w.EnsureGroups(ctx); err != nil {
		return err
	}
	var wg sync.WaitGroup
	for _, shard := range w.shards {
		wg.Add(1)
		go func(s int) {
			defer wg.Done()
			w.runShardLoop(ctx, s)
		}(shard)
	}
	wg.Wait()
	return nil
}

func (w *Worker) runShardLoop(ctx context.Context, shard int) {
	reclaimTicker := time.NewTicker(w.cfg.StreamClaimInterval)
	defer reclaimTicker.Stop()
	pollTimer := time.NewTimer(0)
	defer pollTimer.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-reclaimTicker.C:
			if _, err := w.ReclaimShard(ctx, shard); err != nil && ctx.Err() == nil {
				w.logger.LogAttrs(ctx, slog.LevelWarn, "relay shard reclaim error",
					slog.Int("shard", shard), slog.String("error", err.Error()))
			}
		case <-pollTimer.C:
			bridged, err := w.BridgeShard(ctx, shard)
			if err != nil && ctx.Err() == nil {
				w.logger.LogAttrs(ctx, slog.LevelWarn, "relay shard bridge error",
					slog.Int("shard", shard), slog.String("error", err.Error()))
			}
			consumed, err := w.ConsumeShard(ctx, shard)
			if err != nil && ctx.Err() == nil {
				w.logger.LogAttrs(ctx, slog.LevelWarn, "relay shard consume error",
					slog.Int("shard", shard), slog.String("error", err.Error()))
			}
			if bridged > 0 || consumed > 0 {
				pollTimer.Reset(time.Millisecond)
			} else {
				pollTimer.Reset(w.cfg.OutboxPollInterval)
			}
		}
	}
}

// StreamLag reports the current backlog (group lag + pending unacknowledged
// entries) per configured shard for Prometheus scraping. Shards that cannot be
// inspected are omitted and reported through the returned error.
func (w *Worker) StreamLag(ctx context.Context) (map[int]int64, error) {
	out := make(map[int]int64, len(w.shards))
	var errs []error
	for _, shard := range w.shards {
		lag, err := w.shardLag(ctx, shard)
		if err != nil {
			errs = append(errs, fmt.Errorf("shard %d lag: %w", shard, err))
			continue
		}
		out[shard] = lag
	}
	return out, errors.Join(errs...)
}

func (w *Worker) shardLag(ctx context.Context, shard int) (int64, error) {
	streamKey, err := redisstore.OutboxStreamKey(shard)
	if err != nil {
		return 0, err
	}
	c, err := w.deps.Slots.Cmdable(ctx, streamKey)
	if err != nil {
		return 0, err
	}
	groups, err := c.XInfoGroups(ctx, streamKey).Result()
	if err != nil {
		return 0, err
	}
	for _, g := range groups {
		if g.Name == w.cfg.StreamGroup {
			lag := g.Pending
			if g.Lag > 0 {
				lag += g.Lag
			}
			return lag, nil
		}
	}
	return 0, fmt.Errorf("stream group %s missing", w.cfg.StreamGroup)
}

type dlqDepthResult struct {
	depth int64
	err   error
}

// DLQDepths reports the current "{dlq:<subId>}" entry count for every
// configured WebhookDestination subscription. Subscriptions that cannot be
// inspected are omitted and reported through the returned error.
func (w *Worker) DLQDepths(ctx context.Context) (map[string]int64, error) {
	out := make(map[string]int64)
	destinations, err := w.loadDestinations(ctx)
	if err != nil {
		return out, err
	}
	if len(destinations) == 0 {
		return out, nil
	}
	results := w.fetchDLQDepths(ctx, destinations)
	var errs []error
	for i, res := range results {
		if res.err != nil {
			errs = append(errs, fmt.Errorf("subscription %s dlq depth: %w", destinations[i].ID, res.err))
			continue
		}
		out[destinations[i].ID] = res.depth
	}
	return out, errors.Join(errs...)
}

func (w *Worker) fetchDLQDepths(ctx context.Context, destinations []domain.WebhookDestination) []dlqDepthResult {
	results := make([]dlqDepthResult, len(destinations))
	workers := min(w.cfg.DLQDepthConcurrency, len(destinations))
	var next atomic.Int64
	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for {
				idx := int(next.Add(1) - 1)
				if idx >= len(destinations) {
					return
				}
				depth, err := webhook.DeadLetterDepth(ctx, w.deps.Slots, destinations[idx].ID)
				results[idx] = dlqDepthResult{depth: depth, err: err}
			}
		}()
	}
	wg.Wait()
	return results
}

// WriteMetrics renders stream lag, delivery outcomes, and per-subscription DLQ
// depth into out in Prometheus text exposition format.
func (w *Worker) WriteMetrics(ctx context.Context, out *strings.Builder) {
	w.metrics.WritePrometheus(ctx, out, w.StreamLag, w.DLQDepths)
}
