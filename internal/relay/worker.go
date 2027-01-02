package relay

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/streamworker"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
)

// OutboxStore is the subset of redisstore.OutboxStore needed to bridge pending
// events into per-shard Valkey Streams.
type OutboxStore interface {
	Pending(ctx context.Context, shard int64, afterID string, limit int) ([]domain.Event, error)
	BridgeToStream(ctx context.Context, shard int, events []domain.Event, streamMaxLen int64) (int64, error)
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
	Slots            redisstore.SlotClientProvider
	Outbox           OutboxStore
	Destinations     DestinationStore
	Deliverer        Deliverer
	EventTriggerHook func(ctx context.Context, ev domain.Event) error
	Logger           *slog.Logger
	Metrics          *Metrics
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
	cfg       Config
	deps      Dependencies
	engine    *streamworker.Engine
	shards    []int
	logger    *slog.Logger
	metrics   *Metrics
	destCache *destinationCache
	scheduler *deliveryScheduler
}

// NewWorker validates cfg and deps and constructs a relay Worker.
func NewWorker(cfg Config, deps Dependencies) (*Worker, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if err := deps.validate(); err != nil {
		return nil, err
	}
	logger := deps.Logger
	if logger == nil {
		logger = slog.Default()
	}
	metrics := deps.Metrics
	if metrics == nil {
		metrics = NewMetrics()
	}
	swCfg := relayStreamWorkerConfig(cfg)
	w := &Worker{
		cfg:       cfg,
		deps:      deps,
		shards:    swCfg.ResolvedShards(),
		logger:    logger,
		metrics:   metrics,
		scheduler: newDeliveryScheduler(cfg.MaxConcurrentDeliveries, cfg.MaxConcurrentDeliveriesPerDestination),
	}
	w.destCache = newDestinationCache(cfg.DestinationCacheTTL, cfg.WorkerShutdownTimeout, w.scanDestinations, nil)
	engine, err := streamworker.NewEngine(swCfg, streamworker.Options{
		Component:    "relay",
		Slots:        deps.Slots,
		Outbox:       deps.Outbox,
		Logger:       logger,
		ProcessBatch: w.processStreamBatch,
	})
	if err != nil {
		return nil, err
	}
	w.engine = engine
	return w, nil
}

// Metrics returns the worker's delivery metrics tracker.
func (w *Worker) Metrics() *Metrics { return w.metrics }

// EnsureGroups creates the Valkey Streams consumer group on every configured
// shard stream ("{ev:<shard>}:stream"), tolerating already-existing groups.
func (w *Worker) EnsureGroups(ctx context.Context) error {
	return w.engine.EnsureGroups(ctx)
}

// BridgeShard drains up to OutboxBatchSize pending records from shard's
// OutboxStore into "{ev:<shard>}:stream". The store performs stream insertion
// and outbox removal in one pinned single-slot Valkey script.
func (w *Worker) BridgeShard(ctx context.Context, shard int) (int64, error) {
	return w.engine.BridgeShard(ctx, shard)
}

// ConsumeShard reads one batch of new messages from shard's consumer group,
// fans out webhooks to matching destinations, and acknowledges processed entries.
func (w *Worker) ConsumeShard(ctx context.Context, shard int) (int, error) {
	return w.engine.ConsumeShard(ctx, shard)
}

// ReclaimShard recovers pending entries on shard that have been idle for at
// least StreamClaimMinIdle via XAUTOCLAIM and processes them.
func (w *Worker) ReclaimShard(ctx context.Context, shard int) (int, error) {
	return w.engine.ReclaimShard(ctx, shard)
}

func (w *Worker) processStreamBatch(
	pollCtx, drainCtx context.Context,
	c redis.Cmdable,
	_ int,
	streamKey string,
	msgs []redis.XMessage,
	_ bool,
) (int, bool, error) {
	return w.processBatch(pollCtx, drainCtx, c, streamKey, msgs)
}

type optionalJSONString string

func (s *optionalJSONString) UnmarshalJSON(b []byte) error {
	if len(b) >= 2 && b[0] == '"' {
		var v string
		if err := json.Unmarshal(b, &v); err != nil {
			return err
		}
		*s = optionalJSONString(v)
	}
	return nil
}

type relayEventHeader struct {
	ID   string `json:"id"`
	Type string `json:"type"`
	Data *struct {
		Type optionalJSONString `json:"type"`
	} `json:"data"`
}

func (w *Worker) processMessage(ctx context.Context, c redis.Cmdable, streamKey string, msg redis.XMessage) error {
	rawPayload, ok := msg.Values["payload"].(string)
	if !ok || rawPayload == "" {
		w.logger.LogAttrs(ctx, slog.LevelWarn, "relay dropping malformed stream entry without payload",
			slog.String("stream", streamKey), slog.String("message_id", msg.ID))
		return c.XAck(ctx, streamKey, w.cfg.StreamGroup, msg.ID).Err()
	}
	payloadBytes := []byte(rawPayload)
	var (
		ev        domain.Event
		evID      string
		evType    string
		evRawType string
	)
	if w.deps.EventTriggerHook != nil {
		if err := json.Unmarshal(payloadBytes, &ev); err != nil {
			w.logger.LogAttrs(ctx, slog.LevelWarn, "relay dropping undecodable event payload",
				slog.String("stream", streamKey), slog.String("message_id", msg.ID), slog.String("error", err.Error()))
			return c.XAck(ctx, streamKey, w.cfg.StreamGroup, msg.ID).Err()
		}
		evID = ev.ID
		evType = ev.Type
		_, evRawType = eventMatchMetadata(strings.TrimSpace(ev.Type), ev.Data)
	} else {
		var hdr relayEventHeader
		if err := json.Unmarshal(payloadBytes, &hdr); err != nil {
			w.logger.LogAttrs(ctx, slog.LevelWarn, "relay dropping undecodable event payload",
				slog.String("stream", streamKey), slog.String("message_id", msg.ID), slog.String("error", err.Error()))
			return c.XAck(ctx, streamKey, w.cfg.StreamGroup, msg.ID).Err()
		}
		evID = hdr.ID
		evType = hdr.Type
		if hdr.Data != nil {
			evRawType = string(hdr.Data.Type)
		}
	}
	snap, err := w.destCache.getSnapshot(ctx)
	if err != nil {
		return err
	}
	if err := w.deliverFanOutSnapshot(ctx, evID, evType, evRawType, payloadBytes, snap); err != nil {
		return err
	}
	if w.deps.EventTriggerHook != nil {
		if err := w.deps.EventTriggerHook(ctx, ev); err != nil {
			return fmt.Errorf("relay: event trigger hook %q: %w", ev.ID, err)
		}
	}
	if err := c.XAck(ctx, streamKey, w.cfg.StreamGroup, msg.ID).Err(); err != nil {
		return fmt.Errorf("relay: xack %q %q: %w", streamKey, msg.ID, err)
	}
	return nil
}

func (w *Worker) loadDestinations(ctx context.Context) ([]domain.WebhookDestination, error) {
	return w.destCache.getReadOnly(ctx)
}

func (w *Worker) scanDestinations(ctx context.Context) ([]domain.WebhookDestination, error) {
	var all []domain.WebhookDestination
	cursor := ""
	for {
		raws, next, err := w.deps.Destinations.Scan(ctx, domain.KindWebhookDestination, cursor, w.cfg.DestinationScanPageLimit)
		if err != nil {
			return nil, fmt.Errorf("relay: scan webhook destinations: %w", err)
		}
		if all == nil && len(raws) > 0 {
			all = make([]domain.WebhookDestination, 0, len(raws))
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
// idle-reclaim loops concurrently until ctx is canceled. On cancellation, new
// polling stops immediately while active processMessage calls finish within
// WorkerShutdownTimeout.
func (w *Worker) Run(ctx context.Context) error {
	return w.engine.Run(ctx)
}

// StreamLag reports the current backlog (group lag + pending unacknowledged
// entries) per configured shard for Prometheus scraping. Shards that cannot be
// inspected are omitted and reported through the returned error.
func (w *Worker) StreamLag(ctx context.Context) (map[int]int64, error) {
	return w.engine.StreamLag(ctx)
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
	var errs []error
	for _, dest := range destinations {
		depth, err := webhook.DeadLetterDepth(ctx, w.deps.Slots, dest.ID)
		if err != nil {
			errs = append(errs, fmt.Errorf("subscription %s dlq depth: %w", dest.ID, err))
			continue
		}
		out[dest.ID] = depth
	}
	return out, errors.Join(errs...)
}

// WriteMetrics renders stream lag, delivery outcomes, and per-subscription DLQ
// depth into out in Prometheus text exposition format.
func (w *Worker) WriteMetrics(ctx context.Context, out *strings.Builder) {
	w.metrics.WritePrometheus(ctx, out, w.StreamLag, w.DLQDepths)
}
