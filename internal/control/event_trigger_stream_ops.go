package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func (w *EventTriggerStreamConsumer) loadDeliveryCounts(ctx context.Context, c redis.Cmdable, streamKey string, msgs []redis.XMessage) map[string]int64 {
	counts := make(map[string]int64, len(msgs))
	if len(msgs) == 0 {
		return counts
	}
	minID, maxID := msgs[0].ID, msgs[len(msgs)-1].ID
	pending, err := c.XPendingExt(ctx, &redis.XPendingExtArgs{
		Stream:   streamKey,
		Group:    w.cfg.StreamGroup,
		Start:    minID,
		End:      maxID,
		Count:    int64(len(msgs) + 64),
		Consumer: w.cfg.ConsumerName,
	}).Result()
	if err == nil {
		for _, p := range pending {
			counts[p.ID] = p.RetryCount
		}
	}
	for _, msg := range msgs {
		if counts[msg.ID] < 2 {
			counts[msg.ID] = 2
		}
	}
	return counts
}

type decodedStreamTriggerEntry struct {
	msg           redis.XMessage
	event         domain.Event
	rawPayload    string
	deliveryCount int64
}

func (w *EventTriggerStreamConsumer) processMessages(
	ctx context.Context,
	c redis.Cmdable,
	shard int,
	streamKey string,
	msgs []redis.XMessage,
	deliveryCounts map[string]int64,
) (int, error) {
	valid, processed, errs := decodeAndFilterStreamMessages(ctx, w, shard, msgs, deliveryCounts)
	if len(valid) == 0 {
		return processed, errors.Join(errs...)
	}
	events := make([]domain.Event, len(valid))
	for i, entry := range valid {
		events[i] = entry.event
	}
	outcomes, batchErr := w.deps.Evaluator.EvaluateInternalEventsBatch(ctx, events)
	if batchErr != nil {
		dlqProcessed, dlqErrs := handleStreamBatchError(ctx, w, shard, valid, batchErr)
		return processed + dlqProcessed, errors.Join(append(errs, dlqErrs...)...)
	}
	evalProcessed, evalErrs := applyStreamEvalOutcomes(ctx, w, c, shard, streamKey, valid, outcomes)
	return processed + evalProcessed, errors.Join(append(errs, evalErrs...)...)
}

func decodeAndFilterStreamMessages(
	ctx context.Context,
	w *EventTriggerStreamConsumer,
	shard int,
	msgs []redis.XMessage,
	deliveryCounts map[string]int64,
) ([]decodedStreamTriggerEntry, int, []error) {
	processed := 0
	var errs []error
	valid := make([]decodedStreamTriggerEntry, 0, len(msgs))
	for _, msg := range msgs {
		count := int64(1)
		if deliveryCounts != nil && deliveryCounts[msg.ID] > 0 {
			count = deliveryCounts[msg.ID]
		}
		entry, ok, dlqProcessed, err := decodeStreamTriggerMessage(ctx, w, shard, msg, count)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if dlqProcessed {
			processed++
			continue
		}
		if ok {
			valid = append(valid, entry)
		}
	}
	return valid, processed, errs
}

func decodeStreamTriggerMessage(
	ctx context.Context,
	w *EventTriggerStreamConsumer,
	shard int,
	msg redis.XMessage,
	count int64,
) (decodedStreamTriggerEntry, bool, bool, error) {
	rawPayload, ok := msg.Values["payload"].(string)
	if !ok || rawPayload == "" {
		w.metrics.RecordEvalError(shard, TriggerEvalErrorMalformedPayload)
		if err := w.deadLetter(ctx, shard, msg.ID, "", "", "", "malformed_payload", count); err != nil {
			return decodedStreamTriggerEntry{}, false, false, err
		}
		return decodedStreamTriggerEntry{}, false, true, nil
	}
	var ev domain.Event
	if err := json.Unmarshal([]byte(rawPayload), &ev); err != nil {
		w.metrics.RecordEvalError(shard, TriggerEvalErrorMalformedPayload)
		if dlqErr := w.deadLetter(ctx, shard, msg.ID, "", "", rawPayload, "malformed_payload: "+err.Error(), count); dlqErr != nil {
			return decodedStreamTriggerEntry{}, false, false, dlqErr
		}
		return decodedStreamTriggerEntry{}, false, true, nil
	}
	if count > int64(w.cfg.MaxDeliveryAttempts) {
		w.metrics.RecordEvalError(shard, TriggerEvalErrorMaxDeliveryExceeded)
		if dlqErr := w.deadLetter(ctx, shard, msg.ID, ev.ID, ev.Type, rawPayload, "max_delivery_attempts_exceeded", count); dlqErr != nil {
			return decodedStreamTriggerEntry{}, false, false, dlqErr
		}
		return decodedStreamTriggerEntry{}, false, true, nil
	}
	return decodedStreamTriggerEntry{
		msg:           msg,
		event:         ev,
		rawPayload:    rawPayload,
		deliveryCount: count,
	}, true, false, nil
}

func handleStreamBatchError(
	ctx context.Context,
	w *EventTriggerStreamConsumer,
	shard int,
	valid []decodedStreamTriggerEntry,
	batchErr error,
) (int, []error) {
	w.metrics.RecordEvalError(shard, TriggerEvalErrorBatchPrefetch)
	errs := []error{batchErr}
	processed := 0
	for _, entry := range valid {
		if entry.deliveryCount < int64(w.cfg.MaxDeliveryAttempts) {
			continue
		}
		if dlqErr := w.deadLetter(ctx, shard, entry.msg.ID, entry.event.ID, entry.event.Type, entry.rawPayload, batchErr.Error(), entry.deliveryCount); dlqErr != nil {
			errs = append(errs, dlqErr)
		} else {
			processed++
		}
	}
	return processed, errs
}

func applyStreamEvalOutcomes(
	ctx context.Context,
	w *EventTriggerStreamConsumer,
	c redis.Cmdable,
	shard int,
	streamKey string,
	valid []decodedStreamTriggerEntry,
	outcomes []InternalEventEvalOutcome,
) (int, []error) {
	processed := 0
	var errs []error
	for i, entry := range valid {
		out := outcomes[i]
		if out.Err == nil {
			if err := c.XAck(ctx, streamKey, w.cfg.StreamGroup, entry.msg.ID).Err(); err != nil {
				errs = append(errs, fmt.Errorf("control: xack %q %q: %w", streamKey, entry.msg.ID, err))
				continue
			}
			processed++
			continue
		}
		w.metrics.RecordEvalError(shard, TriggerEvalErrorEvalFailed)
		errs = append(errs, out.Err)
		if entry.deliveryCount >= int64(w.cfg.MaxDeliveryAttempts) {
			if dlqErr := w.deadLetter(ctx, shard, entry.msg.ID, entry.event.ID, entry.event.Type, entry.rawPayload, out.Err.Error(), entry.deliveryCount); dlqErr != nil {
				errs = append(errs, dlqErr)
				continue
			}
			processed++
		}
	}
	return processed, errs
}

func (w *EventTriggerStreamConsumer) deadLetter(ctx context.Context, shard int, msgID, eventID, eventType, payload, reason string, deliveryCount int64) error {
	dlqID, err := w.deps.Outbox.DeadLetterTriggerEvent(
		ctx, shard, w.cfg.StreamGroup, msgID, w.cfg.DLQMaxLen,
		eventID, eventType, payload, reason, deliveryCount,
	)
	if err != nil {
		return fmt.Errorf("control: dead-letter trigger event %q on shard %d: %w", msgID, shard, err)
	}
	if dlqID != "" {
		w.metrics.RecordDLQRouted(shard)
	}
	return nil
}

// Run ensures consumer groups exist and runs per-shard bridge and
// consume/reclaim loops concurrently until ctx is canceled.
func (w *EventTriggerStreamConsumer) Run(ctx context.Context) error {
	if err := w.ensureGroupsUntilReady(ctx); err != nil {
		return err
	}
	drainCtx, cancelDrain := newTriggerDrainContext(ctx, w.cfg.WorkerShutdownTimeout)
	defer cancelDrain()

	var wg sync.WaitGroup
	for _, shard := range w.shards {
		wg.Add(2)
		go func(s int) {
			defer wg.Done()
			w.runBridgeLoop(ctx, s)
		}(shard)
		go func(s int) {
			defer wg.Done()
			w.runShardLoop(ctx, drainCtx, s)
		}(shard)
	}
	wg.Wait()
	return nil
}

func (w *EventTriggerStreamConsumer) ensureGroupsUntilReady(ctx context.Context) error {
	for {
		err := w.EnsureGroups(ctx)
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		w.logger.LogAttrs(ctx, slog.LevelWarn, "control event trigger stream EnsureGroups retrying",
			slog.String("error", err.Error()))
		timer := time.NewTimer(w.cfg.OutboxPollInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func (w *EventTriggerStreamConsumer) runBridgeLoop(ctx context.Context, shard int) {
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			bridged, err := w.BridgeShard(ctx, shard)
			if err != nil && ctx.Err() == nil {
				w.logger.LogAttrs(ctx, slog.LevelWarn, "control event trigger outbox bridge error",
					slog.Int("shard", shard), slog.String("error", err.Error()))
			}
			if ctx.Err() != nil {
				return
			}
			if bridged > 0 {
				timer.Reset(time.Millisecond)
			} else {
				timer.Reset(w.cfg.OutboxPollInterval)
			}
		}
	}
}

func (w *EventTriggerStreamConsumer) runShardLoop(pollCtx, drainCtx context.Context, shard int) {
	reclaimTicker := time.NewTicker(w.cfg.StreamClaimInterval)
	defer reclaimTicker.Stop()
	pollTimer := time.NewTimer(0)
	defer pollTimer.Stop()
	for {
		select {
		case <-pollCtx.Done():
			return
		case <-reclaimTicker.C:
			if _, err := w.reclaimShard(pollCtx, drainCtx, shard); err != nil && pollCtx.Err() == nil {
				w.logger.LogAttrs(pollCtx, slog.LevelWarn, "control event trigger shard reclaim error",
					slog.Int("shard", shard), slog.String("error", err.Error()))
			}
			if pollCtx.Err() != nil {
				return
			}
		case <-pollTimer.C:
			consumed, err := w.consumeShard(pollCtx, drainCtx, shard)
			if err != nil && pollCtx.Err() == nil {
				w.logger.LogAttrs(pollCtx, slog.LevelWarn, "control event trigger shard consume error",
					slog.Int("shard", shard), slog.String("error", err.Error()))
			}
			if pollCtx.Err() != nil {
				return
			}
			if consumed > 0 {
				pollTimer.Reset(time.Millisecond)
			} else {
				pollTimer.Reset(w.cfg.OutboxPollInterval)
			}
		}
	}
}

// StreamLag reports pending + group lag per configured shard for Prometheus.
func (w *EventTriggerStreamConsumer) StreamLag(ctx context.Context) (map[int]int64, error) {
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

func (w *EventTriggerStreamConsumer) shardLag(ctx context.Context, shard int) (int64, error) {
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

// DLQDepths reports the current "{ev:<shard>}:trigger_dlq" stream length per shard.
func (w *EventTriggerStreamConsumer) DLQDepths(ctx context.Context) (map[int]int64, error) {
	out := make(map[int]int64, len(w.shards))
	var errs []error
	for _, shard := range w.shards {
		dlqKey, err := redisstore.OutboxTriggerDLQKey(shard)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		c, err := w.deps.Slots.Cmdable(ctx, dlqKey)
		if err != nil {
			errs = append(errs, fmt.Errorf("shard %d dlq depth: %w", shard, err))
			continue
		}
		depth, err := c.XLen(ctx, dlqKey).Result()
		if err != nil {
			errs = append(errs, fmt.Errorf("shard %d dlq depth: %w", shard, err))
			continue
		}
		out[shard] = depth
	}
	return out, errors.Join(errs...)
}

// WriteMetrics renders stream lag, reclaimed entries, evaluation errors, and
// per-shard DLQ depth into out in Prometheus text exposition format.
func (w *EventTriggerStreamConsumer) WriteMetrics(ctx context.Context, out *strings.Builder) {
	if w == nil || out == nil {
		return
	}
	w.metrics.WritePrometheus(ctx, out, w.StreamLag, w.DLQDepths)
}

func (w *EventTriggerStreamConsumer) getReclaimCursor(shard int) string {
	w.reclaimMu.Lock()
	defer w.reclaimMu.Unlock()
	if start := w.reclaimStarts[shard]; start != "" {
		return start
	}
	return "0-0"
}

func (w *EventTriggerStreamConsumer) setReclaimCursor(shard int, next string) {
	if next == "" {
		next = "0-0"
	}
	w.reclaimMu.Lock()
	w.reclaimStarts[shard] = next
	w.reclaimMu.Unlock()
}

func newTriggerDrainContext(runCtx context.Context, budget time.Duration) (context.Context, context.CancelFunc) {
	drainCtx, drainCancel := context.WithCancel(context.WithoutCancel(runCtx))
	stop := context.AfterFunc(runCtx, func() {
		timer := time.AfterFunc(budget, drainCancel)
		context.AfterFunc(drainCtx, func() {
			timer.Stop()
		})
	})
	return drainCtx, func() {
		stop()
		drainCancel()
	}
}

func isBusyGroupErr(err error) bool {
	return err != nil && strings.Contains(err.Error(), "BUSYGROUP")
}

func isNoGroupErr(err error) bool {
	return err != nil && strings.Contains(err.Error(), "NOGROUP")
}
