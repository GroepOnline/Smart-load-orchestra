package relay

import (
	"context"
	"log/slog"
	"slices"
	"sync"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
)

func matchingDestinations(destinations []domain.WebhookDestination, eventType string) []domain.WebhookDestination {
	var matching []domain.WebhookDestination
	for _, dest := range destinations {
		if slices.Contains(dest.EventTypes, eventType) {
			matching = append(matching, dest)
		}
	}
	return matching
}

type destSemEntry struct {
	sem  chan struct{}
	refs int
}

// destLimiter bounds concurrent in-flight webhook deliveries per destination ID
// so one slow endpoint cannot exhaust the global delivery semaphore.
type destLimiter struct {
	mu    sync.Mutex
	limit int
	sems  map[string]*destSemEntry
}

func newDestLimiter(limit int) *destLimiter {
	return &destLimiter{
		limit: limit,
		sems:  make(map[string]*destSemEntry),
	}
}

func (l *destLimiter) acquire(ctx context.Context, destID string) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	l.mu.Lock()
	entry := l.sems[destID]
	if entry == nil {
		entry = &destSemEntry{sem: make(chan struct{}, l.limit)}
		l.sems[destID] = entry
	}
	entry.refs++
	l.mu.Unlock()

	select {
	case entry.sem <- struct{}{}:
		return func() {
			<-entry.sem
			l.releaseRef(destID, entry)
		}, nil
	case <-ctx.Done():
		l.releaseRef(destID, entry)
		return nil, ctx.Err()
	}
}

func (l *destLimiter) releaseRef(destID string, entry *destSemEntry) {
	l.mu.Lock()
	entry.refs--
	if entry.refs == 0 {
		delete(l.sems, destID)
	}
	l.mu.Unlock()
}

func (w *Worker) deliverFanOut(ctx context.Context, ev domain.Event, rawPayload string, destinations []domain.WebhookDestination) error {
	matching := matchingDestinations(destinations, ev.Type)
	if len(matching) == 0 {
		return nil
	}
	payload := []byte(rawPayload)
	if len(matching) == 1 {
		return w.deliverWithSlots(ctx, ev, payload, matching[0])
	}

	var (
		wg       sync.WaitGroup
		errMu    sync.Mutex
		firstErr error
	)
	recordErr := func(err error) {
		errMu.Lock()
		if firstErr == nil {
			firstErr = err
		}
		errMu.Unlock()
	}

	for _, dest := range matching {
		wg.Add(1)
		go func(d domain.WebhookDestination) {
			defer wg.Done()
			if err := w.deliverWithSlots(ctx, ev, payload, d); err != nil {
				recordErr(err)
			}
		}(dest)
	}
	wg.Wait()
	return firstErr
}

// deliverWithSlots acquires the per-destination slot before the global
// deliverySem slot so a slow destination can never hold global slots while
// waiting on its own per-destination cap.
func (w *Worker) deliverWithSlots(ctx context.Context, ev domain.Event, payload []byte, dest domain.WebhookDestination) error {
	releaseDest, err := w.destLimiter.acquire(ctx, dest.ID)
	if err != nil {
		return err
	}
	defer releaseDest()

	if err := w.acquireDeliverySlot(ctx); err != nil {
		return err
	}
	defer w.releaseDeliverySlot()

	return w.deliverOne(ctx, ev, payload, dest)
}

func (w *Worker) acquireDeliverySlot(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case w.deliverySem <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (w *Worker) releaseDeliverySlot() {
	<-w.deliverySem
}

func (w *Worker) deliverOne(ctx context.Context, ev domain.Event, payload []byte, dest domain.WebhookDestination) error {
	del := webhook.Delivery{
		ID:            ev.ID,
		Revision:      dest.Revision,
		Endpoint:      dest.Endpoint,
		EventType:     ev.Type,
		Payload:       payload,
		SecretRefs:    dest.SecretRefs,
		Auth:          dest.Auth,
		Headers:       dest.Headers,
		SecretHeaders: dest.SecretHeaders,
	}
	res, dlqErr := w.deps.Deliverer.DeliverWithRetries(ctx, dest.ID, del, w.cfg.MaxDeliveryAttempts)
	if dlqErr != nil {
		w.logger.LogAttrs(ctx, slog.LevelError, "relay failed to store dead letter; leaving stream entry pending",
			slog.String("destination_id", dest.ID), slog.String("event_id", ev.ID), slog.String("error", dlqErr.Error()))
		return dlqErr
	}
	w.recordOutcome(ctx, dest.ID, ev.ID, res)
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
