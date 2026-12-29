package relay

import (
	"context"
	"log/slog"
	"strings"
	"sync"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
)

func matchingDestinations(destinations []domain.WebhookDestination, ev domain.Event) []domain.WebhookDestination {
	canonicalType := strings.TrimSpace(ev.Type)
	source, rawType := eventMatchMetadata(canonicalType, ev.Data)
	wildcardSource := ""
	if source != "" {
		wildcardSource = source + ".*"
	}
	var matching []domain.WebhookDestination
	for _, dest := range destinations {
		if destinationMatchesEvent(dest.EventTypes, rawType, canonicalType, wildcardSource) {
			matching = append(matching, dest)
		}
	}
	return matching
}

func eventMatchMetadata(canonicalType string, data map[string]any) (source, rawType string) {
	if data != nil {
		if v, ok := data["source"].(string); ok {
			source = strings.TrimSpace(v)
		}
		if v, ok := data["type"].(string); ok {
			rawType = strings.TrimSpace(v)
		}
	}
	if source == "" {
		if prefix, _, ok := strings.Cut(canonicalType, "."); ok {
			source = strings.TrimSpace(prefix)
		}
	}
	return source, rawType
}

func destinationMatchesEvent(patterns []string, rawType, canonicalType, wildcardSource string) bool {
	for _, pattern := range patterns {
		if pattern == "*" {
			return true
		}
		if canonicalType != "" && pattern == canonicalType {
			return true
		}
		if rawType != "" && pattern == rawType {
			return true
		}
		if wildcardSource != "" && pattern == wildcardSource {
			return true
		}
	}
	return false
}

// deliveryScheduler atomically bounds both global and per-destination
// concurrent in-flight webhook deliveries without holding a global slot while
// waiting on a destination cap or spawning goroutines for un-admitted sends.
type deliveryScheduler struct {
	mu           sync.Mutex
	globalLimit  int
	perDestLimit int
	activeGlobal int
	destActive   map[string]int
	changed      chan struct{}
}

func newDeliveryScheduler(globalLimit, perDestLimit int) *deliveryScheduler {
	return &deliveryScheduler{
		globalLimit:  globalLimit,
		perDestLimit: perDestLimit,
		destActive:   make(map[string]int),
		changed:      make(chan struct{}),
	}
}

func (s *deliveryScheduler) acquire(ctx context.Context, destID string) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		s.mu.Lock()
		if s.activeGlobal < s.globalLimit && s.destActive[destID] < s.perDestLimit {
			s.activeGlobal++
			s.destActive[destID]++
			s.mu.Unlock()
			return nil
		}
		waitCh := s.changed
		s.mu.Unlock()

		select {
		case <-waitCh:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// tryReserveReady atomically reserves both global and per-destination capacity
// for every ready destination in pending, leaving blocked destinations in the
// returned remaining slice and returning the broadcast channel to wait on.
func (s *deliveryScheduler) tryReserveReady(
	admittedBuf []domain.WebhookDestination,
	pending []domain.WebhookDestination,
) ([]domain.WebhookDestination, []domain.WebhookDestination, <-chan struct{}) {
	admitted := admittedBuf[:0]
	s.mu.Lock()
	waitCh := s.changed
	if s.activeGlobal >= s.globalLimit {
		s.mu.Unlock()
		return admitted, pending, waitCh
	}
	keep := 0
	for i, dest := range pending {
		if s.destActive[dest.ID] < s.perDestLimit {
			s.activeGlobal++
			s.destActive[dest.ID]++
			admitted = append(admitted, dest)
			if s.activeGlobal >= s.globalLimit {
				copy(pending[keep:], pending[i+1:])
				keep += len(pending) - (i + 1)
				break
			}
			continue
		}
		pending[keep] = dest
		keep++
	}
	s.mu.Unlock()
	clear(pending[keep:])
	return admitted, pending[:keep], waitCh
}

func (s *deliveryScheduler) release(destID string) {
	s.mu.Lock()
	s.activeGlobal--
	if cur := s.destActive[destID] - 1; cur <= 0 {
		delete(s.destActive, destID)
	} else {
		s.destActive[destID] = cur
	}
	close(s.changed)
	s.changed = make(chan struct{})
	s.mu.Unlock()
}

func (w *Worker) deliverFanOut(ctx context.Context, ev domain.Event, rawPayload string, destinations []domain.WebhookDestination) error {
	matching := matchingDestinations(destinations, ev)
	if len(matching) == 0 {
		return nil
	}
	payload := []byte(rawPayload)
	if len(matching) == 1 {
		return w.deliverWithSlot(ctx, ev, payload, matching[0])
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

	pending := matching
	admitted := make([]domain.WebhookDestination, 0, min(len(matching), w.cfg.MaxConcurrentDeliveries))
dispatchLoop:
	for len(pending) > 0 {
		if err := ctx.Err(); err != nil {
			recordErr(err)
			break dispatchLoop
		}
		var waitCh <-chan struct{}
		admitted, pending, waitCh = w.scheduler.tryReserveReady(admitted, pending)
		for _, dest := range admitted {
			wg.Add(1)
			go func(d domain.WebhookDestination) {
				defer wg.Done()
				defer w.scheduler.release(d.ID)
				if err := w.deliverOne(ctx, ev, payload, d); err != nil {
					recordErr(err)
				}
			}(dest)
		}
		if len(pending) == 0 {
			break dispatchLoop
		}
		if len(admitted) == 0 {
			select {
			case <-waitCh:
			case <-ctx.Done():
				recordErr(ctx.Err())
				break dispatchLoop
			}
		}
	}
	wg.Wait()
	return firstErr
}

func (w *Worker) deliverWithSlot(ctx context.Context, ev domain.Event, payload []byte, dest domain.WebhookDestination) error {
	if err := w.scheduler.acquire(ctx, dest.ID); err != nil {
		return err
	}
	defer w.scheduler.release(dest.ID)
	return w.deliverOne(ctx, ev, payload, dest)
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
