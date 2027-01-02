package relay

import (
	"context"
	"log/slog"
	"strings"
	"sync"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
)

func eventMatchMetadata(canonicalType string, data map[string]any) (source, rawType string) {
	if prefix, _, ok := strings.Cut(canonicalType, "."); ok {
		source = strings.TrimSpace(prefix)
	}
	if data != nil {
		if v, ok := data["type"].(string); ok {
			rawType = strings.TrimSpace(v)
		}
	}
	return source, rawType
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
	hasWaiter    bool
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
		s.hasWaiter = true
		waitCh := s.changed
		s.mu.Unlock()

		select {
		case <-waitCh:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// tryReserveReadyIndices atomically reserves both global and per-destination
// capacity for every ready destination index in pending, leaving blocked
// indices in the returned remaining slice and returning the broadcast channel
// to wait on when no destination could be admitted.
func (s *deliveryScheduler) tryReserveReadyIndices(
	admittedBuf []int,
	pending []int,
	destinations []domain.WebhookDestination,
) ([]int, []int, <-chan struct{}) {
	admitted := admittedBuf[:0]
	s.mu.Lock()
	if s.activeGlobal >= s.globalLimit {
		s.hasWaiter = true
		waitCh := s.changed
		s.mu.Unlock()
		return admitted, pending, waitCh
	}
	keep := 0
	for i, idx := range pending {
		destID := destinations[idx].ID
		if s.destActive[destID] < s.perDestLimit {
			s.activeGlobal++
			s.destActive[destID]++
			admitted = append(admitted, idx)
			if s.activeGlobal >= s.globalLimit {
				copy(pending[keep:], pending[i+1:])
				keep += len(pending) - (i + 1)
				break
			}
			continue
		}
		pending[keep] = idx
		keep++
	}
	var waitCh <-chan struct{}
	if len(admitted) == 0 && keep > 0 {
		s.hasWaiter = true
		waitCh = s.changed
	}
	s.mu.Unlock()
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
	if s.hasWaiter {
		close(s.changed)
		s.changed = make(chan struct{})
		s.hasWaiter = false
	}
	s.mu.Unlock()
}

type fanoutState struct {
	wg       sync.WaitGroup
	errMu    sync.Mutex
	firstErr error
}

func (st *fanoutState) recordErr(err error) {
	st.errMu.Lock()
	if st.firstErr == nil {
		st.firstErr = err
	}
	st.errMu.Unlock()
}

func (w *Worker) deliverFanOutSnapshot(ctx context.Context, evID, evType, rawType string, payload []byte, snap *destinationSnapshot) error {
	var matchBuf [16]int
	matched := snap.index.matchIndicesParts(matchBuf[:0], evType, rawType)
	if len(matched) == 0 {
		return nil
	}
	return w.deliverFanOutIndices(ctx, evID, evType, payload, snap.entries, matched)
}

func (w *Worker) deliverFanOutIndices(
	ctx context.Context,
	evID, evType string,
	payload []byte,
	destinations []domain.WebhookDestination,
	matched []int,
) error {
	if len(matched) == 1 {
		return w.deliverWithSlot(ctx, evID, evType, payload, &destinations[matched[0]])
	}

	var pendingBuf [16]int
	var pending []int
	if len(matched) <= len(pendingBuf) {
		pending = pendingBuf[:len(matched)]
	} else {
		pending = make([]int, len(matched))
	}
	copy(pending, matched)

	var admittedBuf [16]int
	var admitted []int
	admitCap := min(len(matched), w.cfg.MaxConcurrentDeliveries)
	if admitCap <= len(admittedBuf) {
		admitted = admittedBuf[:0]
	} else {
		admitted = make([]int, 0, admitCap)
	}

	state := &fanoutState{}
dispatchLoop:
	for len(pending) > 0 {
		if err := ctx.Err(); err != nil {
			state.recordErr(err)
			break dispatchLoop
		}
		var waitCh <-chan struct{}
		admitted, pending, waitCh = w.scheduler.tryReserveReadyIndices(admitted, pending, destinations)
		if len(pending) == 0 && len(admitted) > 0 {
			last := len(admitted) - 1
			for _, idx := range admitted[:last] {
				state.wg.Add(1)
				go w.runFanOutDelivery(ctx, evID, evType, payload, &destinations[idx], state)
			}
			inlineDest := &destinations[admitted[last]]
			if err := w.deliverOne(ctx, evID, evType, payload, inlineDest); err != nil {
				state.recordErr(err)
			}
			w.scheduler.release(inlineDest.ID)
			break dispatchLoop
		}
		for _, idx := range admitted {
			state.wg.Add(1)
			go w.runFanOutDelivery(ctx, evID, evType, payload, &destinations[idx], state)
		}
		if len(admitted) == 0 {
			select {
			case <-waitCh:
			case <-ctx.Done():
				state.recordErr(ctx.Err())
				break dispatchLoop
			}
		}
	}
	state.wg.Wait()
	return state.firstErr
}

func (w *Worker) runFanOutDelivery(
	ctx context.Context,
	evID, evType string,
	payload []byte,
	dest *domain.WebhookDestination,
	state *fanoutState,
) {
	defer state.wg.Done()
	defer w.scheduler.release(dest.ID)
	if err := w.deliverOne(ctx, evID, evType, payload, dest); err != nil {
		state.recordErr(err)
	}
}

func (w *Worker) deliverWithSlot(ctx context.Context, evID, evType string, payload []byte, dest *domain.WebhookDestination) error {
	if err := w.scheduler.acquire(ctx, dest.ID); err != nil {
		return err
	}
	defer w.scheduler.release(dest.ID)
	return w.deliverOne(ctx, evID, evType, payload, dest)
}

func (w *Worker) deliverOne(ctx context.Context, evID, evType string, payload []byte, dest *domain.WebhookDestination) error {
	del := webhook.Delivery{
		ID:            evID,
		Revision:      dest.Revision,
		Endpoint:      dest.Endpoint,
		EventType:     evType,
		Payload:       payload,
		SecretRefs:    dest.SecretRefs,
		Auth:          dest.Auth,
		Headers:       dest.Headers,
		SecretHeaders: dest.SecretHeaders,
		Connector:     dest.Connector,
	}
	res, dlqErr := w.deps.Deliverer.DeliverWithRetries(ctx, dest.ID, del, w.cfg.MaxDeliveryAttempts)
	if dlqErr != nil {
		w.logger.LogAttrs(ctx, slog.LevelError, "relay failed to store dead letter; leaving stream entry pending",
			slog.String("destination_id", dest.ID), slog.String("event_id", evID), slog.String("error", dlqErr.Error()))
		return dlqErr
	}
	w.recordOutcome(ctx, dest.ID, evID, res)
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
