package runtime

import (
	"context"
	"sync"
)

func offerIntakeCapacity(totalSlots int64) int {
	// Keep pending offer buffering bounded per daemon while giving saturated
	// pools enough headroom for bursty offer frames.
	if totalSlots <= 16 {
		return 64
	}
	maxCap := int64(1024)
	if totalSlots >= maxCap/4 {
		return int(maxCap)
	}
	return int(totalSlots * 4)
}

type offerIntakeQueue struct {
	maxPending int
	mu         sync.Mutex
	queue      []string
	pending    map[string]struct{}
	notify     chan struct{}
}

func newOfferIntakeQueue(maxPending int) *offerIntakeQueue {
	if maxPending < 1 {
		maxPending = 1
	}
	return &offerIntakeQueue{
		maxPending: maxPending,
		queue:      make([]string, 0, min(maxPending, 64)),
		pending:    make(map[string]struct{}),
		notify:     make(chan struct{}, 1),
	}
}

func (q *offerIntakeQueue) signalReadyLocked() {
	if len(q.queue) == 0 {
		return
	}
	select {
	case q.notify <- struct{}{}:
	default:
	}
}

// enqueue adds attemptID to the pending queue unless skip(attemptID) reports
// it should not be queued (for example, when already registered in-flight).
// Evaluating skip while holding q.mu serializes against popAndRegister (which
// registers in-flight state under q.mu), preserving q.mu -> inFlightMu order
// and closing the race where an attempt starts running between check and enqueue.
func (q *offerIntakeQueue) enqueue(attemptID string, skip func(string) bool) (bool, string) {
	if attemptID == "" {
		return false, ""
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if skip != nil && skip(attemptID) {
		return false, ""
	}
	if _, exists := q.pending[attemptID]; exists {
		return false, ""
	}
	var evicted string
	if len(q.queue) >= q.maxPending {
		evicted = q.queue[0]
		q.queue = q.queue[1:]
		delete(q.pending, evicted)
	}
	q.queue = append(q.queue, attemptID)
	q.pending[attemptID] = struct{}{}
	q.signalReadyLocked()
	return true, evicted
}

func (q *offerIntakeQueue) remove(attemptID string) bool {
	if attemptID == "" {
		return false
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if _, exists := q.pending[attemptID]; !exists {
		return false
	}
	delete(q.pending, attemptID)
	for i, id := range q.queue {
		if id == attemptID {
			q.queue = append(q.queue[:i], q.queue[i+1:]...)
			break
		}
	}
	return true
}

func (q *offerIntakeQueue) clear() {
	if q == nil {
		return
	}
	q.mu.Lock()
	clear(q.pending)
	q.queue = q.queue[:0]
	q.mu.Unlock()
}

func (q *offerIntakeQueue) waitReady(ctx context.Context) bool {
	q.mu.Lock()
	ready := len(q.queue) > 0
	q.mu.Unlock()
	if ready {
		return ctx.Err() == nil
	}
	select {
	case <-ctx.Done():
		return false
	case <-q.notify:
		return ctx.Err() == nil
	}
}

// popAndRegister pops the next queued offer and invokes register while holding
// q.mu so concurrent cancelAttempt calls (which remove from q before checking
// d.inFlight) never observe a gap between queue removal and in-flight registration.
func (q *offerIntakeQueue) popAndRegister(register func(string) (inFlightSignals, bool)) (string, inFlightSignals, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for len(q.queue) > 0 {
		attemptID := q.queue[0]
		q.queue = q.queue[1:]
		delete(q.pending, attemptID)
		if sigs, ok := register(attemptID); ok {
			q.signalReadyLocked()
			return attemptID, sigs, true
		}
	}
	return "", inFlightSignals{}, false
}

func (d *Daemon) isInFlight(attemptID string) bool {
	d.inFlightMu.Lock()
	_, exists := d.inFlight[attemptID]
	d.inFlightMu.Unlock()
	return exists
}

func (d *Daemon) canDispatchOffer(intakeCtx, attemptCtx context.Context) bool {
	return intakeCtx.Err() == nil && attemptCtx.Err() == nil && d.fatalError() == nil && !d.draining.Load()
}

func (d *Daemon) enqueueOfferFrame(intakeCtx, attemptCtx context.Context, intake *offerIntakeQueue, attemptID string) bool {
	if !d.canDispatchOffer(intakeCtx, attemptCtx) {
		return false
	}
	if _, evictedID := intake.enqueue(attemptID, d.isInFlight); evictedID != "" {
		d.logErr("chef-runner: offer intake queue full (capacity=%d); evicted oldest pending offer %s for %s\n", intake.maxPending, evictedID, attemptID)
	}
	return true
}

func (d *Daemon) cancelAttempt(intake *offerIntakeQueue, attemptID string) bool {
	removed := intake.remove(attemptID)
	signaled := d.signalInFlightCancel(attemptID)
	return removed || signaled
}

func (d *Daemon) runOfferDispatcher(
	waitCtx, intakeCtx, attemptCtx context.Context,
	cancelWait context.CancelFunc,
	sem chan struct{},
	intake *offerIntakeQueue,
	wg *sync.WaitGroup,
) {
	for {
		if !intake.waitReady(waitCtx) {
			return
		}
		if !d.canDispatchOffer(intakeCtx, attemptCtx) {
			return
		}
		select {
		case <-waitCtx.Done():
			return
		case sem <- struct{}{}:
		}
		if waitCtx.Err() != nil || !d.canDispatchOffer(intakeCtx, attemptCtx) {
			<-sem
			return
		}
		attemptID, sigs, ok := intake.popAndRegister(func(id string) (inFlightSignals, bool) {
			if waitCtx.Err() != nil || !d.canDispatchOffer(intakeCtx, attemptCtx) {
				return inFlightSignals{}, false
			}
			return d.tryRegisterInFlight(id)
		})
		if !ok {
			<-sem
			continue
		}
		d.activeSlots.Add(1)
		d.notifyHeartbeat()
		wg.Add(1)
		go d.runWorkerSlot(attemptCtx, cancelWait, sem, wg, attemptID, sigs)
	}
}
