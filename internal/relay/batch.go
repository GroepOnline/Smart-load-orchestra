package relay

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/streamworker"
)

type batchErrState struct {
	mu       sync.Mutex
	firstErr error
}

func (e *batchErrState) record(err error) {
	e.mu.Lock()
	if e.firstErr == nil {
		e.firstErr = err
	}
	e.mu.Unlock()
}

type batchCounters struct {
	nextIdx   atomic.Int64
	processed atomic.Int64
}

type batchState struct {
	wg       sync.WaitGroup
	canceled atomic.Bool
	counters batchCounters
	errs     batchErrState
}

// processBatch processes stream messages concurrently up to
// MaxConcurrentShardMessages. Each message acknowledges itself via XAck as
// soon as its own fan-out completes or persists to "{dlq:<subId>}".
// When pollCtx is canceled, no new messages are dispatched while already
// started deliveries drain within drainCtx (WorkerShutdownTimeout).
func (w *Worker) processBatch(
	pollCtx, drainCtx context.Context,
	c redis.Cmdable,
	streamKey string,
	msgs []redis.XMessage,
) (int, bool, error) {
	if len(msgs) == 0 {
		return 0, false, nil
	}
	if len(msgs) == 1 {
		if pollCtx.Err() != nil {
			return 0, true, nil //nolint:nilerr // stop batch poll cleanly on context cancellation
		}
		if err := w.processMessage(drainCtx, c, streamKey, msgs[0]); err != nil {
			return 0, false, streamworker.DrainError{Err: err}
		}
		return 1, false, nil
	}

	if w.cfg.MaxConcurrentShardMessages <= 1 {
		processed := 0
		var firstErr error
		canceled := false
		for i := range msgs {
			if pollCtx.Err() != nil {
				canceled = true
				break
			}
			if err := w.processMessage(drainCtx, c, streamKey, msgs[i]); err != nil {
				if firstErr == nil {
					firstErr = err
				}
				continue
			}
			processed++
		}
		if firstErr != nil {
			return processed, canceled, streamworker.DrainError{Err: firstErr}
		}
		return processed, canceled, nil
	}

	workers := min(len(msgs), w.cfg.MaxConcurrentShardMessages)
	state := &batchState{}
	for range workers - 1 {
		state.wg.Add(1)
		go w.runBatchWorker(pollCtx, drainCtx, c, streamKey, msgs, state)
	}
	w.drainBatchWorker(pollCtx, drainCtx, c, streamKey, msgs, state)
	state.wg.Wait()

	if state.errs.firstErr != nil {
		return int(state.counters.processed.Load()), state.canceled.Load(), streamworker.DrainError{Err: state.errs.firstErr}
	}
	return int(state.counters.processed.Load()), state.canceled.Load(), nil
}

func (w *Worker) runBatchWorker(
	pollCtx, drainCtx context.Context,
	c redis.Cmdable,
	streamKey string,
	msgs []redis.XMessage,
	state *batchState,
) {
	defer state.wg.Done()
	w.drainBatchWorker(pollCtx, drainCtx, c, streamKey, msgs, state)
}

func (w *Worker) drainBatchWorker(
	pollCtx, drainCtx context.Context,
	c redis.Cmdable,
	streamKey string,
	msgs []redis.XMessage,
	state *batchState,
) {
	for {
		if pollCtx.Err() != nil {
			if state.counters.nextIdx.Load() < int64(len(msgs)) {
				state.canceled.Store(true)
			}
			return
		}
		idx := int(state.counters.nextIdx.Add(1) - 1)
		if idx >= len(msgs) {
			return
		}
		if pollCtx.Err() != nil {
			state.canceled.Store(true)
			return
		}
		if err := w.processMessage(drainCtx, c, streamKey, msgs[idx]); err != nil {
			state.errs.record(err)
			continue
		}
		state.counters.processed.Add(1)
	}
}
