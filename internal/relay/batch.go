package relay

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
)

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
			return 0, false, drainError{err: err}
		}
		return 1, false, nil
	}

	batchSem := make(chan struct{}, w.cfg.MaxConcurrentShardMessages)
	var (
		wg        sync.WaitGroup
		processed atomic.Int64
		errMu     sync.Mutex
		firstErr  error
		canceled  bool
	)
	recordErr := func(err error) {
		errMu.Lock()
		if firstErr == nil {
			firstErr = err
		}
		errMu.Unlock()
	}

dispatchLoop:
	for _, msg := range msgs {
		if pollCtx.Err() != nil {
			canceled = true
			break dispatchLoop
		}
		select {
		case batchSem <- struct{}{}:
		case <-pollCtx.Done():
			canceled = true
			break dispatchLoop
		}
		if pollCtx.Err() != nil {
			<-batchSem
			canceled = true
			break dispatchLoop
		}
		wg.Add(1)
		go func(m redis.XMessage) {
			defer wg.Done()
			defer func() { <-batchSem }()
			if err := w.processMessage(drainCtx, c, streamKey, m); err != nil {
				recordErr(err)
				return
			}
			processed.Add(1)
		}(msg)
	}

	wg.Wait()
	if firstErr != nil {
		return int(processed.Load()), canceled, drainError{err: firstErr}
	}
	return int(processed.Load()), canceled, nil
}

// runBridgeLoop drains shard's OutboxStore into its Valkey Stream on an
// independent goroutine so slow webhook deliveries in consumeShard/reclaimShard
// cannot stall outbox bridging.
func (w *Worker) runBridgeLoop(pollCtx context.Context, shard int) {
	bridgeTimer := time.NewTimer(0)
	defer bridgeTimer.Stop()

	for {
		select {
		case <-pollCtx.Done():
			return
		case <-bridgeTimer.C:
			bridged, err := w.BridgeShard(pollCtx, shard)
			if err != nil && pollCtx.Err() == nil {
				w.logger.LogAttrs(pollCtx, slog.LevelWarn, "relay shard bridge error",
					slog.Int("shard", shard), slog.String("error", err.Error()))
			}
			if pollCtx.Err() != nil {
				return
			}
			if bridged > 0 {
				bridgeTimer.Reset(time.Millisecond)
			} else {
				bridgeTimer.Reset(w.cfg.OutboxPollInterval)
			}
		}
	}
}
