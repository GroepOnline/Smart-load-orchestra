package otlpgateway

import (
	"context"
	"sync"
	"time"
)

const (
	spilloverDrainBatchSize  = 32
	spilloverDrainMinBackoff = 50 * time.Millisecond
	spilloverDrainMaxBackoff = 5 * time.Second
)

type drainerLifecycle struct {
	stop chan struct{}
	wg   sync.WaitGroup
}

// spilloverDrainer replays sealed spillover segments into the gateway worker
// queue in a dedicated background goroutine with adaptive backoff.
type spilloverDrainer struct {
	spillover *spilloverBuffer
	metrics   *Metrics
	queue     chan workItem
	notify    chan struct{}
	lifecycle drainerLifecycle
}

func newSpilloverDrainer(spillover *spilloverBuffer, metrics *Metrics, queue chan workItem) *spilloverDrainer {
	return &spilloverDrainer{
		spillover: spillover,
		metrics:   metrics,
		queue:     queue,
		notify:    make(chan struct{}, 1),
		lifecycle: drainerLifecycle{
			stop: make(chan struct{}),
		},
	}
}

func (d *spilloverDrainer) Start(ctx context.Context) {
	if d == nil {
		return
	}
	d.lifecycle.wg.Add(1)
	go d.run(ctx)
}

func (d *spilloverDrainer) Notify() {
	if d == nil {
		return
	}
	select {
	case d.notify <- struct{}{}:
	default:
	}
}

func (d *spilloverDrainer) Stop() {
	if d == nil {
		return
	}
	close(d.lifecycle.stop)
}

func (d *spilloverDrainer) Wait() {
	if d == nil {
		return
	}
	d.lifecycle.wg.Wait()
}

func (d *spilloverDrainer) run(ctx context.Context) {
	defer d.lifecycle.wg.Done()
	backoff := spilloverDrainMinBackoff
	timer := time.NewTimer(backoff)
	defer timer.Stop()

	for {
		select {
		case <-d.lifecycle.stop:
			d.drainRemaining(ctx)
			d.spillover.Close()
			return
		case <-ctx.Done():
			d.spillover.Close()
			return
		case <-d.notify:
			backoff = d.step(ctx, backoff)
			resetTimer(timer, backoff)
		case <-timer.C:
			backoff = d.step(ctx, backoff)
			resetTimer(timer, backoff)
		}
	}
}

func (d *spilloverDrainer) step(ctx context.Context, backoff time.Duration) time.Duration {
	if d.spillover == nil || d.spillover.Bytes() == 0 {
		return nextBackoff(backoff)
	}
	avail := cap(d.queue) - len(d.queue)
	if avail <= 0 {
		return nextBackoff(backoff)
	}
	limit := min(avail, spilloverDrainBatchSize)
	items := d.spillover.Drain(limit)
	d.metrics.setSpilloverBytes(d.spillover.Bytes())
	if len(items) == 0 {
		return nextBackoff(backoff)
	}
	for _, item := range items {
		select {
		case d.queue <- item:
		case <-ctx.Done():
			return spilloverDrainMaxBackoff
		}
	}
	return spilloverDrainMinBackoff
}

func (d *spilloverDrainer) drainRemaining(ctx context.Context) {
	if d.spillover == nil {
		return
	}
	for ctx.Err() == nil && d.spillover.Bytes() > 0 {
		items := d.spillover.Drain(64)
		d.metrics.setSpilloverBytes(d.spillover.Bytes())
		if len(items) == 0 {
			break
		}
		for _, item := range items {
			select {
			case d.queue <- item:
			case <-ctx.Done():
				return
			}
		}
	}
}

func (g *Gateway) runWorker() {
	defer g.workerWG.Done()
	for item := range g.queue {
		g.exporters.process(g.ctx, item)
	}
}

func nextBackoff(cur time.Duration) time.Duration {
	if cur <= 0 {
		return spilloverDrainMinBackoff
	}
	next := cur * 2
	if next > spilloverDrainMaxBackoff {
		return spilloverDrainMaxBackoff
	}
	return next
}

func resetTimer(t *time.Timer, d time.Duration) {
	if !t.Stop() {
		select {
		case <-t.C:
		default:
		}
	}
	t.Reset(d)
}
