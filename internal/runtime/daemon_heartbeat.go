package runtime

import (
	"context"
)

func (d *Daemon) reportedAvailableSlots() int64 {
	if d.draining.Load() {
		return 0
	}
	avail := d.cfg.Runner.AvailableSlots - d.activeSlots.Load()
	if avail < 0 {
		return 0
	}
	return avail
}

func (d *Daemon) buildDaemonHeartbeat(slots int64) Heartbeat {
	hb := Heartbeat{
		Capacity:       d.cfg.Runner.Capacity,
		AvailableSlots: slots,
	}
	if err := attachHeartbeatPSI(&hb, d.cfg.Runner.PSI, d.cfg.Clock); err != nil {
		d.logErr("chef-runner: read psi: %v\n", err)
	}
	if err := attachHeartbeatCachedImages(context.Background(), &hb, d.cfg.Runner.CachedImages, msDuration(d.cfg.Runner.Policy.HeartbeatIntervalMs)); err != nil {
		d.logErr("chef-runner: read cached images: %v\n", err)
	}
	return hb
}

func (d *Daemon) notifyHeartbeat() {
	select {
	case d.hbNotify <- struct{}{}:
	default:
	}
}

func (d *Daemon) startHeartbeatLoop(ctx context.Context) <-chan struct{} {
	done := make(chan struct{})
	interval := msDuration(d.cfg.Runner.Policy.HeartbeatIntervalMs)
	go func() {
		defer close(done)
		d.sendCurrentHeartbeat(ctx)
		ticker := newTicker(d.cfg.Clock, interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-d.hbNotify:
				d.sendCurrentHeartbeat(ctx)
			case <-ticker.Chan():
				d.sendCurrentHeartbeat(ctx)
			}
		}
	}()
	return done
}

func (d *Daemon) sendCurrentHeartbeat(ctx context.Context) {
	phase := "active"
	if d.draining.Load() {
		phase = "draining"
	} else if d.activeSlots.Load() == 0 {
		phase = "idle"
	}
	d.sendHeartbeat(ctx, d.buildDaemonHeartbeat(d.reportedAvailableSlots()), phase)
}

func (d *Daemon) sendHeartbeat(ctx context.Context, hb Heartbeat, phase string) {
	if ctx.Err() != nil {
		return
	}
	if err := d.node.Heartbeat(ctx, hb); err != nil && ctx.Err() == nil {
		d.logErr("chef-runner: %s heartbeat: %v\n", phase, err)
	}
}

func (d *Daemon) sendDrainHeartbeat(attemptCtx context.Context) {
	if attemptCtx.Err() != nil {
		return
	}
	ctx, cancel := withTimeout(attemptCtx, d.cfg.Clock, msDuration(d.cfg.Runner.Policy.HeartbeatIntervalMs))
	defer cancel()
	d.sendHeartbeat(ctx, d.buildDaemonHeartbeat(0), "draining")
}
