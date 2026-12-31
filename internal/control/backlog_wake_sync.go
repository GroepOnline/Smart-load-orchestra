package control

import (
	"context"
	"log/slog"
	"time"
)

const backlogWakeReconnectInterval = 250 * time.Millisecond

type poolCapacityWakeSubscriber interface {
	SubscribePoolCapacityWakes(ctx context.Context) (<-chan string, func() error, error)
}

// RunBacklogWakeSync subscribes to Valkey Pub/Sub pool capacity wake
// notifications and forwards them non-blockingly to the local backlog
// dispatcher wake channel so split-plane node capacity releases trigger
// immediate drains.
func (s *backlogService) RunBacklogWakeSync(ctx context.Context) {
	sub, ok := s.svc.deps.Aux.(poolCapacityWakeSubscriber)
	if !ok {
		return
	}
	for {
		if ctx.Err() != nil {
			return
		}
		msgCh, closeSub, err := sub.SubscribePoolCapacityWakes(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			slog.WarnContext(ctx, "control: backlog wake Pub/Sub unavailable; retrying", "error", err)
			if !waitBacklogWakeRetry(ctx, backlogWakeReconnectInterval) {
				return
			}
			continue
		}
		closedByPeer := s.pumpBacklogWakeMessages(ctx, msgCh)
		if closeSub != nil {
			_ = closeSub()
		}
		if !closedByPeer || ctx.Err() != nil {
			return
		}
		if !waitBacklogWakeRetry(ctx, backlogWakeReconnectInterval) {
			return
		}
	}
}

func (s *backlogService) pumpBacklogWakeMessages(ctx context.Context, msgCh <-chan string) bool {
	for {
		select {
		case <-ctx.Done():
			return false
		case _, ok := <-msgCh:
			if !ok {
				return true
			}
			select {
			case s.wakeCh <- struct{}{}:
			default:
			}
		}
	}
}

func waitBacklogWakeRetry(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
