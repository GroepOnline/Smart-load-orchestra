package nodeapi

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/coder/websocket"
)

// channelPoolVerifyTicks bounds how many offer-poll ticks elapse between
// periodic system status and pool-binding checks on a live node WebSocket.
const channelPoolVerifyTicks = 10

type nodeFrame struct {
	Type     string         `json:"type"`
	Sequence int64          `json:"sequence"`
	Payload  map[string]any `json:"payload"`
}

func closeStatusForBindingError(err error) (websocket.StatusCode, string) {
	switch {
	case errors.Is(err, ErrNotFound):
		return websocket.StatusGoingAway, "system no longer exists"
	case errors.Is(err, ErrSystemDecommissioned):
		return websocket.StatusGoingAway, "system decommissioned"
	default:
		return websocket.StatusInternalError, "offer projection failed"
	}
}

func verifyChannelBinding(ctx context.Context, svc *Service, sysID, cachedPoolID string) (websocket.StatusCode, string, bool) {
	nextPoolID, err := svc.ResolveSystemPool(ctx, sysID)
	if err != nil {
		status, reason := closeStatusForBindingError(err)
		return status, reason, true
	}
	if nextPoolID != cachedPoolID {
		return websocket.StatusGoingAway, "system pool binding changed", true
	}
	return 0, "", false
}

func writeOfferFrames(ctx context.Context, conn *websocket.Conn, svc *Service, sysID, poolID string, sequence *int64, sent map[string]struct{}) error {
	attempts, err := svc.OfferedAttemptsInPool(ctx, poolID, sysID)
	if err != nil {
		if status, reason, closeNow := verifyChannelBinding(ctx, svc, sysID, poolID); closeNow {
			_ = conn.Close(status, reason)
		}
		return err
	}
	for _, attempt := range attempts {
		if _, ok := sent[attempt.ID]; ok {
			continue
		}
		frame := nodeFrame{Type: "offer", Sequence: *sequence, Payload: map[string]any{"attempt": attempt}}
		*sequence++
		raw, err := json.Marshal(frame)
		if err != nil {
			return err
		}
		if err := conn.Write(ctx, websocket.MessageText, raw); err != nil {
			return err
		}
		sent[attempt.ID] = struct{}{}
	}
	return nil
}

func (t *transport) serveNodeChannel(ctx context.Context, conn *websocket.Conn, sysID string) {
	poolID, err := t.svc.ResolveSystemPool(ctx, sysID)
	if err != nil {
		status, reason := closeStatusForBindingError(err)
		_ = conn.Close(status, reason)
		return
	}
	var sequence int64
	sent := make(map[string]struct{})
	if err := writeOfferFrames(ctx, conn, t.svc, sysID, poolID, &sequence, sent); err != nil {
		_ = conn.Close(websocket.StatusInternalError, "offer projection failed")
		return
	}
	ticker := time.NewTicker(t.svc.ChannelPollInterval())
	defer ticker.Stop()
	var pollTicks int
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := conn.Ping(ctx); err != nil {
				return
			}
			pollTicks++
			if pollTicks >= channelPoolVerifyTicks {
				pollTicks = 0
				if status, reason, closeNow := verifyChannelBinding(ctx, t.svc, sysID, poolID); closeNow {
					_ = conn.Close(status, reason)
					return
				}
			}
			if err := writeOfferFrames(ctx, conn, t.svc, sysID, poolID, &sequence, sent); err != nil {
				return
			}
		}
	}
}
