package nodeapi

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/coder/websocket"
)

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
		return websocket.StatusInternalError, "system pool lookup failed"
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
	active := make(map[string]struct{}, len(attempts))
	for _, attempt := range attempts {
		active[attempt.ID] = struct{}{}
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
	for id := range sent {
		if _, ok := active[id]; !ok {
			delete(sent, id)
		}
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
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := conn.Ping(ctx); err != nil {
				return
			}
			if status, reason, closeNow := verifyChannelBinding(ctx, t.svc, sysID, poolID); closeNow {
				_ = conn.Close(status, reason)
				return
			}
			if err := writeOfferFrames(ctx, conn, t.svc, sysID, poolID, &sequence, sent); err != nil {
				_ = conn.Close(websocket.StatusInternalError, "offer projection failed")
				return
			}
		}
	}
}
