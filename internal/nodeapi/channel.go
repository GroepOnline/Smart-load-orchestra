package nodeapi

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	"github.com/coder/websocket"

	"github.com/GroepOnline/Smart-load-orchestra/internal/wsticket"
)

type nodeFrame struct {
	Type     string         `json:"type"`
	Sequence int64          `json:"sequence"`
	Payload  map[string]any `json:"payload"`
}

func refreshChannelPool(ctx context.Context, svc *Service, sysID string, poolID *string, sent map[string]struct{}) error {
	nextPoolID, err := svc.ResolveSystemPool(ctx, sysID)
	if err != nil {
		return err
	}
	if nextPoolID != *poolID {
		*poolID = nextPoolID
		clear(sent)
	}
	return nil
}

func writeOfferFrames(ctx context.Context, conn *websocket.Conn, svc *Service, sysID string, poolID *string, sequence *int64, sent map[string]struct{}) error {
	attempts, decommissioned, err := svc.pollOfferedAttemptsInPool(ctx, *poolID, sysID)
	if err != nil || decommissioned {
		prevPoolID := *poolID
		if poolErr := refreshChannelPool(ctx, svc, sysID, poolID, sent); poolErr != nil {
			if err != nil {
				return err
			}
			return poolErr
		}
		if decommissioned && *poolID == prevPoolID {
			attempts = nil
		} else if *poolID != prevPoolID {
			attempts, decommissioned, err = svc.pollOfferedAttemptsInPool(ctx, *poolID, sysID)
			if err == nil && decommissioned {
				attempts = nil
			}
		}
		if err != nil {
			return err
		}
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

func (t *transport) OpenNodeChannel(w http.ResponseWriter, r *http.Request, sysId string) {
	protocol, token, ok := wsticket.FromSubprotocols(r)
	if !ok {
		writeProblem(w, ErrBadRequest)
		return
	}
	if err := t.svc.ConsumeTicket(r.Context(), sysId, token); err != nil {
		writeProblem(w, err)
		return
	}
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{protocol}})
	if err != nil {
		return
	}
	defer func() { _ = conn.Close(websocket.StatusNormalClosure, "node channel closed") }()
	ctx := conn.CloseRead(r.Context())
	poolID, err := t.svc.ResolveSystemPool(ctx, sysId)
	if err != nil {
		_ = conn.Close(websocket.StatusInternalError, "offer projection failed")
		return
	}
	var sequence int64
	sent := make(map[string]struct{})
	if err := writeOfferFrames(ctx, conn, t.svc, sysId, &poolID, &sequence, sent); err != nil {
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
			if err := writeOfferFrames(ctx, conn, t.svc, sysId, &poolID, &sequence, sent); err != nil {
				_ = conn.Close(websocket.StatusInternalError, "offer projection failed")
				return
			}
		}
	}
}
