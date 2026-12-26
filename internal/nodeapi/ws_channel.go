package nodeapi

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"time"

	"github.com/coder/websocket"

	"github.com/GroepOnline/Smart-load-orchestra/internal/wsticket"
)

var errSystemPoolDecommissioned = errors.New("nodeapi: system pool projection decommissioned")

type nodeFrame struct {
	Type     string         `json:"type"`
	Sequence int64          `json:"sequence"`
	Payload  map[string]any `json:"payload"`
}

func refreshChannelPool(ctx context.Context, svc *Service, sysID string, poolID *string, sent map[string]int64) error {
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

func resolveDecommissionedOrFailedPoll(ctx context.Context, svc *Service, sysID string, poolID *string, sent map[string]int64, decommissioned bool, pollErr error) ([]Attempt, error) {
	prevPoolID := *poolID
	if poolErrRefresh := refreshChannelPool(ctx, svc, sysID, poolID, sent); poolErrRefresh != nil {
		if pollErr != nil {
			return nil, pollErr
		}
		return nil, poolErrRefresh
	}
	if *poolID == prevPoolID {
		if decommissioned {
			return nil, errSystemPoolDecommissioned
		}
		return nil, pollErr
	}
	attempts, nextDecommissioned, err := svc.pollOfferedAttemptsInPool(ctx, *poolID, sysID)
	if err != nil {
		return nil, err
	}
	if nextDecommissioned {
		return nil, errSystemPoolDecommissioned
	}
	return attempts, nil
}

func closeChannelForOfferError(ctx context.Context, conn *websocket.Conn, err error) {
	if ctx.Err() != nil {
		return
	}
	if errors.Is(err, errSystemPoolDecommissioned) {
		_ = conn.Close(websocket.StatusGoingAway, "system pool decommissioned")
		return
	}
	_ = conn.Close(websocket.StatusInternalError, "offer projection failed")
}

func nodeWSIOTimeout(pollInterval time.Duration) time.Duration {
	const multiplier = 5
	if pollInterval > math.MaxInt64/multiplier {
		return pollInterval
	}
	return pollInterval * multiplier
}

func writeNodeFrame(ctx context.Context, conn *websocket.Conn, raw []byte, timeout time.Duration) error {
	writeCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return conn.Write(writeCtx, websocket.MessageText, raw)
}

func pingNodeConn(ctx context.Context, conn *websocket.Conn, timeout time.Duration) error {
	pingCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return conn.Ping(pingCtx)
}

func pruneSentOffers(sent map[string]int64, attempts []Attempt, pageLimit int, nowMs int64) {
	if len(sent) == 0 {
		return
	}
	if len(attempts) < pageLimit {
		if len(attempts) == 0 {
			clear(sent)
			return
		}
		active := make(map[string]struct{}, len(attempts))
		for _, attempt := range attempts {
			active[attempt.ID] = struct{}{}
		}
		for id := range sent {
			if _, ok := active[id]; !ok {
				delete(sent, id)
			}
		}
		return
	}
	for id, expiresAtMs := range sent {
		if expiresAtMs > 0 && expiresAtMs <= nowMs {
			delete(sent, id)
		}
	}
}

func writeOfferFrames(ctx context.Context, conn *websocket.Conn, svc *Service, sysID string, poolID *string, sequence *int64, sent map[string]int64, ioTimeout time.Duration) error {
	nowMs := svc.deps.Store.NowMs()
	attempts, decommissioned, err := svc.pollOfferedAttemptsInPool(ctx, *poolID, sysID)
	if err != nil || decommissioned {
		attempts, err = resolveDecommissionedOrFailedPoll(ctx, svc, sysID, poolID, sent, decommissioned, err)
		if err != nil {
			closeChannelForOfferError(ctx, conn, err)
			return err
		}
	}
	pruneSentOffers(sent, attempts, svc.cfg.ChannelPageLimit, nowMs)
	for _, attempt := range attempts {
		if _, ok := sent[attempt.ID]; ok {
			continue
		}
		frame := nodeFrame{Type: "offer", Sequence: *sequence, Payload: map[string]any{"attempt": attempt}}
		*sequence++
		raw, err := json.Marshal(frame)
		if err != nil {
			if ctx.Err() == nil {
				_ = conn.Close(websocket.StatusInternalError, "offer encode failed")
			}
			return err
		}
		if err := writeNodeFrame(ctx, conn, raw, ioTimeout); err != nil {
			_ = conn.CloseNow()
			return err
		}
		sent[attempt.ID] = attempt.LeaseExpiresAtMs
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
		if ctx.Err() == nil {
			_ = conn.Close(websocket.StatusInternalError, "offer projection failed")
		}
		return
	}
	pollInterval := t.svc.ChannelPollInterval()
	ioTimeout := nodeWSIOTimeout(pollInterval)
	var sequence int64
	sent := make(map[string]int64)
	if err := writeOfferFrames(ctx, conn, t.svc, sysId, &poolID, &sequence, sent, ioTimeout); err != nil {
		return
	}
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := pingNodeConn(ctx, conn, ioTimeout); err != nil {
				_ = conn.CloseNow()
				return
			}
			if err := writeOfferFrames(ctx, conn, t.svc, sysId, &poolID, &sequence, sent, ioTimeout); err != nil {
				return
			}
		}
	}
}
