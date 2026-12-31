package nodeapi

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"strings"
	"time"

	"github.com/coder/websocket"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/wsticket"
)

var errSystemPoolDecommissioned = errors.New("nodeapi: system pool projection decommissioned")

const nodeChannelProtocolV2 = "2"

type nodeFrame struct {
	Type     string         `json:"type"`
	Sequence int64          `json:"sequence"`
	Payload  map[string]any `json:"payload"`
}

func supportsControlFrames(r *http.Request) bool {
	if strings.TrimSpace(r.URL.Query().Get("protocol")) == nodeChannelProtocolV2 {
		return true
	}
	return strings.TrimSpace(r.Header.Get("X-Chef-Node-Protocol")) == nodeChannelProtocolV2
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

func writeTypedNodeFrame(ctx context.Context, conn *websocket.Conn, frameType string, sequence *int64, payload map[string]any, timeout time.Duration) error {
	frame := nodeFrame{Type: frameType, Sequence: *sequence, Payload: payload}
	*sequence++
	raw, err := json.Marshal(frame)
	if err != nil {
		if ctx.Err() == nil {
			_ = conn.Close(websocket.StatusInternalError, "frame encode failed")
		}
		return err
	}
	if err := writeNodeFrame(ctx, conn, raw, timeout); err != nil {
		_ = conn.CloseNow()
		return err
	}
	return nil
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
		if err := writeTypedNodeFrame(ctx, conn, "offer", sequence, map[string]any{"attempt": attempt}, ioTimeout); err != nil {
			return err
		}
		sent[attempt.ID] = attempt.LeaseExpiresAtMs
	}
	return nil
}

func startNodeAckReader(parent context.Context, conn *websocket.Conn) (context.Context, func()) {
	ctx, cancel := context.WithCancel(parent)
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer cancel()
		for {
			typ, raw, err := conn.Read(ctx)
			if err != nil {
				return
			}
			if typ != websocket.MessageText {
				_ = conn.Close(websocket.StatusUnsupportedData, "node channel ack must be text")
				return
			}
			var ack nodeFrame
			if err := json.Unmarshal(raw, &ack); err != nil || ack.Type != "ack" {
				_ = conn.Close(websocket.StatusPolicyViolation, "invalid client control frame")
				return
			}
		}
	}()
	return ctx, func() {
		cancel()
		_ = conn.CloseNow()
		<-done
	}
}

func (t *transport) checkInitialDrain(ctx context.Context, conn *websocket.Conn, sysID string, sequence *int64, ioTimeout time.Duration) (bool, error) {
	sys, err := t.svc.systemAndPool(ctx, sysID)
	if err != nil {
		return false, nil //nolint:nilerr // best-effort initial drain check; live channel continues if lookup fails
	}
	if sys.Status != domain.SystemDraining {
		return false, nil
	}
	if err := writeTypedNodeFrame(ctx, conn, "drain", sequence, map[string]any{"reason": "system_draining"}, ioTimeout); err != nil {
		return false, err
	}
	return true, nil
}

func (t *transport) handleNodeSignal(
	ctx context.Context,
	conn *websocket.Conn,
	sysID string,
	poolID *string,
	sequence *int64,
	sent map[string]int64,
	drainSent *bool,
	v2 bool,
	ioTimeout time.Duration,
	msg nodeConnSignal,
) error {
	if msg.overflow {
		return writeOfferFrames(ctx, conn, t.svc, sysID, poolID, sequence, sent, ioTimeout)
	}
	switch msg.signal.Type {
	case "cancel":
		if !v2 || msg.signal.AttemptID == "" {
			return nil
		}
		payload := map[string]any{"attempt_id": msg.signal.AttemptID}
		if msg.signal.JobID != "" {
			payload["job_id"] = msg.signal.JobID
		}
		return writeTypedNodeFrame(ctx, conn, "cancel", sequence, payload, ioTimeout)
	case "drain":
		if !v2 || *drainSent {
			return nil
		}
		reason := msg.signal.Reason
		if reason == "" {
			reason = "system_draining"
		}
		if err := writeTypedNodeFrame(ctx, conn, "drain", sequence, map[string]any{"reason": reason}, ioTimeout); err != nil {
			return err
		}
		*drainSent = true
		return nil
	case "offer", "reconcile", "":
		return writeOfferFrames(ctx, conn, t.svc, sysID, poolID, sequence, sent, ioTimeout)
	default:
		return nil
	}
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
	v2 := supportsControlFrames(r)
	poolID, poolErr := t.svc.ResolveSystemPool(r.Context(), sysId)
	var sub *nodeChannelSub
	if poolErr == nil {
		sub = t.hub.Subscribe(poolID, sysId)
	}
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{protocol}})
	if err != nil {
		sub.Close()
		return
	}
	defer func() { _ = conn.Close(websocket.StatusNormalClosure, "node channel closed") }()

	var ctx context.Context
	var stopReader func()
	if v2 {
		ctx, stopReader = startNodeAckReader(r.Context(), conn)
		defer stopReader()
	} else {
		ctx = conn.CloseRead(r.Context())
	}

	if poolErr != nil {
		if ctx.Err() == nil {
			_ = conn.Close(websocket.StatusInternalError, "offer projection failed")
		}
		return
	}

	t.runNodeChannelLoop(ctx, conn, sysId, poolID, sub, v2)
}

func nodeReconcileInterval(hasPush bool, pollInterval time.Duration) time.Duration {
	if hasPush {
		return nodeWSIOTimeout(pollInterval)
	}
	return pollInterval
}

func (t *transport) runNodeChannelLoop(ctx context.Context, conn *websocket.Conn, sysId, poolID string, sub *nodeChannelSub, v2 bool) {
	defer func() { sub.Close() }()
	subPoolID := poolID

	pollInterval := t.svc.ChannelPollInterval()
	ioTimeout := nodeWSIOTimeout(pollInterval)
	var sequence int64
	sent := make(map[string]int64)
	drainSent := false

	if err := writeOfferFrames(ctx, conn, t.svc, sysId, &poolID, &sequence, sent, ioTimeout); err != nil {
		return
	}
	if v2 {
		sentDrain, err := t.checkInitialDrain(ctx, conn, sysId, &sequence, ioTimeout)
		if err != nil {
			return
		}
		drainSent = sentDrain
	}

	pingTicker := time.NewTicker(pollInterval)
	defer pingTicker.Stop()
	reconcileTicker := time.NewTicker(nodeReconcileInterval(t.hub != nil && t.hub.push != nil, pollInterval))
	defer reconcileTicker.Stop()

	resubscribeIfPoolChanged := func() {
		if poolID == subPoolID {
			return
		}
		sub.Close()
		sub = t.hub.Subscribe(poolID, sysId)
		subPoolID = poolID
	}

	for {
		select {
		case <-ctx.Done():
			return
		case msg, open := <-sub.Signals():
			if !open {
				return
			}
			if err := t.handleNodeSignal(ctx, conn, sysId, &poolID, &sequence, sent, &drainSent, v2, ioTimeout, msg); err != nil {
				return
			}
			resubscribeIfPoolChanged()
		case <-pingTicker.C:
			if err := pingNodeConn(ctx, conn, ioTimeout); err != nil {
				_ = conn.CloseNow()
				return
			}
		case <-reconcileTicker.C:
			if err := writeOfferFrames(ctx, conn, t.svc, sysId, &poolID, &sequence, sent, ioTimeout); err != nil {
				return
			}
			resubscribeIfPoolChanged()
		}
	}
}
