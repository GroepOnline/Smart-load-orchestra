package nodeapi

import (
	"context"
	"errors"
	"time"

	"github.com/coder/websocket"
	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type nodeChannelState struct {
	poolID      string
	sequence    int64
	sentOffers  map[string]int64
	sentCancels map[string]struct{}
	drainSent   bool
	v2          bool
}

func newNodeChannelState(poolID string, v2 bool) *nodeChannelState {
	return &nodeChannelState{
		poolID:      poolID,
		sentOffers:  make(map[string]int64),
		sentCancels: make(map[string]struct{}),
		v2:          v2,
	}
}

type activeCancelObligation struct {
	AttemptID string
	JobID     string
}

func isNonTerminalAttemptState(state domain.AttemptState) bool {
	switch state {
	case domain.AttemptOffered, domain.AttemptClaimed, domain.AttemptRunning, domain.AttemptReconciling:
		return true
	default:
		return false
	}
}

func cancelReconcileLimit(svc *Service) int {
	return max(svc.cfg.ChannelPageLimit, svc.cfg.ReaperBatchSize)
}

func maxSentCancelEntries(svc *Service) int {
	return max(cancelReconcileLimit(svc)*4, 64)
}

func writeDrainFrameIfNew(ctx context.Context, conn *websocket.Conn, state *nodeChannelState, reason string, ioTimeout time.Duration) error {
	if !state.v2 || state.drainSent {
		return nil
	}
	if reason == "" {
		reason = "system_draining"
	}
	if err := writeTypedNodeFrame(ctx, conn, "drain", &state.sequence, map[string]any{"reason": reason}, ioTimeout); err != nil {
		return err
	}
	state.drainSent = true
	return nil
}

func writeCancelFrameIfNew(ctx context.Context, conn *websocket.Conn, state *nodeChannelState, attemptID, jobID string, maxEntries int, ioTimeout time.Duration) error {
	if !state.v2 || attemptID == "" {
		return nil
	}
	if _, alreadySent := state.sentCancels[attemptID]; alreadySent {
		return nil
	}
	payload := map[string]any{"attempt_id": attemptID}
	if jobID != "" {
		payload["job_id"] = jobID
	}
	if err := writeTypedNodeFrame(ctx, conn, "cancel", &state.sequence, payload, ioTimeout); err != nil {
		return err
	}
	if maxEntries > 0 && len(state.sentCancels) >= maxEntries {
		clear(state.sentCancels)
	}
	state.sentCancels[attemptID] = struct{}{}
	return nil
}

func reconcileNodeChannel(ctx context.Context, conn *websocket.Conn, svc *Service, sysID string, state *nodeChannelState, ioTimeout time.Duration) error {
	prevPoolID := state.poolID
	if err := writeOfferFrames(ctx, conn, svc, sysID, &state.poolID, &state.sequence, state.sentOffers, ioTimeout); err != nil {
		return err
	}
	if state.poolID != prevPoolID {
		clear(state.sentCancels)
	}
	if !state.v2 {
		return nil
	}
	if err := reconcileDrainState(ctx, conn, svc, sysID, state, ioTimeout); err != nil {
		return err
	}
	return reconcileActiveCancels(ctx, conn, svc, sysID, state, ioTimeout)
}

func reconcileDrainState(ctx context.Context, conn *websocket.Conn, svc *Service, sysID string, state *nodeChannelState, ioTimeout time.Duration) error {
	sys, err := svc.systemAndPool(ctx, sysID)
	if err != nil {
		return nil //nolint:nilerr // best-effort drain check; live channel continues if entity lookup fails transiently
	}
	if sys.Status != domain.SystemDraining {
		state.drainSent = false
		return nil
	}
	return writeDrainFrameIfNew(ctx, conn, state, "system_draining", ioTimeout)
}

func reconcileActiveCancels(ctx context.Context, conn *websocket.Conn, svc *Service, sysID string, state *nodeChannelState, ioTimeout time.Duration) error {
	items, truncated, err := activeCancelObligations(ctx, svc, state.poolID, sysID)
	if err != nil {
		return nil //nolint:nilerr // best-effort cancel reconcile; live channel continues if store lookup fails transiently
	}
	maxEntries := maxSentCancelEntries(svc)
	pruneSentCancels(state.sentCancels, items, truncated, maxEntries)
	for _, item := range items {
		if err := writeCancelFrameIfNew(ctx, conn, state, item.AttemptID, item.JobID, maxEntries, ioTimeout); err != nil {
			return err
		}
	}
	return nil
}

func pruneSentCancels(sent map[string]struct{}, active []activeCancelObligation, truncated bool, maxEntries int) {
	if len(sent) == 0 {
		return
	}
	if truncated {
		if len(sent) > maxEntries {
			clear(sent)
		}
		return
	}
	if len(active) == 0 {
		clear(sent)
		return
	}
	keep := make(map[string]struct{}, len(active))
	for _, item := range active {
		keep[item.AttemptID] = struct{}{}
	}
	for id := range sent {
		if _, ok := keep[id]; !ok {
			delete(sent, id)
		}
	}
}

const maxCancelReconcilePages = 16

func activeCancelObligations(ctx context.Context, svc *Service, poolID, sysID string) ([]activeCancelObligation, bool, error) {
	cancelKey, err := redisstore.PoolCancelActionsKey(poolID)
	if err != nil {
		return nil, false, err
	}
	c, err := svc.cmd(ctx, cancelKey)
	if err != nil {
		return nil, false, err
	}
	limit := cancelReconcileLimit(svc)
	out := make([]activeCancelObligation, 0, min(limit, 32))
	offset := int64(0)
	truncated := false
	for page := range maxCancelReconcilePages {
		ids, err := c.ZRangeArgs(ctx, redis.ZRangeArgs{
			Key:     cancelKey,
			Start:   "-inf",
			Stop:    "+inf",
			ByScore: true,
			Offset:  offset,
			Count:   int64(limit + 1),
		}).Result()
		if err != nil {
			return nil, false, err
		}
		moreInSet := len(ids) > limit
		if moreInSet {
			ids = ids[:limit]
		}
		if len(ids) == 0 {
			break
		}
		batch, err := readActiveCancelBatch(ctx, c, poolID, sysID, ids)
		if err != nil {
			return nil, false, err
		}
		out = append(out, batch...)
		if len(out) >= limit {
			truncated = len(out) > limit || moreInSet
			out = out[:limit]
			break
		}
		if !moreInSet {
			break
		}
		offset += int64(len(ids))
		if page == maxCancelReconcilePages-1 {
			truncated = true
		}
	}
	return out, truncated, nil
}

func readActiveCancelBatch(ctx context.Context, c redis.Cmdable, poolID, sysID string, ids []string) ([]activeCancelObligation, error) {
	pipe := c.Pipeline()
	cmds := make([]*redis.SliceCmd, len(ids))
	queued := 0
	for i, attemptID := range ids {
		attKey, err := redisstore.PoolAttemptKey(poolID, attemptID)
		if err != nil {
			continue
		}
		cmds[i] = pipe.HMGet(ctx, attKey, "sys", "state", "job", "cancel_requested")
		queued++
	}
	if queued == 0 {
		return nil, nil
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return nil, err
	}
	out := make([]activeCancelObligation, 0, len(ids))
	for i, attemptID := range ids {
		if cmds[i] == nil {
			continue
		}
		vals, err := cmds[i].Result()
		if err != nil || len(vals) < 4 {
			continue
		}
		attSys, _ := vals[0].(string)
		attState, _ := vals[1].(string)
		attJob, _ := vals[2].(string)
		cancelReq, _ := vals[3].(string)
		if attSys != sysID || cancelReq != "1" || !isNonTerminalAttemptState(domain.AttemptState(attState)) {
			continue
		}
		out = append(out, activeCancelObligation{AttemptID: attemptID, JobID: attJob})
	}
	return out, nil
}
