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
	lastDrain   drainFrameOptions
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

type drainFrameOptions struct {
	Reason     string
	DeadlineAt string
	Force      *bool
}

func (o drainFrameOptions) normalized() drainFrameOptions {
	out := o
	if out.Reason == "" {
		out.Reason = "system_draining"
	}
	if out.Force != nil {
		f := *out.Force
		out.Force = &f
	}
	return out
}

func (o drainFrameOptions) equal(other drainFrameOptions) bool {
	if o.Reason != other.Reason || o.DeadlineAt != other.DeadlineAt {
		return false
	}
	if o.Force == nil || other.Force == nil {
		return o.Force == other.Force
	}
	return *o.Force == *other.Force
}

func writeDrainFrameIfNew(ctx context.Context, conn *websocket.Conn, state *nodeChannelState, opts drainFrameOptions, ioTimeout time.Duration) error {
	if !state.v2 {
		return nil
	}
	norm := opts.normalized()
	if state.drainSent && state.lastDrain.equal(norm) {
		return nil
	}
	payload := map[string]any{"reason": norm.Reason}
	if norm.DeadlineAt != "" {
		payload["drain_deadline_at"] = norm.DeadlineAt
	}
	if norm.Force != nil {
		payload["force"] = *norm.Force
	}
	if err := writeTypedNodeFrame(ctx, conn, "drain", &state.sequence, payload, ioTimeout); err != nil {
		return err
	}
	state.drainSent = true
	state.lastDrain = norm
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
		state.lastDrain = drainFrameOptions{}
		return nil
	}
	opts := drainFrameOptions{Reason: "system_draining"}
	if sys.MaintenanceReason != nil && *sys.MaintenanceReason != "" {
		opts.Reason = *sys.MaintenanceReason
	}
	if sys.DrainDeadlineAt != nil {
		opts.DeadlineAt = sys.DrainDeadlineAt.UTC().Format(time.RFC3339Nano)
	}
	if sys.DrainForce != nil {
		f := *sys.DrainForce
		opts.Force = &f
	}
	return writeDrainFrameIfNew(ctx, conn, state, opts, ioTimeout)
}

func reconcileActiveCancels(ctx context.Context, conn *websocket.Conn, svc *Service, sysID string, state *nodeChannelState, ioTimeout time.Duration) error {
	items, inSet, truncated, err := activeCancelObligations(ctx, svc, state.poolID, sysID, state.sentCancels)
	if err != nil {
		return nil //nolint:nilerr // best-effort cancel reconcile; live channel continues if store lookup fails transiently
	}
	maxEntries := maxSentCancelEntries(svc)
	pruneSentCancels(state.sentCancels, inSet, truncated, maxEntries)
	for _, item := range items {
		if err := writeCancelFrameIfNew(ctx, conn, state, item.AttemptID, item.JobID, maxEntries, ioTimeout); err != nil {
			return err
		}
	}
	return nil
}

func pruneSentCancels(sent, inSet map[string]struct{}, truncated bool, maxEntries int) {
	if len(sent) == 0 {
		return
	}
	if truncated {
		if len(sent) > maxEntries {
			clear(sent)
		}
		return
	}
	if len(inSet) == 0 {
		clear(sent)
		return
	}
	for id := range sent {
		if _, ok := inSet[id]; !ok {
			delete(sent, id)
		}
	}
}

const maxCancelReconcilePages = 16

func activeCancelObligations(ctx context.Context, svc *Service, poolID, sysID string, sent map[string]struct{}) ([]activeCancelObligation, map[string]struct{}, bool, error) {
	cancelKey, err := redisstore.PoolCancelActionsKey(poolID)
	if err != nil {
		return nil, nil, false, err
	}
	c, err := svc.cmd(ctx, cancelKey)
	if err != nil {
		return nil, nil, false, err
	}
	limit := cancelReconcileLimit(svc)
	maxScan := limit*maxCancelReconcilePages + len(sent)
	ids, err := c.ZRangeArgs(ctx, redis.ZRangeArgs{
		Key:     cancelKey,
		Start:   "-inf",
		Stop:    "+inf",
		ByScore: true,
		Offset:  0,
		Count:   int64(maxScan + 1),
	}).Result()
	if err != nil {
		return nil, nil, false, err
	}
	moreInSet := len(ids) > maxScan
	if moreInSet {
		ids = ids[:maxScan]
	}
	unsentIDs, inSet := filterUnsentCancelIDs(ids, sent)
	out := make([]activeCancelObligation, 0, min(limit, len(unsentIDs)))
	truncated := moreInSet
	for start := 0; start < len(unsentIDs); start += limit {
		end := min(start+limit, len(unsentIDs))
		batch, err := readActiveCancelBatch(ctx, c, poolID, sysID, unsentIDs[start:end])
		if err != nil {
			return nil, nil, false, err
		}
		out = append(out, batch...)
		if len(out) >= limit {
			truncated = len(out) > limit || end < len(unsentIDs) || moreInSet
			out = out[:limit]
			break
		}
	}
	return out, inSet, truncated, nil
}

func filterUnsentCancelIDs(ids []string, sent map[string]struct{}) ([]string, map[string]struct{}) {
	inSet := make(map[string]struct{}, len(ids))
	unsent := make([]string, 0, len(ids))
	for _, id := range ids {
		inSet[id] = struct{}{}
		if _, alreadySent := sent[id]; alreadySent {
			continue
		}
		unsent = append(unsent, id)
	}
	return unsent, inSet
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
