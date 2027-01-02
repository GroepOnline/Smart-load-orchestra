package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/control/ilbpolicy"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type (
	durableILBPolicyState       = ilbpolicy.DurableState
	ilbPolicyUpdateNotification = ilbpolicy.PolicyUpdateNotification
)

func (s *ilbPolicyService) hydrateILBStateOnStartup(ctx context.Context) {
	hydrateCtx, cancel := context.WithTimeout(ctx, ilbStartupHydrateTimeout)
	defer cancel()
	s.ilbMu.Lock()
	defer s.ilbMu.Unlock()
	if err := s.syncILBStateLocked(hydrateCtx, "startup"); err != nil {
		slog.WarnContext(ctx, "control: startup ILB policy hydration failed; using static fallback", "error", err)
	}
}

// ReconcileILBPolicy loads the durable ILB policy state from Valkey and updates
// the local scheduler state when Valkey holds a newer or unhydrated revision.
func (s *ilbPolicyService) ReconcileILBPolicy(ctx context.Context) error {
	s.ilbMu.Lock()
	defer s.ilbMu.Unlock()
	return s.syncILBStateLocked(ctx, "reconcile")
}

func (s *ilbPolicyService) syncILBStateLocked(ctx context.Context, source string) error {
	raw, stateRev, err := s.svc.deps.Aux.LoadILBPolicyState(ctx)
	if errors.Is(err, redisstore.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	cur := s.ilbState.Load()
	if cur != nil && cur.stateRevision >= stateRev && stateRev > 0 {
		s.ilbSync.record(s.svc.nowUTC(), source)
		return nil
	}
	var doc durableILBPolicyState
	if err := json.Unmarshal(raw, &doc); err != nil {
		return fmt.Errorf("control: decode durable ILB policy state: %w", err)
	}
	next, err := compileDurableILBState(doc, stateRev)
	if err != nil {
		return err
	}
	s.ilbState.Store(next)
	s.ilbSync.record(s.svc.nowUTC(), source)
	return nil
}

func compileDurableILBState(doc durableILBPolicyState, stateRev int64) (*ilbSchedulerState, error) {
	activeSched, err := ilb.NewScheduler(doc.ActivePolicy)
	if err != nil {
		return nil, fmt.Errorf("control: compile durable active ILB policy: %w", err)
	}
	activeDigest, err := ilbpolicy.ValidateDurableDigest("active", doc.ActiveDigest, activeSched.Policy())
	if err != nil {
		return nil, err
	}
	prevSched, prevDigest, err := ilbpolicy.CompileOptionalPolicy("previous", doc.PreviousPolicy, doc.PreviousDigest)
	if err != nil {
		return nil, err
	}
	shadowSched, shadowDigest, err := ilbpolicy.CompileOptionalPolicy("shadow", doc.ShadowPolicy, doc.ShadowDigest)
	if err != nil {
		return nil, err
	}
	nextEpoch := max(doc.NextEpoch, doc.ActiveEpoch, doc.PreviousEpoch, doc.ShadowEpoch)
	st := &ilbSchedulerState{
		policyRevision: doc.PolicyRevision,
		stateRevision:  stateRev,
		epochs: ilbRolloutEpochs{
			active:   doc.ActiveEpoch,
			previous: doc.PreviousEpoch,
			shadow:   doc.ShadowEpoch,
			next:     nextEpoch,
		},
		active:             activeSched,
		activeRevision:     doc.ActiveRevision,
		activeDigest:       activeDigest,
		previous:           prevSched,
		previousDigest:     prevDigest,
		shadow:             shadowSched,
		shadowDigest:       shadowDigest,
		shadowMinObs:       doc.ShadowMinObs,
		shadowMinWin:       time.Duration(doc.ShadowMinWinSec) * time.Second,
		canaryWeightPct:    doc.CanaryWeightPct,
		sloGuardrails:      doc.SLOGuardrails,
		lastRollbackReason: doc.LastRollbackReason,
	}
	if doc.PromotedAt != nil {
		st.promotedAt = *doc.PromotedAt
	}
	if prevSched == nil {
		st.epochs.previous = 0
	} else {
		st.previousRev = doc.PreviousRevision
	}
	if shadowSched == nil {
		st.epochs.shadow = 0
	} else {
		st.shadowRevision = doc.ShadowRevision
		if doc.ShadowStagedAt != nil {
			st.shadowStagedAt = *doc.ShadowStagedAt
		}
	}
	if doc.CanaryStartedAt != nil {
		st.canaryStartedAt = *doc.CanaryStartedAt
	}
	if doc.LastRollbackAt != nil {
		st.lastRollbackAt = *doc.LastRollbackAt
	}
	st.autoresearchStatus = ilbpolicy.CloneAutoresearchStatus(doc.AutoresearchStatus)
	return st, nil
}

func encodeDurableILBState(st *ilbSchedulerState, now time.Time) durableILBPolicyState {
	doc := durableILBPolicyState{
		PolicyRevision:     st.policyRevision,
		ActivePolicy:       st.active.Policy(),
		ActiveRevision:     st.activeRevision,
		ActiveDigest:       st.activeDigest,
		ActiveEpoch:        st.epochs.active,
		ShadowRevision:     st.shadowRevision,
		ShadowDigest:       st.shadowDigest,
		ShadowEpoch:        st.epochs.shadow,
		NextEpoch:          max(st.epochs.next, st.epochs.active, st.epochs.previous, st.epochs.shadow),
		ShadowMinObs:       st.shadowMinObs,
		ShadowMinWinSec:    int64(st.shadowMinWin / time.Second),
		CanaryWeightPct:    st.canaryWeightPct,
		SLOGuardrails:      st.sloGuardrails,
		LastRollbackReason: st.lastRollbackReason,
		UpdatedAt:          now,
	}
	if !st.promotedAt.IsZero() {
		t := st.promotedAt
		doc.PromotedAt = &t
	}
	if st.previous != nil {
		pol := st.previous.Policy()
		doc.PreviousPolicy = &pol
		doc.PreviousRevision = st.previousRev
		doc.PreviousDigest = st.previousDigest
		doc.PreviousEpoch = st.epochs.previous
	}
	if st.shadow != nil {
		pol := st.shadow.Policy()
		doc.ShadowPolicy = &pol
		if !st.shadowStagedAt.IsZero() {
			t := st.shadowStagedAt
			doc.ShadowStagedAt = &t
		}
	}
	if !st.canaryStartedAt.IsZero() {
		t := st.canaryStartedAt
		doc.CanaryStartedAt = &t
	}
	if !st.lastRollbackAt.IsZero() {
		t := st.lastRollbackAt
		doc.LastRollbackAt = &t
	}
	doc.AutoresearchStatus = ilbpolicy.CloneAutoresearchStatus(st.autoresearchStatus)
	return doc
}

func (s *ilbPolicyService) persistILBStateLocked(ctx context.Context, next *ilbSchedulerState) error {
	raw, err := json.Marshal(encodeDurableILBState(next, s.svc.nowUTC()))
	if err != nil {
		return err
	}
	if next.stateRevision == 0 {
		err = s.svc.deps.Aux.CreateILBPolicyState(ctx, raw)
		if err == nil {
			next.stateRevision = 1
			publishILBUpdateBestEffort(ctx, s, next)
			return nil
		}
		if errors.Is(err, redisstore.ErrAlreadyExists) {
			_ = s.syncILBStateLocked(ctx, "conflict")
		}
		return translateError(err)
	}
	newStateRev, err := s.svc.deps.Aux.SaveILBPolicyState(ctx, raw, next.stateRevision)
	if err != nil {
		return translateError(err)
	}
	next.stateRevision = newStateRev
	publishILBUpdateBestEffort(ctx, s, next)
	return nil
}

func publishILBUpdateBestEffort(ctx context.Context, s *ilbPolicyService, st *ilbSchedulerState) {
	if st.stateRevision < 1 {
		return
	}
	pubCtx, cancel := context.WithTimeout(ctx, ilbTelemetryWriteTimeout)
	defer cancel()
	if err := s.svc.deps.Aux.PublishILBPolicyUpdate(pubCtx, strconv.FormatInt(st.stateRevision, 10)); err != nil {
		slog.WarnContext(ctx, "control: publish ILB policy update failed (periodic reconcile will converge)", "error", err)
	}
}

func subscribeILBPubSub(ctx context.Context, s *ilbPolicyService) (<-chan string, func() error, bool) {
	msgCh, closeSub, err := s.svc.deps.Aux.SubscribeILBPolicyUpdates(ctx)
	if err != nil {
		s.ilbSync.pubsubConnected.Store(false)
		if ctx.Err() == nil {
			slog.WarnContext(ctx, "control: ILB policy Pub/Sub unavailable; scheduling reconnect with backoff", "error", err)
		}
		return nil, nil, false
	}
	s.ilbSync.pubsubConnected.Store(true)
	return msgCh, closeSub, true
}

// RunILBPolicySync keeps this replica's ILB scheduler synchronized with Valkey
// using self-healing Pub/Sub notifications paired with bounded periodic
// reconciliation.
func (s *ilbPolicyService) RunILBPolicySync(ctx context.Context) {
	_ = s.ReconcileILBPolicy(ctx)
	initialBackoff, maxBackoff := ilbpolicy.PubSubReconnectBounds(s.svc.cfg.ILBPubSubReconnectInitial, s.svc.cfg.ILBPubSubReconnectMax)
	ilbpolicy.RunPubSubSyncLoop(ctx, ilbpolicy.SyncLoopCallbacks{
		Interval:       ilbSyncInterval(s.svc.cfg),
		InitialBackoff: initialBackoff,
		MaxBackoff:     maxBackoff,
		Subscribe:      func(subCtx context.Context) (<-chan string, func() error, bool) { return subscribeILBPubSub(subCtx, s) },
		OnDisconnect:   func() { s.ilbSync.pubsubConnected.Store(false) },
		OnMessage:      func(msgCtx context.Context, msg string) { handleILBPubSubMessage(msgCtx, s, msg) },
		OnReconnect: func(recCtx context.Context) {
			reconcileILBPolicyOrWarn(recCtx, s, "control: post-reconnect ILB policy reconciliation failed")
		},
		OnPeriodicTick: func(tickCtx context.Context) {
			reconcileILBPolicyOrWarn(tickCtx, s, "control: periodic ILB policy reconciliation failed")
		},
	})
}

func handleILBPubSubMessage(ctx context.Context, s *ilbPolicyService, payload string) {
	if notifiedRev := ilbpolicy.ParsePubSubRevision(payload); notifiedRev > 0 {
		cur := s.ilbState.Load()
		if cur != nil && cur.stateRevision >= notifiedRev {
			return
		}
	}
	s.ilbMu.Lock()
	defer s.ilbMu.Unlock()
	if err := s.syncILBStateLocked(ctx, "pubsub"); err != nil && ctx.Err() == nil {
		slog.WarnContext(ctx, "control: ILB policy Pub/Sub sync failed", "error", err)
	}
}

func reconcileILBPolicyOrWarn(ctx context.Context, s *ilbPolicyService, msg string) {
	if err := s.ReconcileILBPolicy(ctx); err != nil && ctx.Err() == nil {
		slog.WarnContext(ctx, msg, "error", err)
	}
}
