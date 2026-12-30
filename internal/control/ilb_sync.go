package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type durableILBPolicyState struct {
	PolicyRevision     int64             `json:"policy_revision"`
	ActivePolicy       ilb.PolicyConfig  `json:"active_policy"`
	ActiveRevision     int64             `json:"active_revision"`
	ActiveDigest       string            `json:"active_digest"`
	PromotedAt         *time.Time        `json:"promoted_at,omitempty"`
	PreviousPolicy     *ilb.PolicyConfig `json:"previous_policy,omitempty"`
	PreviousRevision   int64             `json:"previous_revision,omitempty"`
	PreviousDigest     string            `json:"previous_digest,omitempty"`
	ShadowPolicy       *ilb.PolicyConfig `json:"shadow_policy,omitempty"`
	ShadowRevision     int64             `json:"shadow_revision,omitempty"`
	ShadowDigest       string            `json:"shadow_digest,omitempty"`
	ShadowStagedAt     *time.Time        `json:"shadow_staged_at,omitempty"`
	ShadowMinObs       int64             `json:"shadow_min_observations,omitempty"`
	ShadowMinWinSec    int64             `json:"shadow_min_observation_window_sec,omitempty"`
	CanaryWeightPct    int               `json:"canary_weight_pct"`
	CanaryStartedAt    *time.Time        `json:"canary_started_at,omitempty"`
	SLOGuardrails      ILBSLOGuardrails  `json:"slo_guardrails"`
	LastRollbackReason string            `json:"last_rollback_reason,omitempty"`
	LastRollbackAt     *time.Time        `json:"last_rollback_at,omitempty"`
	UpdatedAt          time.Time         `json:"updated_at"`
}

type ilbPolicyUpdateNotification struct {
	PolicyRevision int64  `json:"policy_revision"`
	StateRevision  int64  `json:"state_revision"`
	ActiveDigest   string `json:"active_digest"`
	ShadowDigest   string `json:"shadow_digest,omitempty"`
}

func (t *ilbSyncTracker) record(now time.Time, source string) {
	t.mu.Lock()
	t.lastSyncedAt = now
	t.syncSource = source
	t.mu.Unlock()
}

func (t *ilbSyncTracker) snapshot(stateRev int64) ILBSyncStatus {
	t.mu.Lock()
	syncedAt := t.lastSyncedAt
	source := t.syncSource
	t.mu.Unlock()
	out := ILBSyncStatus{
		StateRevision:   stateRev,
		SyncSource:      source,
		PubSubConnected: t.pubsubConnected.Load(),
	}
	if !syncedAt.IsZero() {
		ts := syncedAt
		out.LastSyncedAt = &ts
	}
	return out
}

func (s *ilbPolicyService) hydrateILBStateOnStartup(ctx context.Context) {
	hydrateCtx, cancel := context.WithTimeout(ctx, ilbStartupHydrateTimeout)
	defer cancel()
	if err := s.ReconcileILBPolicy(hydrateCtx); err != nil {
		slog.WarnContext(ctx, "control: startup ILB policy hydration failed; using static fallback", "error", err)
		return
	}
	s.ilbSync.record(s.svc.nowUTC(), "startup")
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
	st := &ilbSchedulerState{
		policyRevision:     doc.PolicyRevision,
		stateRevision:      stateRev,
		active:             activeSched,
		activeRevision:     doc.ActiveRevision,
		activeDigest:       doc.ActiveDigest,
		shadowRevision:     doc.ShadowRevision,
		shadowDigest:       doc.ShadowDigest,
		shadowMinObs:       doc.ShadowMinObs,
		shadowMinWin:       time.Duration(doc.ShadowMinWinSec) * time.Second,
		canaryWeightPct:    doc.CanaryWeightPct,
		sloGuardrails:      doc.SLOGuardrails,
		lastRollbackReason: doc.LastRollbackReason,
	}
	if st.activeDigest == "" {
		st.activeDigest = ilbPolicyDigest(activeSched.Policy())
	}
	if doc.PromotedAt != nil {
		st.promotedAt = *doc.PromotedAt
	}
	if doc.PreviousPolicy != nil {
		prevSched, err := ilb.NewScheduler(*doc.PreviousPolicy)
		if err != nil {
			return nil, fmt.Errorf("control: compile durable previous ILB policy: %w", err)
		}
		st.previous = &prevSched
		st.previousRev = doc.PreviousRevision
		st.previousDigest = doc.PreviousDigest
		if st.previousDigest == "" {
			st.previousDigest = ilbPolicyDigest(prevSched.Policy())
		}
	}
	if doc.ShadowPolicy != nil {
		shadowSched, err := ilb.NewScheduler(*doc.ShadowPolicy)
		if err != nil {
			return nil, fmt.Errorf("control: compile durable shadow ILB policy: %w", err)
		}
		st.shadow = &shadowSched
		if st.shadowDigest == "" {
			st.shadowDigest = ilbPolicyDigest(shadowSched.Policy())
		}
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
	return st, nil
}

func encodeDurableILBState(st *ilbSchedulerState, now time.Time) durableILBPolicyState {
	doc := durableILBPolicyState{
		PolicyRevision:     st.policyRevision,
		ActivePolicy:       st.active.Policy(),
		ActiveRevision:     st.activeRevision,
		ActiveDigest:       st.activeDigest,
		ShadowRevision:     st.shadowRevision,
		ShadowDigest:       st.shadowDigest,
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
			s.publishILBUpdateBestEffort(ctx, next)
			return nil
		}
		if !errors.Is(err, redisstore.ErrAlreadyExists) {
			return translateError(err)
		}
		_, existingRev, loadErr := s.svc.deps.Aux.LoadILBPolicyState(ctx)
		if loadErr != nil {
			return translateError(loadErr)
		}
		next.stateRevision = existingRev
	}
	newStateRev, err := s.svc.deps.Aux.SaveILBPolicyState(ctx, raw, next.stateRevision)
	if err != nil {
		return translateError(err)
	}
	next.stateRevision = newStateRev
	s.publishILBUpdateBestEffort(ctx, next)
	return nil
}

func (s *ilbPolicyService) publishILBUpdateBestEffort(ctx context.Context, st *ilbSchedulerState) {
	payload, err := json.Marshal(ilbPolicyUpdateNotification{
		PolicyRevision: st.policyRevision,
		StateRevision:  st.stateRevision,
		ActiveDigest:   st.activeDigest,
		ShadowDigest:   st.shadowDigest,
	})
	if err != nil {
		return
	}
	pubCtx, cancel := context.WithTimeout(ctx, ilbTelemetryWriteTimeout)
	defer cancel()
	if err := s.svc.deps.Aux.PublishILBPolicyUpdate(pubCtx, string(payload)); err != nil {
		slog.WarnContext(ctx, "control: publish ILB policy update failed (periodic reconcile will converge)", "error", err)
	}
}

// RunILBPolicySync keeps this replica's ILB scheduler synchronized with Valkey
// using Pub/Sub notifications paired with bounded periodic reconciliation.
func (s *ilbPolicyService) RunILBPolicySync(ctx context.Context) {
	_ = s.ReconcileILBPolicy(ctx)
	interval := ilbSyncInterval(s.svc.cfg)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	msgCh, closeSub, err := s.svc.deps.Aux.SubscribeILBPolicyUpdates(ctx)
	if err == nil {
		s.ilbSync.pubsubConnected.Store(true)
		defer func() {
			s.ilbSync.pubsubConnected.Store(false)
			if closeSub != nil {
				_ = closeSub()
			}
		}()
	} else {
		slog.WarnContext(ctx, "control: ILB policy Pub/Sub unavailable; relying on periodic reconciliation", "error", err)
	}

	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-msgCh:
			if !ok {
				s.ilbSync.pubsubConnected.Store(false)
				msgCh = nil
				continue
			}
			s.handleILBPubSubMessage(ctx, msg)
		case <-ticker.C:
			if err := s.ReconcileILBPolicy(ctx); err != nil && ctx.Err() == nil {
				slog.WarnContext(ctx, "control: periodic ILB policy reconciliation failed", "error", err)
			}
		}
	}
}

func (s *ilbPolicyService) handleILBPubSubMessage(ctx context.Context, payload string) {
	var note ilbPolicyUpdateNotification
	if err := json.Unmarshal([]byte(payload), &note); err == nil {
		cur := s.ilbState.Load()
		if cur != nil && note.StateRevision > 0 && cur.stateRevision >= note.StateRevision {
			return
		}
	}
	s.ilbMu.Lock()
	defer s.ilbMu.Unlock()
	if err := s.syncILBStateLocked(ctx, "pubsub"); err != nil && ctx.Err() == nil {
		slog.WarnContext(ctx, "control: ILB policy Pub/Sub sync failed", "error", err)
	}
}
