package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"strconv"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

const (
	defaultILBPubSubReconnectInitial = 250 * time.Millisecond
	defaultILBPubSubReconnectMax     = 15 * time.Second
)

type durableILBPolicyState struct {
	PolicyRevision     int64             `json:"policy_revision"`
	ActivePolicy       ilb.PolicyConfig  `json:"active_policy"`
	ActiveRevision     int64             `json:"active_revision"`
	ActiveDigest       string            `json:"active_digest"`
	ActiveEpoch        int64             `json:"active_epoch,omitempty"`
	PromotedAt         *time.Time        `json:"promoted_at,omitempty"`
	PreviousPolicy     *ilb.PolicyConfig `json:"previous_policy,omitempty"`
	PreviousRevision   int64             `json:"previous_revision,omitempty"`
	PreviousDigest     string            `json:"previous_digest,omitempty"`
	PreviousEpoch      int64             `json:"previous_epoch,omitempty"`
	ShadowPolicy       *ilb.PolicyConfig `json:"shadow_policy,omitempty"`
	ShadowRevision     int64             `json:"shadow_revision,omitempty"`
	ShadowDigest       string            `json:"shadow_digest,omitempty"`
	ShadowEpoch        int64             `json:"shadow_epoch,omitempty"`
	NextEpoch          int64             `json:"next_epoch,omitempty"`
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

func validateDurableILBDigest(role, supplied string, pol ilb.PolicyConfig) (string, error) {
	computed := ilbPolicyDigest(pol)
	if supplied == "" {
		return computed, nil
	}
	if supplied != computed {
		return "", fmt.Errorf("control: durable %s ILB policy digest mismatch: got %q, want %q", role, supplied, computed)
	}
	return computed, nil
}

func compileOptionalDurableILBPolicy(role string, pol *ilb.PolicyConfig, suppliedDigest string) (*ilb.Scheduler, string, error) {
	if pol == nil {
		if suppliedDigest != "" {
			return nil, "", fmt.Errorf("control: durable %s ILB digest %q present without %s policy", role, suppliedDigest, role)
		}
		return nil, "", nil
	}
	sched, err := ilb.NewScheduler(*pol)
	if err != nil {
		return nil, "", fmt.Errorf("control: compile durable %s ILB policy: %w", role, err)
	}
	digest, err := validateDurableILBDigest(role, suppliedDigest, sched.Policy())
	if err != nil {
		return nil, "", err
	}
	return &sched, digest, nil
}

func compileDurableILBState(doc durableILBPolicyState, stateRev int64) (*ilbSchedulerState, error) {
	activeSched, err := ilb.NewScheduler(doc.ActivePolicy)
	if err != nil {
		return nil, fmt.Errorf("control: compile durable active ILB policy: %w", err)
	}
	activeDigest, err := validateDurableILBDigest("active", doc.ActiveDigest, activeSched.Policy())
	if err != nil {
		return nil, err
	}
	prevSched, prevDigest, err := compileOptionalDurableILBPolicy("previous", doc.PreviousPolicy, doc.PreviousDigest)
	if err != nil {
		return nil, err
	}
	shadowSched, shadowDigest, err := compileOptionalDurableILBPolicy("shadow", doc.ShadowPolicy, doc.ShadowDigest)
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
	s.publishILBUpdateBestEffort(ctx, next)
	return nil
}

func (s *ilbPolicyService) publishILBUpdateBestEffort(ctx context.Context, st *ilbSchedulerState) {
	if st.stateRevision < 1 {
		return
	}
	pubCtx, cancel := context.WithTimeout(ctx, ilbTelemetryWriteTimeout)
	defer cancel()
	if err := s.svc.deps.Aux.PublishILBPolicyUpdate(pubCtx, strconv.FormatInt(st.stateRevision, 10)); err != nil {
		slog.WarnContext(ctx, "control: publish ILB policy update failed (periodic reconcile will converge)", "error", err)
	}
}

func ilbPubSubReconnectBounds(cfg Config) (time.Duration, time.Duration) {
	initial := cfg.ILBPubSubReconnectInitial
	if initial <= 0 {
		initial = defaultILBPubSubReconnectInitial
	}
	maxDelay := cfg.ILBPubSubReconnectMax
	if maxDelay <= 0 {
		maxDelay = defaultILBPubSubReconnectMax
	}
	if maxDelay < initial {
		maxDelay = initial
	}
	return initial, maxDelay
}

func jitteredReconnectDelay(base, maxDelay time.Duration) time.Duration {
	if base <= 0 {
		return time.Millisecond
	}
	quarter := max(base/4, time.Duration(1))
	jitter := time.Duration(rand.Int64N(int64(quarter))) //nolint:gosec // non-cryptographic reconnect backoff jitter
	return min(base+jitter, maxDelay)
}

func stopTimer(t *time.Timer) {
	if t == nil {
		return
	}
	if !t.Stop() {
		select {
		case <-t.C:
		default:
		}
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
// reconciliation. Disconnects trigger bounded exponential backoff with jitter
// and an immediate ReconcileILBPolicy on every reconnect.
func (s *ilbPolicyService) RunILBPolicySync(ctx context.Context) {
	_ = s.ReconcileILBPolicy(ctx)
	interval := ilbSyncInterval(s.svc.cfg)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	initialBackoff, maxBackoff := ilbPubSubReconnectBounds(s.svc.cfg)
	stableWindow := min(initialBackoff*4, maxBackoff)
	backoff := initialBackoff
	var (
		msgCh          <-chan string
		closeSub       func() error
		reconnectTimer *time.Timer
		reconnectCh    <-chan time.Time
		stableTimer    *time.Timer
		stableCh       <-chan time.Time
	)
	scheduleReconnect := func() {
		delay := jitteredReconnectDelay(backoff, maxBackoff)
		backoff = min(backoff*2, maxBackoff)
		reconnectTimer = resetOrCreateTimer(reconnectTimer, delay)
		reconnectCh = reconnectTimer.C
	}
	armStableReset := func() {
		stableTimer = resetOrCreateTimer(stableTimer, stableWindow)
		stableCh = stableTimer.C
	}
	cleanupSub := func() {
		stopTimer(stableTimer)
		stableCh = nil
		s.ilbSync.pubsubConnected.Store(false)
		if closeSub != nil {
			_ = closeSub()
			closeSub = nil
		}
		msgCh = nil
	}
	defer func() {
		stopTimer(reconnectTimer)
		cleanupSub()
	}()

	var ok bool
	if msgCh, closeSub, ok = subscribeILBPubSub(ctx, s); !ok {
		scheduleReconnect()
	}

	for {
		select {
		case <-ctx.Done():
			return
		case msg, open := <-msgCh:
			if !open {
				cleanupSub()
				scheduleReconnect()
				continue
			}
			handleILBPubSubMessage(ctx, s, msg)
		case <-stableCh:
			stableCh = nil
			backoff = initialBackoff
		case <-reconnectCh:
			reconnectCh = nil
			if msgCh, closeSub, ok = subscribeILBPubSub(ctx, s); !ok {
				scheduleReconnect()
				continue
			}
			armStableReset()
			s.reconcileILBPolicyOrWarn(ctx, "control: post-reconnect ILB policy reconciliation failed")
		case <-ticker.C:
			s.reconcileILBPolicyOrWarn(ctx, "control: periodic ILB policy reconciliation failed")
		}
	}
}

func handleILBPubSubMessage(ctx context.Context, s *ilbPolicyService, payload string) {
	var notifiedRev int64
	if rev, err := strconv.ParseInt(strings.TrimSpace(payload), 10, 64); err == nil && rev > 0 {
		notifiedRev = rev
	} else {
		var note ilbPolicyUpdateNotification
		if err := json.Unmarshal([]byte(payload), &note); err == nil && note.StateRevision > 0 {
			notifiedRev = note.StateRevision
		}
	}
	if notifiedRev > 0 {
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

func resetOrCreateTimer(t *time.Timer, d time.Duration) *time.Timer {
	if t == nil {
		return time.NewTimer(d)
	}
	stopTimer(t)
	t.Reset(d)
	return t
}

func (s *ilbPolicyService) reconcileILBPolicyOrWarn(ctx context.Context, msg string) {
	if err := s.ReconcileILBPolicy(ctx); err != nil && ctx.Err() == nil {
		slog.WarnContext(ctx, msg, "error", err)
	}
}
