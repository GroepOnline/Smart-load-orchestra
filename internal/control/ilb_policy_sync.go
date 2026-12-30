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

const (
	defaultILBPolicySyncInterval = 5 * time.Second
	ilbHydrateTimeout            = 500 * time.Millisecond
	shadowCounterWriteTimeout    = 250 * time.Millisecond
)

type durableILBPolicyState struct {
	PolicyRevision        int64             `json:"policy_revision"`
	ActiveRevision        int64             `json:"active_revision"`
	ActiveDigest          string            `json:"active_digest"`
	ActivePolicy          ilb.PolicyConfig  `json:"active_policy"`
	PreviousRevision      int64             `json:"previous_revision,omitempty"`
	PreviousDigest        string            `json:"previous_digest,omitempty"`
	PreviousPolicy        *ilb.PolicyConfig `json:"previous_policy,omitempty"`
	ShadowRevision        int64             `json:"shadow_revision,omitempty"`
	ShadowDigest          string            `json:"shadow_digest,omitempty"`
	ShadowPolicy          *ilb.PolicyConfig `json:"shadow_policy,omitempty"`
	ShadowStagedAt        *time.Time        `json:"shadow_staged_at,omitempty"`
	ShadowMinObservations int64             `json:"shadow_min_observations,omitempty"`
	ShadowMinWindowSec    int64             `json:"shadow_min_window_sec,omitempty"`
}

func encodeDurableILBState(st *ilbSchedulerState) (json.RawMessage, error) {
	doc := durableILBPolicyState{
		PolicyRevision: st.syncedRevision,
		ActiveRevision: st.activeRevision,
		ActiveDigest:   st.activeDigest,
		ActivePolicy:   st.active.Policy(),
	}
	if st.previous != nil {
		prev := st.previous.Policy()
		doc.PreviousRevision = st.previousRev
		doc.PreviousDigest = st.previousDigest
		doc.PreviousPolicy = &prev
	}
	if st.shadow != nil {
		sh := st.shadow.Policy()
		doc.ShadowRevision = st.shadowRevision
		doc.ShadowDigest = st.shadowDigest
		doc.ShadowPolicy = &sh
		if !st.shadowStagedAt.IsZero() {
			staged := st.shadowStagedAt.UTC()
			doc.ShadowStagedAt = &staged
		}
		doc.ShadowMinObservations = st.shadowMinObs
		doc.ShadowMinWindowSec = int64(st.shadowMinWin / time.Second)
	}
	raw, err := json.Marshal(doc)
	if err != nil {
		return nil, fmt.Errorf("control: encode durable ILB policy state: %w", err)
	}
	return raw, nil
}

func decodeDurableILBState(raw json.RawMessage, docRev int64) (*ilbSchedulerState, error) {
	var doc durableILBPolicyState
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, fmt.Errorf("control: decode durable ILB policy state: %w", err)
	}
	activeSched, err := ilb.NewScheduler(doc.ActivePolicy)
	if err != nil {
		return nil, fmt.Errorf("control: hydrate active ILB scheduler: %w", err)
	}
	activeDigest := doc.ActiveDigest
	if activeDigest == "" {
		activeDigest = ilbPolicyDigest(activeSched.Policy())
	}
	st := &ilbSchedulerState{
		active:         activeSched,
		activeRevision: doc.ActiveRevision,
		activeDigest:   activeDigest,
		docRev:         docRev,
		syncedRevision: doc.PolicyRevision,
	}
	if doc.PreviousPolicy != nil {
		prevSched, err := ilb.NewScheduler(*doc.PreviousPolicy)
		if err != nil {
			return nil, fmt.Errorf("control: hydrate previous ILB scheduler: %w", err)
		}
		prevDigest := doc.PreviousDigest
		if prevDigest == "" {
			prevDigest = ilbPolicyDigest(prevSched.Policy())
		}
		st.previous = &prevSched
		st.previousRev = doc.PreviousRevision
		st.previousDigest = prevDigest
	}
	if doc.ShadowPolicy != nil {
		shadowSched, err := ilb.NewScheduler(*doc.ShadowPolicy)
		if err != nil {
			return nil, fmt.Errorf("control: hydrate shadow ILB scheduler: %w", err)
		}
		shadowDigest := doc.ShadowDigest
		if shadowDigest == "" {
			shadowDigest = ilbPolicyDigest(shadowSched.Policy())
		}
		st.shadow = &shadowSched
		st.shadowRevision = doc.ShadowRevision
		st.shadowDigest = shadowDigest
		if doc.ShadowStagedAt != nil {
			st.shadowStagedAt = doc.ShadowStagedAt.UTC()
		}
		st.shadowMinObs = doc.ShadowMinObservations
		st.shadowMinWin = time.Duration(doc.ShadowMinWindowSec) * time.Second
	}
	return st, nil
}

func (s *ilbPolicyService) setLastSyncedAt(t time.Time) {
	if t.IsZero() {
		return
	}
	s.lastSyncedNano.Store(t.UTC().UnixNano())
}

func (s *ilbPolicyService) lastSyncedAt() *time.Time {
	ns := s.lastSyncedNano.Load()
	if ns == 0 {
		return nil
	}
	t := time.Unix(0, ns).UTC()
	return &t
}

func (s *ilbPolicyService) hydrateILBPolicy(ctx context.Context, fallback ilb.Scheduler) error {
	hydrateCtx, cancel := context.WithTimeout(ctx, ilbHydrateTimeout)
	defer cancel()

	raw, docRev, err := s.svc.deps.Aux.LoadILBPolicyState(hydrateCtx)
	if err == nil {
		st, decErr := decodeDurableILBState(raw, docRev)
		if decErr != nil {
			return decErr
		}
		s.ilbState.Store(st)
		s.setLastSyncedAt(s.svc.nowUTC())
		return nil
	}
	fallbackState := &ilbSchedulerState{
		active:       fallback,
		activeDigest: ilbPolicyDigest(fallback.Policy()),
	}
	if !errors.Is(err, redisstore.ErrNotFound) {
		slog.WarnContext(ctx, "control: initial ILB policy hydration deferred until store is reachable", "error", err)
		s.ilbState.Store(fallbackState)
		return nil
	}
	seed := &ilbSchedulerState{
		active:       fallback,
		activeDigest: ilbPolicyDigest(fallback.Policy()),
		docRev:       1,
	}
	seedRaw, err := encodeDurableILBState(seed)
	if err != nil {
		return err
	}
	if err := s.svc.deps.Aux.CreateILBPolicyState(hydrateCtx, seedRaw); err != nil {
		if errors.Is(err, redisstore.ErrAlreadyExists) {
			raw, docRev, loadErr := s.svc.deps.Aux.LoadILBPolicyState(hydrateCtx)
			if loadErr != nil {
				slog.WarnContext(ctx, "control: reload seeded ILB policy deferred until store is reachable", "error", loadErr)
				s.ilbState.Store(fallbackState)
				return nil
			}
			st, decErr := decodeDurableILBState(raw, docRev)
			if decErr != nil {
				return decErr
			}
			s.ilbState.Store(st)
			s.setLastSyncedAt(s.svc.nowUTC())
			return nil
		}
		slog.WarnContext(ctx, "control: seed ILB policy state deferred until store is reachable", "error", err)
		s.ilbState.Store(fallbackState)
		return nil
	}
	s.ilbState.Store(seed)
	s.setLastSyncedAt(s.svc.nowUTC())
	return nil
}

// SyncILBPolicy reloads the durable ILB policy state from Valkey if it has
// changed relative to this replica's in-memory scheduler state.
func (s *ilbPolicyService) SyncILBPolicy(ctx context.Context) error {
	s.ilbMu.Lock()
	defer s.ilbMu.Unlock()
	return s.syncILBPolicyLocked(ctx)
}

func (s *ilbPolicyService) syncILBPolicyLocked(ctx context.Context) error {
	raw, docRev, err := s.svc.deps.Aux.LoadILBPolicyState(ctx)
	if errors.Is(err, redisstore.ErrNotFound) {
		s.setLastSyncedAt(s.svc.nowUTC())
		return nil
	}
	if err != nil {
		return translateError(err)
	}
	cur := s.ilbState.Load()
	if cur != nil && cur.docRev == docRev {
		s.setLastSyncedAt(s.svc.nowUTC())
		return nil
	}
	next, err := decodeDurableILBState(raw, docRev)
	if err != nil {
		return err
	}
	s.ilbState.Store(next)
	s.setLastSyncedAt(s.svc.nowUTC())
	return nil
}

func (s *ilbPolicyService) persistILBStateLocked(ctx context.Context, next *ilbSchedulerState) error {
	raw, err := encodeDurableILBState(next)
	if err != nil {
		return err
	}
	if next.docRev < 1 {
		if err := s.svc.deps.Aux.CreateILBPolicyState(ctx, raw); err != nil {
			if !errors.Is(err, redisstore.ErrAlreadyExists) {
				return translateError(err)
			}
			_, curDocRev, loadErr := s.svc.deps.Aux.LoadILBPolicyState(ctx)
			if loadErr != nil {
				return translateError(loadErr)
			}
			newDocRev, saveErr := s.svc.deps.Aux.SaveILBPolicyState(ctx, raw, curDocRev)
			if saveErr != nil {
				return translateError(saveErr)
			}
			next.docRev = newDocRev
			return nil
		}
		next.docRev = 1
		return nil
	}
	newDocRev, err := s.svc.deps.Aux.SaveILBPolicyState(ctx, raw, next.docRev)
	if err != nil {
		return translateError(err)
	}
	next.docRev = newDocRev
	return nil
}

func (s *ilbPolicyService) publishILBRevisionBestEffort(ctx context.Context, rev int64) {
	if rev < 1 {
		return
	}
	if err := s.svc.deps.Aux.PublishILBPolicyRevision(ctx, rev); err != nil {
		slog.WarnContext(ctx, "control: publish ILB policy revision failed (peers will reconcile periodically)", "revision", rev, "error", err)
	}
}

func (s *ilbPolicyService) recordShadowCountersBestEffort(ctx context.Context, shadowDigest string, delta redisstore.ILBShadowCounterDelta) {
	if shadowDigest == "" {
		return
	}
	writeCtx, cancel := context.WithTimeout(ctx, shadowCounterWriteTimeout)
	defer cancel()
	if err := s.svc.deps.Aux.IncrILBShadowCounters(writeCtx, shadowDigest, delta); err != nil {
		slog.WarnContext(ctx, "control: increment Valkey ILB shadow counters failed (isolated from live placement)", "shadow_digest", shadowDigest, "error", err)
	}
}

func (s *ilbPolicyService) loadShadowCounters(ctx context.Context, shadowDigest string) (redisstore.ILBShadowCounters, error) {
	if shadowDigest == "" {
		return redisstore.ILBShadowCounters{}, nil
	}
	counters, err := s.svc.deps.Aux.LoadILBShadowCounters(ctx, shadowDigest)
	if err != nil {
		return redisstore.ILBShadowCounters{}, translateError(err)
	}
	return counters, nil
}

// RunILBPolicySync keeps this replica's ILB scheduler state synchronized with
// Valkey via Pub/Sub revision notifications backed by a periodic reconciliation
// check in case a Pub/Sub message is missed or the subscription reconnects.
func (s *ilbPolicyService) RunILBPolicySync(ctx context.Context, pollInterval time.Duration) {
	if pollInterval < time.Millisecond {
		pollInterval = defaultILBPolicySyncInterval
	}
	s.syncILBPolicyLogged(ctx, "control: initial ILB policy sync failed")
	revCh, closeSub := s.openILBRevisionSub(ctx)
	defer func() {
		closeILBRevisionSub(closeSub)
	}()

	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case rev, ok := <-revCh:
			if !ok {
				closeILBRevisionSub(closeSub)
				closeSub = nil
				revCh = nil
				continue
			}
			s.handleILBRevisionEvent(ctx, rev)
		case <-ticker.C:
			if revCh == nil {
				revCh, closeSub = s.openILBRevisionSub(ctx)
			}
			s.syncILBPolicyLogged(ctx, "control: periodic ILB policy sync failed")
		}
	}
}

func closeILBRevisionSub(closeSub func() error) {
	if closeSub != nil {
		_ = closeSub()
	}
}

func (s *ilbPolicyService) syncILBPolicyLogged(ctx context.Context, msg string, args ...any) {
	if err := s.SyncILBPolicy(ctx); err != nil && ctx.Err() == nil {
		logArgs := append([]any{"error", err}, args...)
		slog.WarnContext(ctx, msg, logArgs...)
	}
}

func (s *ilbPolicyService) handleILBRevisionEvent(ctx context.Context, rev int64) {
	cur := s.ilbState.Load()
	if cur == nil || rev > cur.syncedRevision {
		s.syncILBPolicyLogged(ctx, "control: Pub/Sub-triggered ILB policy sync failed", "revision", rev)
	}
}

func (s *ilbPolicyService) openILBRevisionSub(ctx context.Context) (<-chan int64, func() error) {
	revCh, closeSub, err := s.svc.deps.Aux.SubscribeILBPolicyRevisions(ctx)
	if err != nil {
		if ctx.Err() == nil {
			slog.WarnContext(ctx, "control: ILB policy Pub/Sub unavailable; relying on periodic revision sync", "error", err)
		}
		return nil, nil
	}
	return revCh, closeSub
}
