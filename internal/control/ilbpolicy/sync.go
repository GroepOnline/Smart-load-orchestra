package ilbpolicy

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"strconv"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
)

const (
	defaultPubSubReconnectInitial = 250 * time.Millisecond
	defaultPubSubReconnectMax     = 15 * time.Second
)

// PubSubReconnectBounds normalizes initial and maximum Pub/Sub reconnect delays.
func PubSubReconnectBounds(initial, maxDelay time.Duration) (time.Duration, time.Duration) {
	if initial <= 0 {
		initial = defaultPubSubReconnectInitial
	}
	if maxDelay <= 0 {
		maxDelay = defaultPubSubReconnectMax
	}
	if maxDelay < initial {
		maxDelay = initial
	}
	return initial, maxDelay
}

// DurableState is the Valkey-persisted JSON representation of ILB policy rollout state.
type DurableState struct {
	PolicyRevision     int64               `json:"policy_revision"`
	ActivePolicy       ilb.PolicyConfig    `json:"active_policy"`
	ActiveRevision     int64               `json:"active_revision"`
	ActiveDigest       string              `json:"active_digest"`
	ActiveEpoch        int64               `json:"active_epoch,omitempty"`
	PromotedAt         *time.Time          `json:"promoted_at,omitempty"`
	PreviousPolicy     *ilb.PolicyConfig   `json:"previous_policy,omitempty"`
	PreviousRevision   int64               `json:"previous_revision,omitempty"`
	PreviousDigest     string              `json:"previous_digest,omitempty"`
	PreviousEpoch      int64               `json:"previous_epoch,omitempty"`
	ShadowPolicy       *ilb.PolicyConfig   `json:"shadow_policy,omitempty"`
	ShadowRevision     int64               `json:"shadow_revision,omitempty"`
	ShadowDigest       string              `json:"shadow_digest,omitempty"`
	ShadowEpoch        int64               `json:"shadow_epoch,omitempty"`
	NextEpoch          int64               `json:"next_epoch,omitempty"`
	ShadowStagedAt     *time.Time          `json:"shadow_staged_at,omitempty"`
	ShadowMinObs       int64               `json:"shadow_min_observations,omitempty"`
	ShadowMinWinSec    int64               `json:"shadow_min_observation_window_sec,omitempty"`
	CanaryWeightPct    int                 `json:"canary_weight_pct"`
	CanaryStartedAt    *time.Time          `json:"canary_started_at,omitempty"`
	SLOGuardrails      SLOGuardrails       `json:"slo_guardrails"`
	LastRollbackReason string              `json:"last_rollback_reason,omitempty"`
	LastRollbackAt     *time.Time          `json:"last_rollback_at,omitempty"`
	AutoresearchStatus *AutoresearchStatus `json:"autoresearch_status,omitempty"`
	UpdatedAt          time.Time           `json:"updated_at"`
}

// PolicyUpdateNotification is published on Valkey Pub/Sub after durable state mutations.
type PolicyUpdateNotification struct {
	PolicyRevision int64  `json:"policy_revision"`
	StateRevision  int64  `json:"state_revision"`
	ActiveDigest   string `json:"active_digest"`
	ShadowDigest   string `json:"shadow_digest,omitempty"`
}

// ValidateDurableDigest verifies that supplied matches the canonical digest of pol.
func ValidateDurableDigest(role, supplied string, pol ilb.PolicyConfig) (string, error) {
	computed := Digest(pol)
	if supplied == "" {
		return computed, nil
	}
	if supplied != computed {
		return "", fmt.Errorf("control: durable %s ILB policy digest mismatch: got %q, want %q", role, supplied, computed)
	}
	return computed, nil
}

// CompileOptionalPolicy builds and digest-verifies an optional previous/shadow policy.
func CompileOptionalPolicy(role string, pol *ilb.PolicyConfig, suppliedDigest string) (*ilb.Scheduler, string, error) {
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
	digest, err := ValidateDurableDigest(role, suppliedDigest, sched.Policy())
	if err != nil {
		return nil, "", err
	}
	return &sched, digest, nil
}

// ParsePubSubRevision extracts a state revision from a Pub/Sub payload (integer or JSON).
func ParsePubSubRevision(payload string) int64 {
	if rev, err := strconv.ParseInt(strings.TrimSpace(payload), 10, 64); err == nil && rev > 0 {
		return rev
	}
	var note PolicyUpdateNotification
	if err := json.Unmarshal([]byte(payload), &note); err == nil && note.StateRevision > 0 {
		return note.StateRevision
	}
	return 0
}

// SyncLoopCallbacks wires the control plane's Valkey Pub/Sub and reconcile hooks
// into RunPubSubSyncLoop.
type SyncLoopCallbacks struct {
	Interval       time.Duration
	InitialBackoff time.Duration
	MaxBackoff     time.Duration
	Subscribe      func(context.Context) (<-chan string, func() error, bool)
	OnDisconnect   func()
	OnMessage      func(context.Context, string)
	OnReconnect    func(context.Context)
	OnPeriodicTick func(context.Context)
}

// RunPubSubSyncLoop runs the self-healing Pub/Sub + periodic reconciliation loop
// with bounded exponential backoff and jitter.
func RunPubSubSyncLoop(ctx context.Context, cb SyncLoopCallbacks) {
	ticker := time.NewTicker(cb.Interval)
	defer ticker.Stop()

	stableWindow := min(cb.InitialBackoff*4, cb.MaxBackoff)
	backoff := cb.InitialBackoff
	var (
		msgCh          <-chan string
		closeSub       func() error
		reconnectTimer *time.Timer
		reconnectCh    <-chan time.Time
		stableTimer    *time.Timer
		stableCh       <-chan time.Time
	)
	scheduleReconnect := func() {
		delay := jitteredReconnectDelay(backoff, cb.MaxBackoff)
		backoff = min(backoff*2, cb.MaxBackoff)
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
		if cb.OnDisconnect != nil {
			cb.OnDisconnect()
		}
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
	if msgCh, closeSub, ok = cb.Subscribe(ctx); !ok {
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
			cb.OnMessage(ctx, msg)
		case <-stableCh:
			stableCh = nil
			backoff = cb.InitialBackoff
		case <-reconnectCh:
			reconnectCh = nil
			if msgCh, closeSub, ok = cb.Subscribe(ctx); !ok {
				scheduleReconnect()
				continue
			}
			armStableReset()
			cb.OnReconnect(ctx)
		case <-ticker.C:
			cb.OnPeriodicTick(ctx)
		}
	}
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

func resetOrCreateTimer(t *time.Timer, d time.Duration) *time.Timer {
	if t == nil {
		return time.NewTimer(d)
	}
	stopTimer(t)
	t.Reset(d)
	return t
}
