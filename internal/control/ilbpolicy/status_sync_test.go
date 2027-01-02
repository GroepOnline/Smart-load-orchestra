package ilbpolicy

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
)

func TestCloneAutoresearchStatus(t *testing.T) {
	if got := CloneAutoresearchStatus(nil); got != nil {
		t.Fatalf("CloneAutoresearchStatus(nil) = %+v, want nil", got)
	}
	ts := time.Date(2027, 1, 2, 3, 4, 5, 0, time.UTC)
	orig := &AutoresearchStatus{
		LastRunAt:       &ts,
		TriggerSource:   AutoresearchTriggerManual,
		Outcome:         AutoresearchOutcomeStaged,
		ExportedRecords: 42,
		ShadowDigest:    "abc123",
	}
	cp := CloneAutoresearchStatus(orig)
	if cp == nil || cp == orig || cp.LastRunAt == orig.LastRunAt {
		t.Fatalf("expected deep copy with distinct pointers, got %+v", cp)
	}
	mutated := ts.Add(time.Hour)
	*cp.LastRunAt = mutated
	if !orig.LastRunAt.Equal(ts) {
		t.Fatalf("mutating clone timestamp mutated original: %v", orig.LastRunAt)
	}
}

func TestSanitizeAutoresearchError(t *testing.T) {
	if got := SanitizeAutoresearchError(nil); got != "" {
		t.Fatalf("SanitizeAutoresearchError(nil) = %q, want empty", got)
	}
	errRaw := errors.New("upstream 401\nAuthorization: Bearer secret-tok\tDPoP eyJ.abc.def\x00\x7f trailing")
	got := SanitizeAutoresearchError(errRaw)
	if strings.Contains(got, "secret-tok") || strings.Contains(got, "eyJ.abc.def") {
		t.Fatalf("SanitizeAutoresearchError leaked credentials: %q", got)
	}
	if strings.ContainsAny(got, "\r\n\t\x00\x7f") {
		t.Fatalf("SanitizeAutoresearchError kept control chars: %q", got)
	}
	if !strings.Contains(got, "[REDACTED]") {
		t.Fatalf("expected [REDACTED] marker in %q", got)
	}

	errLong := errors.New(strings.Repeat("x", maxAutoresearchErrorLen+100))
	if trunc := SanitizeAutoresearchError(errLong); len(trunc) != maxAutoresearchErrorLen {
		t.Fatalf("len(truncated) = %d, want %d", len(trunc), maxAutoresearchErrorLen)
	}
}

func TestBuildAutoresearchStatusAndResponse(t *testing.T) {
	now := time.Date(2027, 1, 2, 4, 5, 6, 0, time.FixedZone("CET", 3600))
	res := AutoresearchPassResult{
		ExportedRecords: 100,
		IterationsRun:   5,
		KeptCount:       2,
		BaselineScore:   1.5,
		BestScore:       1.2,
		Staged:          true,
		ShadowDigest:    "sha-shadow",
		CandidateDigest: "sha-cand",
	}

	failed := BuildAutoresearchStatus(now, AutoresearchTriggerScheduled, res, errors.New("Bearer tok-123"), false)
	if failed.Outcome != AutoresearchOutcomeFailed || strings.Contains(failed.Error, "tok-123") {
		t.Fatalf("unexpected failed status: %+v", failed)
	}

	dry := BuildAutoresearchStatus(now, AutoresearchTriggerManual, res, nil, true)
	if dry.Outcome != AutoresearchOutcomeDryRun || !dry.LastRunAt.Equal(now.UTC()) {
		t.Fatalf("unexpected dry_run status: %+v", dry)
	}

	staged := BuildAutoresearchStatus(now, AutoresearchTriggerManual, res, nil, false)
	if staged.Outcome != AutoresearchOutcomeStaged {
		t.Fatalf("unexpected staged status: %+v", staged)
	}

	skippedRes := AutoresearchPassResult{SkippedReason: "insufficient events"}
	skipped := BuildAutoresearchStatus(now, AutoresearchTriggerScheduled, skippedRes, nil, false)
	if skipped.Outcome != AutoresearchOutcomeSkipped || skipped.SkippedReason != "insufficient events" {
		t.Fatalf("unexpected skipped status: %+v", skipped)
	}

	resp := BuildRunAutoresearchResponse(now.UTC(), staged, res, false, 7)
	if resp.Outcome != AutoresearchOutcomeStaged || resp.PolicyRevision != 7 || resp.KeptCount != 2 {
		t.Fatalf("unexpected response: %+v", resp)
	}
	if resp.ScoreDelta != res.BestScore-res.BaselineScore {
		t.Fatalf("ScoreDelta = %v, want %v", resp.ScoreDelta, res.BestScore-res.BaselineScore)
	}
}

func TestPubSubReconnectBoundsAndRevisionParsing(t *testing.T) {
	initD, maxD := PubSubReconnectBounds(0, 0)
	if initD != defaultPubSubReconnectInitial || maxD != defaultPubSubReconnectMax {
		t.Fatalf("defaults = (%v, %v), want (%v, %v)", initD, maxD, defaultPubSubReconnectInitial, defaultPubSubReconnectMax)
	}
	initD, maxD = PubSubReconnectBounds(5*time.Second, 2*time.Second)
	if initD != 5*time.Second || maxD != 5*time.Second {
		t.Fatalf("clamped = (%v, %v), want (5s, 5s)", initD, maxD)
	}

	if got := ParsePubSubRevision(" 42 "); got != 42 {
		t.Fatalf("ParsePubSubRevision int = %d, want 42", got)
	}
	if got := ParsePubSubRevision(`{"state_revision":9}`); got != 9 {
		t.Fatalf("ParsePubSubRevision json = %d, want 9", got)
	}
	if got := ParsePubSubRevision("not-a-rev"); got != 0 {
		t.Fatalf("ParsePubSubRevision invalid = %d, want 0", got)
	}
}

func TestValidateDurableDigestAndCompileOptionalPolicy(t *testing.T) {
	pol := testPolicy()
	wantDigest := Digest(pol)

	if got, err := ValidateDurableDigest("active", "", pol); err != nil || got != wantDigest {
		t.Fatalf("ValidateDurableDigest empty = (%q, %v), want (%q, nil)", got, err, wantDigest)
	}
	if got, err := ValidateDurableDigest("active", wantDigest, pol); err != nil || got != wantDigest {
		t.Fatalf("ValidateDurableDigest match = (%q, %v), want (%q, nil)", got, err, wantDigest)
	}
	if _, err := ValidateDurableDigest("active", "bad-digest", pol); err == nil {
		t.Fatal("expected mismatch error for bad digest")
	}

	if sched, dig, err := CompileOptionalPolicy("shadow", nil, ""); err != nil || sched != nil || dig != "" {
		t.Fatalf("CompileOptionalPolicy nil = (%v, %q, %v), want (nil, '', nil)", sched, dig, err)
	}
	if _, _, err := CompileOptionalPolicy("shadow", nil, "orphan"); err == nil {
		t.Fatal("expected error for orphan digest without policy")
	}
	badPol := ilb.PolicyConfig{}
	if _, _, err := CompileOptionalPolicy("shadow", &badPol, ""); err == nil {
		t.Fatal("expected compile error for invalid policy")
	}
	if _, _, err := CompileOptionalPolicy("shadow", &pol, "wrong"); err == nil {
		t.Fatal("expected digest mismatch error for valid policy with wrong digest")
	}
	if sched, dig, err := CompileOptionalPolicy("shadow", &pol, wantDigest); err != nil || sched == nil || dig != wantDigest {
		t.Fatalf("CompileOptionalPolicy valid = (%v, %q, %v), want non-nil and %q", sched, dig, err, wantDigest)
	}
}

func TestRunPubSubSyncLoopLifecycle(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var (
		attempts     atomic.Int32
		disconnected atomic.Int32
		reconnected  atomic.Int32
		messages     atomic.Int32
		ticks        atomic.Int32
		closed       atomic.Int32
	)
	doneCh := make(chan struct{})

	go func() {
		defer close(doneCh)
		RunPubSubSyncLoop(ctx, SyncLoopCallbacks{
			Interval:       5 * time.Millisecond,
			InitialBackoff: 2 * time.Millisecond,
			MaxBackoff:     8 * time.Millisecond,
			Subscribe: func(context.Context) (<-chan string, func() error, bool) {
				n := attempts.Add(1)
				if n == 1 {
					return nil, nil, false
				}
				ch := make(chan string, 1)
				ch <- "12"
				if n == 2 {
					close(ch)
				}
				return ch, func() error {
					closed.Add(1)
					return nil
				}, true
			},
			OnDisconnect: func() { disconnected.Add(1) },
			OnMessage: func(context.Context, string) {
				messages.Add(1)
			},
			OnReconnect: func(context.Context) {
				reconnected.Add(1)
			},
			OnPeriodicTick: func(context.Context) {
				if ticks.Add(1) >= 2 && reconnected.Load() >= 2 && messages.Load() >= 2 {
					cancel()
				}
			},
		})
	}()

	select {
	case <-doneCh:
	case <-time.After(3 * time.Second):
		cancel()
		t.Fatal("RunPubSubSyncLoop did not exit after cancel")
	}
	if reconnected.Load() < 2 || messages.Load() < 2 || disconnected.Load() < 1 || closed.Load() < 1 {
		t.Fatalf("unexpected counts: attempts=%d reconnected=%d messages=%d disconnected=%d closed=%d ticks=%d",
			attempts.Load(), reconnected.Load(), messages.Load(), disconnected.Load(), closed.Load(), ticks.Load())
	}
	if d := jitteredReconnectDelay(0, time.Second); d != time.Millisecond {
		t.Fatalf("jitteredReconnectDelay(0) = %v, want 1ms", d)
	}
	stopTimer(nil)
}
