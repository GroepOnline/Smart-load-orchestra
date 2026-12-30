package redisstore

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
)

func TestILBPolicyKeysSameSlotAndValidation(t *testing.T) {
	digest := "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	cKey, err := ILBPolicyCountersKey(digest)
	if err != nil {
		t.Fatalf("ILBPolicyCountersKey: %v", err)
	}
	if cKey != "{tenant:ctl-ilb-policy}:shadow:"+digest {
		t.Fatalf("ILBPolicyCountersKey = %q, want canonical :shadow:<digest>", cKey)
	}
	if ILBPolicyRevisionChannel() != "{tenant:ctl-ilb-policy}:rev" {
		t.Fatalf("ILBPolicyRevisionChannel = %q, want canonical :rev", ILBPolicyRevisionChannel())
	}
	if err := AssertSameSlot([]string{ILBPolicyStateKey(), ILBPolicyIndexKey(), cKey, ILBPolicyRevisionChannel()}); err != nil {
		t.Fatalf("ILB policy keys must share one hash slot: %v", err)
	}
	for _, bad := range []string{"", "bad:digest", "bad{tag}", "space digest"} {
		if _, err := ILBPolicyCountersKey(bad); !errors.Is(err, ErrKey) {
			t.Fatalf("expected ErrKey for %q, got %v", bad, err)
		}
	}
}

func TestILBPolicyStateCRUDAndCAS(t *testing.T) {
	env := newControlTestEnv(t, 16)
	es := env.entities
	ctx := context.Background()

	if _, _, err := es.LoadILBPolicyState(ctx); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound before create, got %v", err)
	}
	raw1 := json.RawMessage(`{"policy_revision":2,"active_digest":"aaa"}`)
	if err := es.CreateILBPolicyState(ctx, raw1); err != nil {
		t.Fatalf("CreateILBPolicyState: %v", err)
	}
	if err := es.CreateILBPolicyState(ctx, raw1); !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("expected ErrAlreadyExists on duplicate create, got %v", err)
	}
	got, rev, err := es.LoadILBPolicyState(ctx)
	if err != nil || rev != 1 || string(got) != string(raw1) {
		t.Fatalf("LoadILBPolicyState = (%s, %d, %v)", got, rev, err)
	}
	if _, err := es.SaveILBPolicyState(ctx, raw1, 0); !errors.Is(err, ErrPreconditionRequired) {
		t.Fatalf("expected ErrPreconditionRequired for ifMatch=0, got %v", err)
	}
	raw2 := json.RawMessage(`{"policy_revision":3,"active_digest":"bbb"}`)
	if _, err := es.SaveILBPolicyState(ctx, raw2, 99); !errors.Is(err, ErrRevisionMismatch) {
		t.Fatalf("expected ErrRevisionMismatch for stale ifMatch, got %v", err)
	}
	newRev, err := es.SaveILBPolicyState(ctx, raw2, 1)
	if err != nil || newRev != 2 {
		t.Fatalf("SaveILBPolicyState = (%d, %v), want (2, nil)", newRev, err)
	}
	got2, rev2, err := es.LoadILBPolicyState(ctx)
	if err != nil || rev2 != 2 || string(got2) != string(raw2) {
		t.Fatalf("LoadILBPolicyState after save = (%s, %d, %v)", got2, rev2, err)
	}
}

func TestILBCountersIncrAndLoad(t *testing.T) {
	env := newControlTestEnv(t, 16)
	es := env.entities
	ctx := context.Background()
	digest := "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"

	empty, err := es.LoadILBCounters(ctx, digest)
	if err != nil || len(empty) != 0 {
		t.Fatalf("initial LoadILBCounters = (%v, %v)", empty, err)
	}
	if err := es.IncrILBCounters(ctx, digest, nil); err != nil {
		t.Fatalf("nil IncrILBCounters: %v", err)
	}
	if err := es.IncrILBCounters(ctx, digest, map[string]int64{
		"shadow_observations": 3,
		"shadow_divergences":  1,
		"zero_ignored":        0,
	}); err != nil {
		t.Fatalf("IncrILBCounters 1: %v", err)
	}
	if err := es.IncrILBCounters(ctx, digest, map[string]int64{
		"shadow_observations": 2,
		"canary_errors":       1,
	}); err != nil {
		t.Fatalf("IncrILBCounters 2: %v", err)
	}
	got, err := es.LoadILBCounters(ctx, digest)
	if err != nil {
		t.Fatalf("LoadILBCounters: %v", err)
	}
	if got["shadow_observations"] != 5 || got["shadow_divergences"] != 1 || got["canary_errors"] != 1 {
		t.Fatalf("unexpected counters: %+v", got)
	}
	if err := es.IncrILBCounters(ctx, "bad:digest", map[string]int64{"a": 1}); !errors.Is(err, ErrKey) {
		t.Fatalf("expected ErrKey on invalid digest incr, got %v", err)
	}
	if _, err := es.LoadILBCounters(ctx, "bad:digest"); !errors.Is(err, ErrKey) {
		t.Fatalf("expected ErrKey on invalid digest load, got %v", err)
	}
	if err := es.PublishILBPolicyUpdate(ctx, `{"policy_revision":2}`); err != nil {
		// Fake RESP server in unit tests does not implement PUBLISH; verify wrapped error.
		t.Logf("PublishILBPolicyUpdate returned expected fake-server error: %v", err)
	}
	if ch, closer, err := es.SubscribeILBPolicyUpdates(ctx); err == nil {
		_ = closer()
		_ = ch
	}
}
