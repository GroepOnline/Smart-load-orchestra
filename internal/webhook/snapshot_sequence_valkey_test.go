package webhook

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type fakeSequencePin struct {
	mu      sync.Mutex
	values  map[string]int64
	lastPin redisstore.Pin
	err     error
}

func newFakeSequencePin() *fakeSequencePin {
	return &fakeSequencePin{values: make(map[string]int64)}
}

func (f *fakeSequencePin) Run(_ context.Context, script *redisstore.Script, keys []string, args []any, pin redisstore.Pin) (any, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastPin = pin
	if f.err != nil {
		return nil, f.err
	}
	if script == nil || script.Name != "snapshot_sequence_next" || len(keys) != 1 || len(args) != 1 {
		return nil, errors.New("unexpected script invocation")
	}
	nowMs, ok := args[0].(int64)
	if !ok || nowMs < 1 {
		return nil, errors.New("ERR_BAD_INPUT")
	}
	last := f.values[keys[0]]
	next := nowMs
	if next <= last {
		next = last + 1
	}
	f.values[keys[0]] = next
	return next, nil
}

func (f *fakeSequencePin) RangeByScore(_ context.Context, _ string, _ int64, _ int) ([]string, error) {
	return nil, nil
}

func TestSnapshotSequenceKeyValidation(t *testing.T) {
	key, err := SnapshotSequenceKey("orchestra", "cluster-eu")
	if err != nil {
		t.Fatalf("SnapshotSequenceKey: %v", err)
	}
	if key != "{tenant:snapshot}:seq:orchestra:cluster-eu" {
		t.Fatalf("key = %q", key)
	}
	for _, tc := range [][2]string{
		{"", "scope"},
		{"provider", ""},
		{"bad{tag}", "scope"},
		{"provider", "bad*scope"},
		{"provider", "bad scope"},
		{"provider", "bad\nscope"},
	} {
		if _, err := SnapshotSequenceKey(tc[0], tc[1]); err == nil {
			t.Fatalf("expected error for (%q, %q)", tc[0], tc[1])
		}
	}
}

func TestValkeySequenceAllocatorMonotonicAcrossFailoverAndClockSkew(t *testing.T) {
	pin := newFakeSequencePin()
	writePin := redisstore.Pin{Local: 1, Replicas: 1, Timeout: 500 * time.Millisecond}

	if _, err := NewValkeySequenceAllocator(nil, writePin); err == nil {
		t.Fatal("expected error for nil pin")
	}
	if _, err := NewValkeySequenceAllocator(pin, redisstore.Pin{Local: 2, Timeout: time.Second}); err == nil {
		t.Fatal("expected error for invalid writePin")
	}

	allocA, err := NewValkeySequenceAllocator(pin, writePin)
	if err != nil {
		t.Fatal(err)
	}
	allocB, err := NewValkeySequenceAllocator(pin, writePin)
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	t1 := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	seq1, err := allocA.NextSequence(ctx, "orchestra", "eu-west", t1)
	if err != nil {
		t.Fatalf("allocA first: %v", err)
	}
	if seq1 != t1.UnixMilli() {
		t.Fatalf("seq1 = %d; want %d", seq1, t1.UnixMilli())
	}
	if pin.lastPin != writePin {
		t.Fatalf("writePin not honored: got %+v want %+v", pin.lastPin, writePin)
	}

	// Replica B takes over with a wall clock lagging 5 minutes behind Replica A.
	laggingTime := t1.Add(-5 * time.Minute)
	seq2, err := allocB.NextSequence(ctx, "orchestra", "eu-west", laggingTime)
	if err != nil {
		t.Fatalf("allocB failover: %v", err)
	}
	if seq2 != seq1+1 {
		t.Fatalf("seq2 = %d; want %d (strictly > seq1 despite lagging clock)", seq2, seq1+1)
	}

	// Independent scope_key starts at its own wall clock.
	seqOther, err := allocB.NextSequence(ctx, "orchestra", "us-east", laggingTime)
	if err != nil {
		t.Fatalf("allocB other scope: %v", err)
	}
	if seqOther != laggingTime.UnixMilli() {
		t.Fatalf("other scope seq = %d; want %d", seqOther, laggingTime.UnixMilli())
	}
}

func TestSnapshotEmitterUsesValkeySequenceAllocatorAcrossReplicas(t *testing.T) {
	pin := newFakeSequencePin()
	writePin := redisstore.Pin{Local: 1, Replicas: 0, Timeout: time.Second}
	allocA, err := NewValkeySequenceAllocator(pin, writePin)
	if err != nil {
		t.Fatal(err)
	}
	allocB, err := NewValkeySequenceAllocator(pin, writePin)
	if err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var received []int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var env SnapshotEnvelope
		if err := json.Unmarshal(body, &env); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		mu.Lock()
		received = append(received, env.SequenceID)
		mu.Unlock()
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()

	secret := testSigningSecret("distributed-seq-secret-32bytes!!")
	leaderTime := time.Date(2026, 12, 28, 15, 0, 0, 0, time.UTC)
	laggingTime := leaderTime.Add(-10 * time.Second)

	emitterA, err := NewSnapshotEmitter(SnapshotEmitterConfig{
		Enabled:               true,
		Endpoint:              srv.URL + "/v1/projects/p/provider-snapshots",
		Provider:              "orchestra",
		ScopeKey:              "prod",
		Secrets:               []string{secret},
		Timeout:               time.Second,
		AllowInsecureLoopback: true,
		Now:                   func() time.Time { return leaderTime },
		SequenceAllocator:     allocA,
	})
	if err != nil {
		t.Fatal(err)
	}
	emitterB, err := NewSnapshotEmitter(SnapshotEmitterConfig{
		Enabled:               true,
		Endpoint:              srv.URL + "/v1/projects/p/provider-snapshots",
		Provider:              "orchestra",
		ScopeKey:              "prod",
		Secrets:               []string{secret},
		Timeout:               time.Second,
		AllowInsecureLoopback: true,
		Now:                   func() time.Time { return laggingTime },
		SequenceAllocator:     allocB,
	})
	if err != nil {
		t.Fatal(err)
	}

	resA, err := emitterA.Push(context.Background(), map[string]any{"leader": "a"})
	if err != nil {
		t.Fatalf("emitterA Push: %v", err)
	}
	resB, err := emitterB.Push(context.Background(), map[string]any{"leader": "b"})
	if err != nil {
		t.Fatalf("emitterB Push: %v", err)
	}
	if resB.SequenceID <= resA.SequenceID {
		t.Fatalf("expected emitterB sequence_id (%d) > emitterA (%d)", resB.SequenceID, resA.SequenceID)
	}
	if len(received) != 2 || received[1] <= received[0] {
		t.Fatalf("unexpected received sequence_ids: %v", received)
	}

	// Allocator error fails closed without sending HTTP request.
	pin.mu.Lock()
	pin.err = errors.New("valkey unavailable")
	pin.mu.Unlock()
	if _, err := emitterB.Push(context.Background(), map[string]any{"leader": "b"}); err == nil || !strings.Contains(err.Error(), "valkey unavailable") {
		t.Fatalf("expected allocator error, got %v", err)
	}
	if len(received) != 2 {
		t.Fatalf("expected no HTTP push on sequence allocator error, got %d requests", len(received))
	}
}
