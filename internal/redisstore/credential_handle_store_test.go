package redisstore

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"
)

func TestCredentialHandleStoreLifecycle(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()

	if _, err := NewCredentialHandleStore(nil, Pin{}); err == nil {
		t.Fatal("nil slots accepted")
	}
	if _, err := NewCredentialHandleStore(env.pin, Pin{Local: 2, Timeout: time.Second}); !errors.Is(err, ErrPinConfig) {
		t.Fatalf("bad pin err=%v", err)
	}

	store, err := NewCredentialHandleStore(env.pin, Pin{})
	if err != nil {
		t.Fatalf("NewCredentialHandleStore: %v", err)
	}

	// Empty list returns nil without error.
	got, err := store.List(ctx, "att_01")
	if err != nil || len(got) != 0 {
		t.Fatalf("empty List = %v err=%v", got, err)
	}
	if sealed, ok, err := store.Get(ctx, "att_01", "hdl_missing"); err != nil || ok || sealed != nil {
		t.Fatalf("missing Get = (%v,%v,%v)", sealed, ok, err)
	}

	// Put two handles under the same attemptID.
	if err := store.Put(ctx, "att_01", "hdl_1", []byte("sealed-bytes-1"), 30*time.Minute); err != nil {
		t.Fatalf("Put 1: %v", err)
	}
	if err := store.Put(ctx, "att_01", "hdl_2", []byte("sealed-bytes-2"), 30*time.Minute); err != nil {
		t.Fatalf("Put 2: %v", err)
	}

	// Verify key format is slot-pinned {tenant:cred}:handles:<attemptID>.
	wantKey, err := CredentialHandlesKey("att_01")
	if err != nil || wantKey != "{tenant:cred}:handles:att_01" {
		t.Fatalf("CredentialHandlesKey = %q err=%v", wantKey, err)
	}
	env.fake.mu.Lock()
	rawHash := env.fake.db[wantKey]
	env.fake.mu.Unlock()
	if len(rawHash) != 2 {
		t.Fatalf("expected 2 fields in %s, got %d", wantKey, len(rawHash))
	}

	// Get returns exact sealed bytes.
	s1, ok, err := store.Get(ctx, "att_01", "hdl_1")
	if err != nil || !ok || !bytes.Equal(s1, []byte("sealed-bytes-1")) {
		t.Fatalf("Get hdl_1 = (%q,%v,%v)", s1, ok, err)
	}

	// List returns both handles.
	all, err := store.List(ctx, "att_01")
	if err != nil || len(all) != 2 {
		t.Fatalf("List = %v err=%v", all, err)
	}
	if !bytes.Equal(all["hdl_1"], []byte("sealed-bytes-1")) || !bytes.Equal(all["hdl_2"], []byte("sealed-bytes-2")) {
		t.Fatalf("unexpected List contents: %v", all)
	}

	// Delete one handle leaves the other intact.
	if err := store.Delete(ctx, "att_01", "hdl_1"); err != nil {
		t.Fatalf("Delete hdl_1: %v", err)
	}
	all, err = store.List(ctx, "att_01")
	if err != nil || len(all) != 1 || !bytes.Equal(all["hdl_2"], []byte("sealed-bytes-2")) {
		t.Fatalf("post-delete List = %v err=%v", all, err)
	}

	// Delete remaining handle clears the hash; deleting missing handle is idempotent.
	if err := store.Delete(ctx, "att_01", "hdl_2"); err != nil {
		t.Fatalf("Delete hdl_2: %v", err)
	}
	if err := store.Delete(ctx, "att_01", "hdl_2"); err != nil {
		t.Fatalf("idempotent Delete hdl_2: %v", err)
	}
	all, err = store.List(ctx, "att_01")
	if err != nil || len(all) != 0 {
		t.Fatalf("post-clear List = %v err=%v", all, err)
	}

	// Input validation branches.
	if err := store.Put(ctx, "", "hdl_1", []byte("x"), time.Second); !errors.Is(err, ErrKey) {
		t.Fatalf("Put empty attempt err=%v", err)
	}
	if err := store.Put(ctx, "att{bad}", "hdl_1", []byte("x"), time.Second); !errors.Is(err, ErrKey) {
		t.Fatalf("Put brace attempt err=%v", err)
	}
	if err := store.Put(ctx, "att_01", "", []byte("x"), time.Second); !errors.Is(err, ErrBadInput) {
		t.Fatalf("Put empty handleID err=%v", err)
	}
	if err := store.Put(ctx, "att_01", "hdl_1", nil, time.Second); !errors.Is(err, ErrBadInput) {
		t.Fatalf("Put empty sealed err=%v", err)
	}
	if err := store.Put(ctx, "att_01", "hdl_1", []byte("x"), 0); !errors.Is(err, ErrBadInput) {
		t.Fatalf("Put zero ttl err=%v", err)
	}
	if _, _, err := store.Get(ctx, "att_01", ""); !errors.Is(err, ErrBadInput) {
		t.Fatalf("Get empty handleID err=%v", err)
	}
	if _, _, err := store.Get(ctx, "", "hdl_1"); !errors.Is(err, ErrKey) {
		t.Fatalf("Get empty attempt err=%v", err)
	}
	if _, err := store.List(ctx, ""); !errors.Is(err, ErrKey) {
		t.Fatalf("List empty attempt err=%v", err)
	}
	if err := store.Delete(ctx, "att_01", ""); !errors.Is(err, ErrBadInput) {
		t.Fatalf("Delete empty handleID err=%v", err)
	}
	if err := store.Delete(ctx, "", "hdl_1"); !errors.Is(err, ErrKey) {
		t.Fatalf("Delete empty attempt err=%v", err)
	}

	// Corrupted base64 in Redis fails closed on Get and List.
	env.fake.mu.Lock()
	env.fake.db[wantKey] = map[string]string{"hdl_corrupt": "!!!not-base64!!!"}
	env.fake.mu.Unlock()
	if _, _, err := store.Get(ctx, "att_01", "hdl_corrupt"); err == nil {
		t.Fatal("expected decode error on corrupt Get")
	}
	if _, err := store.List(ctx, "att_01"); err == nil {
		t.Fatal("expected decode error on corrupt List")
	}
}

func TestCredentialHandleStoreMonotonicTTL(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()

	store, err := NewCredentialHandleStore(env.pin, Pin{})
	if err != nil {
		t.Fatalf("NewCredentialHandleStore: %v", err)
	}
	wantKey, err := CredentialHandlesKey("att_ttl")
	if err != nil {
		t.Fatal(err)
	}

	if err := store.Put(ctx, "att_ttl", "hdl_1", []byte("sealed-1"), 30*time.Minute); err != nil {
		t.Fatalf("Put 1: %v", err)
	}
	env.fake.mu.Lock()
	gotTTL := env.fake.pttl[wantKey]
	env.fake.mu.Unlock()
	if gotTTL != (30 * time.Minute).Milliseconds() {
		t.Fatalf("initial pttl=%d, want %d", gotTTL, (30 * time.Minute).Milliseconds())
	}

	// A second Put with a shorter TTL must not shorten the existing hash TTL.
	if err := store.Put(ctx, "att_ttl", "hdl_2", []byte("sealed-2"), 5*time.Minute); err != nil {
		t.Fatalf("Put 2 (shorter): %v", err)
	}
	env.fake.mu.Lock()
	gotTTL = env.fake.pttl[wantKey]
	env.fake.mu.Unlock()
	if gotTTL != (30 * time.Minute).Milliseconds() {
		t.Fatalf("after shorter Put pttl=%d, want %d", gotTTL, (30 * time.Minute).Milliseconds())
	}

	// A third Put with a longer TTL extends the hash TTL.
	if err := store.Put(ctx, "att_ttl", "hdl_3", []byte("sealed-3"), 45*time.Minute); err != nil {
		t.Fatalf("Put 3 (longer): %v", err)
	}
	env.fake.mu.Lock()
	gotTTL = env.fake.pttl[wantKey]
	env.fake.mu.Unlock()
	if gotTTL != (45 * time.Minute).Milliseconds() {
		t.Fatalf("after longer Put pttl=%d, want %d", gotTTL, (45 * time.Minute).Milliseconds())
	}
}
