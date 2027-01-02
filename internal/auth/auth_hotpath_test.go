package auth

import (
	"context"
	"encoding/base64"
	"testing"
	"time"

	"github.com/lestrrat-go/jwx/v4/jwa"
	"github.com/lestrrat-go/jwx/v4/jws"
	"github.com/lestrrat-go/jwx/v4/jwt"
)

func TestPeekProtectedHeaderDifferential(t *testing.T) {
	_, edKey := generateTestDPoPKeys(t)
	tok, err := jwt.NewBuilder().Subject("sys_1").Build()
	if err != nil {
		t.Fatal(err)
	}
	hdrs := jws.NewHeaders()
	_ = hdrs.Set(jws.KeyIDKey, "kid-123")
	validCompact, err := jwt.Sign(tok, jwt.WithKey(jwa.EdDSA(), edKey, jws.WithProtectedHeaders(hdrs)))
	if err != nil {
		t.Fatal(err)
	}
	noKidCompact, err := jwt.Sign(tok, jwt.WithKey(jwa.EdDSA(), edKey))
	if err != nil {
		t.Fatal(err)
	}

	cases := []string{
		string(validCompact),
		string(noKidCompact),
		"",
		"only-one-part",
		"a.b",
		"a.b.c.d",
		".b.c",
		"!!!.b.c",
		base64.RawURLEncoding.EncodeToString([]byte(`{}`)) + ".e30.c2ln",
		base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"UNKNOWN"}`)) + ".e30.c2ln",
		base64.RawURLEncoding.EncodeToString([]byte(`{"alg":123}`)) + ".e30.c2ln",
	}
	for _, raw := range cases {
		gotAlg, gotKid, gotErr := peekProtectedHeader(raw)
		wantAlg, wantKid, wantErr := peekProtectedHeaderSlow(raw)
		if (gotErr != nil) != (wantErr != nil) {
			t.Fatalf("peekProtectedHeader(%q) err=%v; want err=%v", raw, gotErr, wantErr)
		}
		if gotErr == nil && (gotAlg != wantAlg || gotKid != wantKid) {
			t.Fatalf("peekProtectedHeader(%q) = (%v, %q); want (%v, %q)", raw, gotAlg, gotKid, wantAlg, wantKid)
		}
	}
}

func TestDPoPReplayCacheFreelistAndHeapFix(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	cache, err := NewDPoPReplayCache(4, 10*time.Second, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	// Fill cache with staggered expiries.
	for i := range 4 {
		now = now.Add(time.Second)
		if outcome, err := cache.CheckAndRecord(ctx, "jti-"+string(rune('a'+i)), "jkt-1"); err != nil || outcome != DPoPReplayFresh {
			t.Fatalf("insert %d: outcome=%v err=%v", i, outcome, err)
		}
	}
	// Expire all 4 entries and trigger prune -> populates freelist.
	now = now.Add(20 * time.Second)
	for i := range 4 {
		now = now.Add(time.Second)
		if outcome, err := cache.CheckAndRecord(ctx, "jti-new-"+string(rune('a'+i)), "jkt-1"); err != nil || outcome != DPoPReplayFresh {
			t.Fatalf("reuse insert %d: outcome=%v err=%v", i, outcome, err)
		}
	}
	if cache.Len() != 4 {
		t.Fatalf("Len() = %d; want 4", cache.Len())
	}
	// At capacity with all active entries -> fail closed.
	if outcome, err := cache.CheckAndRecord(ctx, "jti-overflow", "jkt-1"); err != nil || outcome != DPoPReplayCapacityExceeded {
		t.Fatalf("overflow: outcome=%v err=%v; want DPoPReplayCapacityExceeded", outcome, err)
	}
}
