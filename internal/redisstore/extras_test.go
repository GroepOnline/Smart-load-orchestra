package redisstore_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func TestNewStoreValidation(t *testing.T) {
	if _, err := redisstore.NewStore(nil, newTestClock()); err == nil {
		t.Fatal("nil pin accepted")
	}
	if _, err := redisstore.NewStore(redisstore.NewStandalonePin(newClient(t, "127.0.0.1:0")), nil); err == nil {
		t.Fatal("nil clock accepted")
	}
}

func TestStoreBadReplies(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	env.seedSystem(t, "p1", "s1", "online")
	env.seedAttempt(t, "p1", "a1", "offered", "cd")

	restore := env.fake.OverrideScript(redisstore.ClaimAttempt.SHA, func(_, _ []string) (any, error) {
		return "bogus", nil
	})
	defer restore()

	_, _, err := env.store.ClaimAttempt(ctx, "p1", "s1", "a1", time.Second, redisstore.Pin{})
	if err == nil || !strings.Contains(err.Error(), "malformed") {
		t.Fatalf("err=%v, want malformed", err)
	}
}
