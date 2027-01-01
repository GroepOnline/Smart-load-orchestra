package cacheprog

import (
	"errors"
	"net/http"
	"testing"
)

func TestValidatePresignBatch(t *testing.T) {
	if err := ValidatePresignBatch(nil); err == nil {
		t.Fatal("expected error for empty batch")
	}
	if err := ValidatePresignBatch([]CachePresignItem{{Key: " ", Method: http.MethodGet}}); err == nil {
		t.Fatal("expected error for blank key")
	}
	if err := ValidatePresignBatch([]CachePresignItem{{Key: "k", Method: http.MethodDelete}}); err == nil {
		t.Fatal("expected error for invalid method")
	}
	if err := ValidatePresignBatch([]CachePresignItem{
		{Key: "a/b", Method: http.MethodGet},
		{Key: "c/d", Method: http.MethodPut},
	}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestJoinCleanup(t *testing.T) {
	errA := errors.New("a")
	errB := errors.New("b")
	called := 0
	fn := JoinCleanup(
		nil,
		func() error { called++; return errA },
		func() error { called++; return nil },
		func() error { called++; return errB },
	)
	err := fn()
	if called != 3 {
		t.Fatalf("called=%d want 3", called)
	}
	if !errors.Is(err, errA) || !errors.Is(err, errB) {
		t.Fatalf("expected joined errors, got %v", err)
	}
}

func TestPrepareAttemptBridgeDisabled(t *testing.T) {
	bridge, env, bin, finalize, err := PrepareAttemptBridge(AttemptBridgeStartParams{})
	if err != nil || bridge != nil || env != "" || bin != "" || finalize != nil {
		t.Fatalf("expected no-op when disabled, got bridge=%v env=%q bin=%q finalizeNonNil=%t err=%v", bridge, env, bin, finalize != nil, err)
	}
}
