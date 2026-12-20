package redisstore

import (
	"errors"
	"fmt"
	"net/http"
	"testing"
)

func TestClassifyIdempotencyError(t *testing.T) {
	t.Run("inflight", func(t *testing.T) {
		got, ok := ClassifyIdempotencyError(fmt.Errorf("wrapped: %w", ErrIdempotencyInflight))
		if !ok {
			t.Fatal("expected match for ErrIdempotencyInflight")
		}
		if got.Status != http.StatusConflict || got.Code != "ERR_IDEMPOTENCY_CONFLICT" || got.Title != "Conflict" || got.Detail != "idempotency key request in progress" {
			t.Fatalf("unexpected mapping: %+v", got)
		}
	})

	t.Run("mismatch", func(t *testing.T) {
		got, ok := ClassifyIdempotencyError(fmt.Errorf("wrapped: %w", ErrIdempotencyMismatch))
		if !ok {
			t.Fatal("expected match for ErrIdempotencyMismatch")
		}
		if got.Status != http.StatusUnprocessableEntity || got.Code != "ERR_IDEMPOTENCY_MISMATCH" || got.Title != "Unprocessable Entity" || got.Detail != "idempotency key payload mismatch" {
			t.Fatalf("unexpected mapping: %+v", got)
		}
	})

	t.Run("other", func(t *testing.T) {
		if got, ok := ClassifyIdempotencyError(errors.New("unrelated")); ok {
			t.Fatalf("expected no match, got %+v", got)
		}
		if got, ok := ClassifyIdempotencyError(nil); ok {
			t.Fatalf("expected no match for nil, got %+v", got)
		}
	})
}
