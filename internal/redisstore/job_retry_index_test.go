package redisstore

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestJobRetryIndexSameSlotAndOrdering(t *testing.T) {
	entKey, err := EntitySlotKey(domain.KindJob, "job_01ARZ3NDEKTSV4RRFFQ69G5FAV")
	if err != nil {
		t.Fatal(err)
	}
	idxKey, err := EntityIndexKey(domain.KindJob)
	if err != nil {
		t.Fatal(err)
	}
	if err := AssertSameSlot([]string{entKey, idxKey, JobRetryIndexKey()}); err != nil {
		t.Fatalf("job retry index crosses Valkey hash slot: %v", err)
	}

	env := newControlTestEnv(t, 16)
	ctx := context.Background()
	now := time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC)

	id1 := "job_01ARZ3NDEKTSV4RRFFQ69G5FA1"
	id2 := "job_01ARZ3NDEKTSV4RRFFQ69G5FA2"
	id3 := "job_01ARZ3NDEKTSV4RRFFQ69G5FA3"

	if err := env.entities.EnqueueJobRetry(ctx, id2, now); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.EnqueueJobRetry(ctx, id1, now.Add(-10*time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.EnqueueJobRetry(ctx, id3, now.Add(30*time.Second)); err != nil {
		t.Fatal(err)
	}

	due, err := env.entities.ListDueJobRetryIDs(ctx, now, 10)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(due, []string{id1, id2}) {
		t.Fatalf("due=%v, want [%s %s]", due, id1, id2)
	}

	limited, err := env.entities.ListDueJobRetryIDs(ctx, now, 1)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(limited, []string{id1}) {
		t.Fatalf("limited=%v, want [%s]", limited, id1)
	}

	if err := env.entities.RemoveJobRetry(ctx, id1); err != nil {
		t.Fatal(err)
	}
	afterRemove, err := env.entities.ListDueJobRetryIDs(ctx, now, 10)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(afterRemove, []string{id2}) {
		t.Fatalf("afterRemove=%v, want [%s]", afterRemove, id2)
	}

	if err := env.entities.EnqueueJobRetry(ctx, "", now); !errors.Is(err, ErrBadInput) {
		t.Fatalf("empty jobID enqueue: got %v, want ErrBadInput", err)
	}
	if err := env.entities.RemoveJobRetry(ctx, ""); !errors.Is(err, ErrBadInput) {
		t.Fatalf("empty jobID remove: got %v, want ErrBadInput", err)
	}
	if _, err := env.entities.ListDueJobRetryIDs(ctx, now, 0); !errors.Is(err, ErrBadInput) {
		t.Fatalf("zero limit: got %v, want ErrBadInput", err)
	}
}
