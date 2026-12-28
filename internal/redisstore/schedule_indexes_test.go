package redisstore

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestScheduleDueIndexSameSlotAndOrdering(t *testing.T) {
	entKey, err := EntitySlotKey(domain.KindSchedule, "sch_01ARZ3NDEKTSV4RRFFQ69G5FAV")
	if err != nil {
		t.Fatal(err)
	}
	idxKey, err := EntityIndexKey(domain.KindSchedule)
	if err != nil {
		t.Fatal(err)
	}
	if err := AssertSameSlot([]string{entKey, idxKey, ScheduleDueIndexKey()}); err != nil {
		t.Fatalf("schedule keys cross slots: %v", err)
	}

	env := newControlTestEnv(t, 16)
	ctx := context.Background()
	now := time.Date(2026, 5, 10, 12, 0, 0, 0, time.UTC)

	id1 := "sch_01ARZ3NDEKTSV4RRFFQ69G5FA1"
	id2 := "sch_01ARZ3NDEKTSV4RRFFQ69G5FA2"
	id3 := "sch_01ARZ3NDEKTSV4RRFFQ69G5FA3"
	t1 := now.Add(-2 * time.Minute)
	t2 := now
	t3 := now.Add(5 * time.Minute)

	if err := env.entities.SyncScheduleDueIndex(ctx, id1, &t1, false); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.SyncScheduleDueIndex(ctx, id2, &t2, false); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.SyncScheduleDueIndex(ctx, id3, &t3, false); err != nil {
		t.Fatal(err)
	}

	due, err := env.entities.ListDueScheduleIDs(ctx, now, 10)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(due, []string{id1, id2}) {
		t.Fatalf("due = %v, want [%s %s]", due, id1, id2)
	}

	// Limit caps results.
	limited, err := env.entities.ListDueScheduleIDs(ctx, now, 1)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(limited, []string{id1}) {
		t.Fatalf("limited = %v, want [%s]", limited, id1)
	}

	// Pausing removes from due index.
	if err := env.entities.SyncScheduleDueIndex(ctx, id1, &t1, true); err != nil {
		t.Fatal(err)
	}
	dueAfterPause, err := env.entities.ListDueScheduleIDs(ctx, now, 10)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(dueAfterPause, []string{id2}) {
		t.Fatalf("dueAfterPause = %v, want [%s]", dueAfterPause, id2)
	}

	// Validation errors.
	if err := env.entities.SyncScheduleDueIndex(ctx, "", &t1, false); !errors.Is(err, ErrBadInput) {
		t.Fatalf("empty id: got %v, want ErrBadInput", err)
	}
	if _, err := env.entities.ListDueScheduleIDs(ctx, now, 0); !errors.Is(err, ErrBadInput) {
		t.Fatalf("zero limit: got %v, want ErrBadInput", err)
	}
}

func TestLoadSchedulesBatch(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()
	id1 := "sch_01ARZ3NDEKTSV4RRFFQ69G5FB1"
	idMissing := "sch_01ARZ3NDEKTSV4RRFFQ69G5FB2"
	if err := env.entities.Create(ctx, domain.KindSchedule, json.RawMessage(`{"id":"`+id1+`"}`)); err != nil {
		t.Fatal(err)
	}
	loaded, err := env.entities.LoadSchedulesBatch(ctx, []string{id1, idMissing})
	if err != nil {
		t.Fatal(err)
	}
	if len(loaded) != 2 || !loaded[0].Found || loaded[1].Found {
		t.Fatalf("unexpected batch result: %+v", loaded)
	}
}
