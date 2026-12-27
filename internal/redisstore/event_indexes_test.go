package redisstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func makeTestEventPayload(t testing.TB, id, eventType, jobID string) json.RawMessage {
	t.Helper()
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	data := map[string]any{"attempt_id": "att_01J00000000000000000000001"}
	if jobID != "" {
		data["job_id"] = jobID
	}
	ev := domain.Event{
		Envelope: domain.Envelope{
			ID:            id,
			SchemaVersion: domain.SchemaV1,
			Revision:      1,
			CreatedAt:     now,
			UpdatedAt:     now,
		},
		Type:  eventType,
		Shard: 1,
		Data:  data,
	}
	raw, err := json.Marshal(ev)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestEventSecondaryIndexKeysSameSlotAndValidation(t *testing.T) {
	entIdx, err := EntityIndexKey(domain.KindEvent)
	if err != nil {
		t.Fatal(err)
	}
	entKey, err := EntitySlotKey(domain.KindEvent, "evt_01J00000000000000000000001")
	if err != nil {
		t.Fatal(err)
	}
	lifeKey, err := EntityLifecycleKey(domain.KindEvent, "evt_01J00000000000000000000001")
	if err != nil {
		t.Fatal(err)
	}
	typeKey, err := EventTypeIndexKey("attempt.completed")
	if err != nil {
		t.Fatal(err)
	}
	jobKey, err := EventJobIndexKey("job_01J00000000000000000000001")
	if err != nil {
		t.Fatal(err)
	}
	keys := []string{
		entIdx,
		entKey,
		lifeKey,
		typeKey,
		EventTypeNoopIndexKey(),
		jobKey,
		EventJobNoopIndexKey(),
		EventSecondaryIndexBackfillCompleteKey(),
		EventArrivalIndexKey(),
		EventArrivalMetaKey(),
		EventArrivalIndexBackfillCompleteKey(),
	}
	if err := AssertSameSlot(keys); err != nil {
		t.Fatalf("event secondary index keys cross slots: %v", err)
	}
	if _, err := EventTypeIndexKey(""); !errors.Is(err, ErrKey) {
		t.Fatalf("empty event type err=%v, want ErrKey", err)
	}
	if _, err := EventJobIndexKey(""); !errors.Is(err, ErrKey) {
		t.Fatalf("empty job id err=%v, want ErrKey", err)
	}
}

func TestEventCreateAtomicallyMaintainsSecondaryIndexes(t *testing.T) {
	env := newControlTestEnv(t, 1)
	ctx := context.Background()

	id1 := "evt_01J00000000000000000000001"
	id2 := "evt_01J00000000000000000000002"
	id3 := "evt_01J00000000000000000000003"
	jobA := "job_01J0000000000000000000000A"
	jobB := "job_01J0000000000000000000000B"

	if err := env.entities.Create(ctx, domain.KindEvent, makeTestEventPayload(t, id1, "attempt.completed", jobA)); err != nil {
		t.Fatalf("create id1: %v", err)
	}
	if err := env.entities.Create(ctx, domain.KindEvent, makeTestEventPayload(t, id2, "attempt.started", jobA)); err != nil {
		t.Fatalf("create id2: %v", err)
	}
	if err := env.entities.Create(ctx, domain.KindEvent, makeTestEventPayload(t, id3, "attempt.completed", "")); err != nil {
		t.Fatalf("create id3 (no job_id): %v", err)
	}
	if err := env.entities.Create(ctx, domain.KindEvent, makeTestEventPayload(t, id1, "attempt.completed", jobA)); !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("duplicate create err=%v, want ErrAlreadyExists", err)
	}

	completedIDs, next, err := env.entities.ListEventFilterIDs(ctx, EventFilterIndex{Kind: EventFilterType, EventType: "attempt.completed"}, "", 10)
	if err != nil {
		t.Fatalf("ListEventFilterIDs type: %v", err)
	}
	if !slices.Equal(completedIDs, []string{id1, id3}) || next != "" {
		t.Fatalf("completedIDs=(%v, %q), want ([%s %s], \"\")", completedIDs, next, id1, id3)
	}

	jobAIDs, next, err := env.entities.ListEventFilterIDs(ctx, EventFilterIndex{Kind: EventFilterJob, JobID: jobA}, "", 10)
	if err != nil {
		t.Fatalf("ListEventFilterIDs jobA: %v", err)
	}
	if !slices.Equal(jobAIDs, []string{id1, id2}) || next != "" {
		t.Fatalf("jobAIDs=(%v, %q), want ([%s %s], \"\")", jobAIDs, next, id1, id2)
	}

	jobBIDs, _, err := env.entities.ListEventFilterIDs(ctx, EventFilterIndex{Kind: EventFilterJob, JobID: jobB}, "", 10)
	if err != nil {
		t.Fatalf("ListEventFilterIDs jobB: %v", err)
	}
	if len(jobBIDs) != 0 {
		t.Fatalf("jobBIDs=%v, want empty", jobBIDs)
	}
}

func TestEventSaveAndRemoveMaintainSecondaryIndexes(t *testing.T) {
	env := newControlTestEnv(t, 1)
	ctx := context.Background()

	id1 := "evt_01J00000000000000000000031"
	jobA := "job_01J00000000000000000003A"
	jobB := "job_01J00000000000000000003B"

	if err := env.entities.Create(ctx, domain.KindEvent, makeTestEventPayload(t, id1, "attempt.started", jobA)); err != nil {
		t.Fatalf("create id1: %v", err)
	}

	// Wrong revision fails closed without mutating secondary indexes.
	if _, err := env.entities.Save(ctx, domain.KindEvent, makeTestEventPayload(t, id1, "attempt.completed", jobB), 99); !errors.Is(err, ErrRevisionMismatch) {
		t.Fatalf("save bad rev err=%v, want ErrRevisionMismatch", err)
	}

	// Save changing both type and job_id moves id1 out of old indexes and into new indexes.
	rev2, err := env.entities.Save(ctx, domain.KindEvent, makeTestEventPayload(t, id1, "attempt.completed", jobB), 1)
	if err != nil || rev2 != 2 {
		t.Fatalf("save id1=(%d, %v), want (2, nil)", rev2, err)
	}

	oldTypeIDs, _, err := env.entities.ListEventFilterIDs(ctx, EventFilterIndex{Kind: EventFilterType, EventType: "attempt.started"}, "", 10)
	if err != nil || len(oldTypeIDs) != 0 {
		t.Fatalf("oldTypeIDs=(%v, %v), want empty", oldTypeIDs, err)
	}
	newTypeIDs, _, err := env.entities.ListEventFilterIDs(ctx, EventFilterIndex{Kind: EventFilterType, EventType: "attempt.completed"}, "", 10)
	if err != nil || !slices.Equal(newTypeIDs, []string{id1}) {
		t.Fatalf("newTypeIDs=(%v, %v), want [%s]", newTypeIDs, err, id1)
	}
	oldJobIDs, _, err := env.entities.ListEventFilterIDs(ctx, EventFilterIndex{Kind: EventFilterJob, JobID: jobA}, "", 10)
	if err != nil || len(oldJobIDs) != 0 {
		t.Fatalf("oldJobIDs=(%v, %v), want empty", oldJobIDs, err)
	}
	newJobIDs, _, err := env.entities.ListEventFilterIDs(ctx, EventFilterIndex{Kind: EventFilterJob, JobID: jobB}, "", 10)
	if err != nil || !slices.Equal(newJobIDs, []string{id1}) {
		t.Fatalf("newJobIDs=(%v, %v), want [%s]", newJobIDs, err, id1)
	}

	// Remove with wrong revision fails closed; correct revision removes canonical and secondary entries.
	if err := env.entities.Remove(ctx, domain.KindEvent, id1, 1); !errors.Is(err, ErrRevisionMismatch) {
		t.Fatalf("remove bad rev err=%v, want ErrRevisionMismatch", err)
	}
	if err := env.entities.Remove(ctx, domain.KindEvent, id1, rev2); err != nil {
		t.Fatalf("remove id1: %v", err)
	}
	if err := env.entities.Remove(ctx, domain.KindEvent, id1, rev2); !errors.Is(err, ErrNotFound) {
		t.Fatalf("remove missing err=%v, want ErrNotFound", err)
	}

	afterTypeIDs, _, err := env.entities.ListEventFilterIDs(ctx, EventFilterIndex{Kind: EventFilterType, EventType: "attempt.completed"}, "", 10)
	if err != nil || len(afterTypeIDs) != 0 {
		t.Fatalf("afterTypeIDs=(%v, %v), want empty", afterTypeIDs, err)
	}
	afterJobIDs, _, err := env.entities.ListEventFilterIDs(ctx, EventFilterIndex{Kind: EventFilterJob, JobID: jobB}, "", 10)
	if err != nil || len(afterJobIDs) != 0 {
		t.Fatalf("afterJobIDs=(%v, %v), want empty", afterJobIDs, err)
	}
}

func TestBackfillEventSecondaryIndexesIdempotentAndMarkerValidation(t *testing.T) {
	env := newControlTestEnv(t, 1)
	ctx := context.Background()

	id1 := "evt_01J00000000000000000000011"
	id2 := "evt_01J00000000000000000000012"
	id3 := "evt_01J00000000000000000000013"
	job1 := "job_01J0000000000000000000001A"

	// Seed legacy events directly via generic lifecycle create (bypassing secondary indexes).
	idxKey, err := EntityIndexKey(domain.KindEvent)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		id, typ, job string
	}{
		{id1, "attempt.completed", job1},
		{id2, "attempt.started", job1},
		{id3, "webhook.deadletter.replayed", ""},
	} {
		entKey, err := EntitySlotKey(domain.KindEvent, tc.id)
		if err != nil {
			t.Fatal(err)
		}
		lifeKey, err := EntityLifecycleKey(domain.KindEvent, tc.id)
		if err != nil {
			t.Fatal(err)
		}
		if err := env.entities.createEntityDoc(ctx, entKey, idxKey, lifeKey, "", tc.id, makeTestEventPayload(t, tc.id, tc.typ, tc.job)); err != nil {
			t.Fatalf("seed legacy event %s: %v", tc.id, err)
		}
	}

	completed, err := env.entities.EventSecondaryIndexBackfillCompleted(ctx)
	if err != nil || completed {
		t.Fatalf("before backfill completed=(%v, %v), want (false, nil)", completed, err)
	}

	if _, err := env.entities.BackfillEventSecondaryIndexes(ctx, 0); !errors.Is(err, ErrBadInput) {
		t.Fatalf("scanLimit=0 err=%v, want ErrBadInput", err)
	}

	report, err := env.entities.BackfillEventSecondaryIndexes(ctx, 2)
	if err != nil {
		t.Fatalf("BackfillEventSecondaryIndexes: %v", err)
	}
	if report.AlreadyCompleted || report.ScannedEvents != 3 || report.IndexedTypeCount != 3 || report.IndexedJobCount != 2 {
		t.Fatalf("unexpected backfill report: %+v", report)
	}

	completed, err = env.entities.EventSecondaryIndexBackfillCompleted(ctx)
	if err != nil || !completed {
		t.Fatalf("after backfill completed=(%v, %v), want (true, nil)", completed, err)
	}

	// Verify secondary indexes populated.
	typeIDs, _, err := env.entities.ListEventFilterIDs(ctx, EventFilterIndex{Kind: EventFilterType, EventType: "attempt.completed"}, "", 10)
	if err != nil || !slices.Equal(typeIDs, []string{id1}) {
		t.Fatalf("typeIDs=(%v, %v), want [%s]", typeIDs, err, id1)
	}
	jobIDs, _, err := env.entities.ListEventFilterIDs(ctx, EventFilterIndex{Kind: EventFilterJob, JobID: job1}, "", 10)
	if err != nil || !slices.Equal(jobIDs, []string{id1, id2}) {
		t.Fatalf("jobIDs=(%v, %v), want [%s %s]", jobIDs, err, id1, id2)
	}

	// Second run is idempotent no-op.
	second, err := env.entities.BackfillEventSecondaryIndexes(ctx, 2)
	if err != nil {
		t.Fatalf("second BackfillEventSecondaryIndexes: %v", err)
	}
	if !second.AlreadyCompleted || second.ScannedEvents != 0 {
		t.Fatalf("second report=%+v, want AlreadyCompleted=true ScannedEvents=0", second)
	}

	// Malformed completion marker fails closed with ErrBadInput.
	c, err := env.pin.Cmdable(ctx, EventSecondaryIndexBackfillCompleteKey())
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Set(ctx, EventSecondaryIndexBackfillCompleteKey(), "bogus", 0).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := env.entities.EventSecondaryIndexBackfillCompleted(ctx); !errors.Is(err, ErrBadInput) {
		t.Fatalf("malformed marker err=%v, want ErrBadInput", err)
	}
}

func TestEventFilterListPruneAndBatchLoad(t *testing.T) {
	env := newControlTestEnv(t, 1)
	ctx := context.Background()

	id1 := "evt_01J00000000000000000000021"
	id2 := "evt_01J00000000000000000000022"
	id3 := "evt_01J00000000000000000000023"
	missing := "evt_01J00000000000000000000099"

	for _, id := range []string{id1, id2, id3} {
		if err := env.entities.Create(ctx, domain.KindEvent, makeTestEventPayload(t, id, "attempt.completed", "job_1")); err != nil {
			t.Fatal(err)
		}
	}

	idx := EventFilterIndex{Kind: EventFilterType, EventType: "attempt.completed"}
	p1, next1, err := env.entities.ListEventFilterIDs(ctx, idx, "", 2)
	if err != nil || !slices.Equal(p1, []string{id1, id2}) || next1 != id2 {
		t.Fatalf("p1=(%v, %q, %v), want ([%s %s], %q, nil)", p1, next1, err, id1, id2, id2)
	}
	p2, next2, err := env.entities.ListEventFilterIDs(ctx, idx, next1, 2)
	if err != nil || !slices.Equal(p2, []string{id3}) || next2 != "" {
		t.Fatalf("p2=(%v, %q, %v), want ([%s], \"\", nil)", p2, next2, err, id3)
	}

	loaded, err := env.entities.LoadEventsBatch(ctx, []string{id1, missing, id3})
	if err != nil {
		t.Fatalf("LoadEventsBatch: %v", err)
	}
	if len(loaded) != 3 || !loaded[0].Found || loaded[1].Found || !loaded[2].Found {
		t.Fatalf("unexpected batch load result: %+v", loaded)
	}

	// Atomic prune must keep live matching id2 while removing stale missing member.
	typeIdxKey, err := EventTypeIndexKey("attempt.completed")
	if err != nil {
		t.Fatalf("EventTypeIndexKey: %v", err)
	}
	c, err := env.pin.Cmdable(ctx, typeIdxKey)
	if err != nil {
		t.Fatalf("Cmdable: %v", err)
	}
	if err := c.ZAdd(ctx, typeIdxKey, redis.Z{Score: 0, Member: missing}).Err(); err != nil {
		t.Fatalf("seed stale event member: %v", err)
	}
	if err := env.entities.PruneEventFilterIDs(ctx, idx, id2, missing); err != nil {
		t.Fatalf("PruneEventFilterIDs type: %v", err)
	}
	after, _, err := env.entities.ListEventFilterIDs(ctx, idx, "", 10)
	if err != nil || !slices.Equal(after, []string{id1, id2, id3}) {
		t.Fatalf("after atomic type prune=(%v, %v), want [%s %s %s]", after, err, id1, id2, id3)
	}

	// Same atomic guarantee for job_id filter index.
	jobIdx := EventFilterIndex{Kind: EventFilterJob, JobID: "job_1"}
	jobIdxKey, err := EventJobIndexKey("job_1")
	if err != nil {
		t.Fatalf("EventJobIndexKey: %v", err)
	}
	if err := c.ZAdd(ctx, jobIdxKey, redis.Z{Score: 0, Member: missing}).Err(); err != nil {
		t.Fatalf("seed stale job event member: %v", err)
	}
	if err := env.entities.PruneEventFilterIDs(ctx, jobIdx, id1, missing); err != nil {
		t.Fatalf("PruneEventFilterIDs job: %v", err)
	}
	afterJob, _, err := env.entities.ListEventFilterIDs(ctx, jobIdx, "", 10)
	if err != nil || !slices.Equal(afterJob, []string{id1, id2, id3}) {
		t.Fatalf("after atomic job prune=(%v, %v), want [%s %s %s]", afterJob, err, id1, id2, id3)
	}
}

func seed10kEvents(tb testing.TB, client *redis.Client, store *EntityStore) (targetJob string, wantCompleted int, wantJobEvents int) {
	tb.Helper()
	ctx := context.Background()
	const totalEvents = 10000
	targetJob = "job_01J00000000000000000009999"
	seedRawEntitiesFast(tb, client, domain.KindEvent, "evt", totalEvents, func(id string, idx int) string {
		evType := "attempt.heartbeat"
		jobID := fmt.Sprintf("job_01J00000000000000000%06d", idx%500)
		if idx%500 == 0 {
			evType = "attempt.completed"
			wantCompleted++
		}
		if idx == 2500 || idx == 7500 {
			if evType != "attempt.completed" {
				evType = "attempt.completed"
				wantCompleted++
			}
			jobID = targetJob
			wantJobEvents++
		}
		return string(makeTestEventPayload(tb, id, evType, jobID))
	})
	if _, err := store.BackfillEventSecondaryIndexes(ctx, 256); err != nil {
		tb.Fatalf("BackfillEventSecondaryIndexes: %v", err)
	}
	return targetJob, wantCompleted, wantJobEvents
}

func TestEventSecondaryIndexRTTReduction10k(t *testing.T) {
	ctx := context.Background()
	_, client, store, hook := newScanBenchStore(t)
	targetJob, wantCompleted, wantJobEvents := seed10kEvents(t, client, store)

	// Measure indexed sparse type query RTTs.
	hook.reset()
	typeIDs, next, err := store.ListEventFilterIDs(ctx, EventFilterIndex{Kind: EventFilterType, EventType: "attempt.completed"}, "", 200)
	if err != nil {
		t.Fatalf("ListEventFilterIDs type: %v", err)
	}
	loadedType, err := store.LoadEventsBatch(ctx, typeIDs)
	if err != nil {
		t.Fatalf("LoadEventsBatch type: %v", err)
	}
	typeRTTs := hook.roundTrips
	if next != "" || len(loadedType) != wantCompleted {
		t.Fatalf("type query got (%d, next=%q), want (%d, \"\")", len(loadedType), next, wantCompleted)
	}
	if typeRTTs > 2 {
		t.Fatalf("sparse type query RTTs=%d, want <= 2 (O(M))", typeRTTs)
	}

	// Measure indexed single job_id query RTTs.
	hook.reset()
	jobIDs, next, err := store.ListEventFilterIDs(ctx, EventFilterIndex{Kind: EventFilterJob, JobID: targetJob}, "", 50)
	if err != nil {
		t.Fatalf("ListEventFilterIDs job: %v", err)
	}
	loadedJob, err := store.LoadEventsBatch(ctx, jobIDs)
	if err != nil {
		t.Fatalf("LoadEventsBatch job: %v", err)
	}
	jobRTTs := hook.roundTrips
	if next != "" || len(loadedJob) != wantJobEvents {
		t.Fatalf("job query got (%d, next=%q), want (%d, \"\")", len(loadedJob), next, wantJobEvents)
	}
	if jobRTTs > 2 {
		t.Fatalf("single job_id query RTTs=%d, want <= 2 (O(M))", jobRTTs)
	}
}

func BenchmarkEventSecondaryIndexSparseQueries10k(b *testing.B) {
	ctx := context.Background()
	_, client, store, _ := newScanBenchStore(b)
	targetJob, wantCompleted, wantJobEvents := seed10kEvents(b, client, store)

	b.Run("sparse_type_query", func(b *testing.B) {
		idx := EventFilterIndex{Kind: EventFilterType, EventType: "attempt.completed"}
		b.ResetTimer()
		for range b.N {
			ids, _, err := store.ListEventFilterIDs(ctx, idx, "", 200)
			if err != nil {
				b.Fatal(err)
			}
			loaded, err := store.LoadEventsBatch(ctx, ids)
			if err != nil {
				b.Fatal(err)
			}
			if len(loaded) != wantCompleted {
				b.Fatalf("loaded=%d, want %d", len(loaded), wantCompleted)
			}
		}
	})

	b.Run("single_job_id_query", func(b *testing.B) {
		idx := EventFilterIndex{Kind: EventFilterJob, JobID: targetJob}
		b.ResetTimer()
		for range b.N {
			ids, _, err := store.ListEventFilterIDs(ctx, idx, "", 50)
			if err != nil {
				b.Fatal(err)
			}
			loaded, err := store.LoadEventsBatch(ctx, ids)
			if err != nil {
				b.Fatal(err)
			}
			if len(loaded) != wantJobEvents {
				b.Fatalf("loaded=%d, want %d", len(loaded), wantJobEvents)
			}
		}
	})
}

func TestEventSecondaryIndexesSaveAndRemoveWithJournal(t *testing.T) {
	env := newControlTestEnv(t, 1)
	ctx := context.Background()

	id := "evt_01J00000000000000000000091"
	jobA := "job_01J0000000000000000000009A"
	jobB := "job_01J0000000000000000000009B"

	if err := env.entities.Create(ctx, domain.KindEvent, makeTestEventPayload(t, id, "attempt.started", jobA)); err != nil {
		t.Fatalf("create event: %v", err)
	}
	_, curRev, lifecycle, err := env.entities.LoadWithLifecycle(ctx, domain.KindEvent, id)
	if err != nil || curRev != 1 {
		t.Fatalf("LoadWithLifecycle=(rev=%d, err=%v), want 1 nil", curRev, err)
	}

	// SaveWithJournal changing both type and job_id must reconcile both secondary indexes and write the journal.
	putJournal := json.RawMessage(`{"op":"put","id":"` + id + `"}`)
	nextRev, err := env.entities.SaveWithJournal(ctx, domain.KindEvent, makeTestEventPayload(t, id, "attempt.completed", jobB), 1, "mut_evt_put", putJournal, time.Minute, lifecycle)
	if err != nil || nextRev != 2 {
		t.Fatalf("SaveWithJournal=(%d, %v), want (2, nil)", nextRev, err)
	}
	if ids, _, err := env.entities.ListEventFilterIDs(ctx, EventFilterIndex{Kind: EventFilterType, EventType: "attempt.started"}, "", 10); err != nil || len(ids) != 0 {
		t.Fatalf("old type index after SaveWithJournal=(%v, %v), want empty", ids, err)
	}
	if ids, _, err := env.entities.ListEventFilterIDs(ctx, EventFilterIndex{Kind: EventFilterType, EventType: "attempt.completed"}, "", 10); err != nil || !slices.Equal(ids, []string{id}) {
		t.Fatalf("new type index after SaveWithJournal=(%v, %v), want [%s]", ids, err, id)
	}
	if ids, _, err := env.entities.ListEventFilterIDs(ctx, EventFilterIndex{Kind: EventFilterJob, JobID: jobA}, "", 10); err != nil || len(ids) != 0 {
		t.Fatalf("old job index after SaveWithJournal=(%v, %v), want empty", ids, err)
	}
	if ids, _, err := env.entities.ListEventFilterIDs(ctx, EventFilterIndex{Kind: EventFilterJob, JobID: jobB}, "", 10); err != nil || !slices.Equal(ids, []string{id}) {
		t.Fatalf("new job index after SaveWithJournal=(%v, %v), want [%s]", ids, err, id)
	}
	if pending, err := env.entities.EntityJournalPending(ctx, domain.KindEvent, "mut_evt_put"); err != nil || !pending {
		t.Fatalf("EntityJournalPending(mut_evt_put)=(%v, %v), want (true, nil)", pending, err)
	}

	// Wrong revision must fail closed without touching indexes.
	delJournal := json.RawMessage(`{"op":"delete","id":"` + id + `"}`)
	if err := env.entities.RemoveWithJournal(ctx, domain.KindEvent, id, 1, "mut_evt_del_bad", delJournal, time.Minute, lifecycle); !errors.Is(err, ErrRevisionMismatch) {
		t.Fatalf("RemoveWithJournal bad rev err=%v, want ErrRevisionMismatch", err)
	}

	// RemoveWithJournal with matching revision must clean up both secondary indexes and write the journal.
	if err := env.entities.RemoveWithJournal(ctx, domain.KindEvent, id, 2, "mut_evt_del", delJournal, time.Minute, lifecycle); err != nil {
		t.Fatalf("RemoveWithJournal: %v", err)
	}
	if ids, _, err := env.entities.ListEventFilterIDs(ctx, EventFilterIndex{Kind: EventFilterType, EventType: "attempt.completed"}, "", 10); err != nil || len(ids) != 0 {
		t.Fatalf("type index after RemoveWithJournal=(%v, %v), want empty", ids, err)
	}
	if ids, _, err := env.entities.ListEventFilterIDs(ctx, EventFilterIndex{Kind: EventFilterJob, JobID: jobB}, "", 10); err != nil || len(ids) != 0 {
		t.Fatalf("job index after RemoveWithJournal=(%v, %v), want empty", ids, err)
	}
	if pending, err := env.entities.EntityJournalPending(ctx, domain.KindEvent, "mut_evt_del"); err != nil || !pending {
		t.Fatalf("EntityJournalPending(mut_evt_del)=(%v, %v), want (true, nil)", pending, err)
	}
}

func TestEventArrivalIndexTracksOutOfOrderCreatesAndRemoves(t *testing.T) {
	env := newControlTestEnv(t, 1)
	ctx := context.Background()

	seq0, err := env.entities.LatestEventArrivalSeq(ctx)
	if err != nil || seq0 != 0 {
		t.Fatalf("initial LatestEventArrivalSeq=(%d, %v), want (0, nil)", seq0, err)
	}
	latest0, err := env.entities.LatestEventID(ctx)
	if err != nil || latest0 != "" {
		t.Fatalf("initial LatestEventID=(%q, %v), want (\"\", nil)", latest0, err)
	}

	// Create events with non-monotonic IDs (high ID first, then lower-sorting ID).
	idHigh := "evt_01J00000000000000000000999"
	idLow := "evt_01J00000000000000000000001"
	idMid := "evt_01J00000000000000000000500"
	for _, id := range []string{idHigh, idLow, idMid} {
		if err := env.entities.Create(ctx, domain.KindEvent, makeTestEventPayload(t, id, "attempt.completed", "job_arr")); err != nil {
			t.Fatalf("Create(%s): %v", id, err)
		}
	}

	seqAfter, err := env.entities.LatestEventArrivalSeq(ctx)
	if err != nil || seqAfter != 3 {
		t.Fatalf("LatestEventArrivalSeq=(%d, %v), want (3, nil)", seqAfter, err)
	}
	latestAfter, err := env.entities.LatestEventID(ctx)
	if err != nil || latestAfter != idHigh {
		t.Fatalf("LatestEventID=(%q, %v), want (%q, nil)", latestAfter, err, idHigh)
	}

	// Paginate arrivals strictly in insertion order (idHigh -> idLow -> idMid).
	page1, cursor1, err := env.entities.ScanEventArrivals(ctx, 0, 2)
	if err != nil || !slices.Equal(page1, []string{idHigh, idLow}) || cursor1 != 2 {
		t.Fatalf("ScanEventArrivals(0,2)=(%v, %d, %v), want ([%s %s], 2, nil)", page1, cursor1, err, idHigh, idLow)
	}
	page2, cursor2, err := env.entities.ScanEventArrivals(ctx, cursor1, 2)
	if err != nil || !slices.Equal(page2, []string{idMid}) || cursor2 != 3 {
		t.Fatalf("ScanEventArrivals(2,2)=(%v, %d, %v), want ([%s], 3, nil)", page2, cursor2, err, idMid)
	}
	empty, cursor3, err := env.entities.ScanEventArrivals(ctx, cursor2, 2)
	if err != nil || len(empty) != 0 || cursor3 != 3 {
		t.Fatalf("ScanEventArrivals(3,2)=(%v, %d, %v), want ([], 3, nil)", empty, cursor3, err)
	}

	// Remove cleans up the arrival index member.
	if err := env.entities.Remove(ctx, domain.KindEvent, idLow, 1); err != nil {
		t.Fatalf("Remove(%s): %v", idLow, err)
	}
	remaining, _, err := env.entities.ScanEventArrivals(ctx, 0, 10)
	if err != nil || !slices.Equal(remaining, []string{idHigh, idMid}) {
		t.Fatalf("ScanEventArrivals after remove=(%v, %v), want [%s %s]", remaining, err, idHigh, idMid)
	}

	// Invalid bounds return ErrBadInput.
	if _, _, err := env.entities.ScanEventArrivals(ctx, -1, 10); !errors.Is(err, ErrBadInput) {
		t.Fatalf("negative afterSeq err=%v, want ErrBadInput", err)
	}
	if _, _, err := env.entities.ScanEventArrivals(ctx, 0, 0); !errors.Is(err, ErrBadInput) {
		t.Fatalf("zero limit err=%v, want ErrBadInput", err)
	}
}

func TestBackfillEventArrivalIndexIdempotentAndPreservesExistingSeq(t *testing.T) {
	env := newControlTestEnv(t, 1)
	ctx := context.Background()

	idLegacy1 := "evt_01J00000000000000000000021"
	idLegacy2 := "evt_01J00000000000000000000022"
	idNew := "evt_01J00000000000000000000020"

	idxKey, err := EntityIndexKey(domain.KindEvent)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{idLegacy1, idLegacy2} {
		entKey, err := EntitySlotKey(domain.KindEvent, id)
		if err != nil {
			t.Fatal(err)
		}
		lifeKey, err := EntityLifecycleKey(domain.KindEvent, id)
		if err != nil {
			t.Fatal(err)
		}
		if err := env.entities.createEntityDoc(ctx, entKey, idxKey, lifeKey, "", id, makeTestEventPayload(t, id, "attempt.completed", "job_legacy")); err != nil {
			t.Fatalf("seed legacy event %s: %v", id, err)
		}
	}
	// Create one new event via Create so it already has seq=1 before backfill.
	if err := env.entities.Create(ctx, domain.KindEvent, makeTestEventPayload(t, idNew, "attempt.completed", "job_new")); err != nil {
		t.Fatalf("Create(%s): %v", idNew, err)
	}

	completed, err := env.entities.EventArrivalIndexBackfillCompleted(ctx)
	if err != nil || completed {
		t.Fatalf("before backfill completed=(%v, %v), want (false, nil)", completed, err)
	}
	if _, err := env.entities.BackfillEventArrivalIndex(ctx, 0); !errors.Is(err, ErrBadInput) {
		t.Fatalf("scanLimit=0 err=%v, want ErrBadInput", err)
	}

	report, err := env.entities.BackfillEventArrivalIndex(ctx, 2)
	if err != nil {
		t.Fatalf("BackfillEventArrivalIndex: %v", err)
	}
	if report.AlreadyCompleted || report.ScannedEvents != 3 || report.IndexedEvents != 2 {
		t.Fatalf("unexpected arrival backfill report: %+v", report)
	}
	completed, err = env.entities.EventArrivalIndexBackfillCompleted(ctx)
	if err != nil || !completed {
		t.Fatalf("after backfill completed=(%v, %v), want (true, nil)", completed, err)
	}

	entries, err := env.entities.ScanEventArrivalEntries(ctx, 0, 10)
	if err != nil {
		t.Fatalf("ScanEventArrivalEntries: %v", err)
	}
	want := []EventArrivalEntry{
		{ID: idNew, Seq: 1},
		{ID: idLegacy1, Seq: 2},
		{ID: idLegacy2, Seq: 3},
	}
	if !slices.Equal(entries, want) {
		t.Fatalf("entries=%+v, want %+v", entries, want)
	}

	// Second call is an idempotent no-op.
	second, err := env.entities.BackfillEventArrivalIndex(ctx, 2)
	if err != nil || !second.AlreadyCompleted || second.ScannedEvents != 0 || second.IndexedEvents != 0 {
		t.Fatalf("second BackfillEventArrivalIndex=(%+v, %v), want AlreadyCompleted", second, err)
	}

	// Corrupt completion marker fails closed.
	c, err := env.pin.Cmdable(ctx, EventArrivalIndexBackfillCompleteKey())
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Set(ctx, EventArrivalIndexBackfillCompleteKey(), "bogus", 0).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := env.entities.EventArrivalIndexBackfillCompleted(ctx); !errors.Is(err, ErrBadInput) {
		t.Fatalf("corrupt marker err=%v, want ErrBadInput", err)
	}
}
