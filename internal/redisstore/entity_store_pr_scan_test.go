package redisstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestEntityStorePullRequestCancellationReportRecovery(t *testing.T) {
	f := newFakeServer(t)
	ctx := context.Background()
	cluster := redis.NewClusterClient(&redis.ClusterOptions{
		Addrs: []string{f.Addr},
		ClusterSlots: func(context.Context) ([]redis.ClusterSlot, error) {
			return []redis.ClusterSlot{{Start: 0, End: 16383, Nodes: []redis.ClusterNode{{ID: "n1", Addr: f.Addr}}}}, nil
		},
	})
	t.Cleanup(func() { _ = cluster.Close() })
	entities, err := NewEntityStore(NewClusterPin(cluster), newTestClock(), Pin{Local: 1, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	holder := "pull-request-cancel:job_01KE5Q8600YP1F1M7WM20HANKA"
	if _, err := entities.AcquirePullRequestAdmissionBarrier(ctx, 1001, 7, holder, time.Minute); err != nil {
		t.Fatal(err)
	}
	report := json.RawMessage(`{"scanned":2,"matched":1,"cancelled":1,"job_ids":["job_01KE5Q8600YP1F1M7WM20HANKA"]}`)
	released, err := entities.ReleasePullRequestAdmissionBarrierWithReport(ctx, 1001, 7, holder, report, time.Minute)
	if err != nil || !released {
		t.Fatalf("release=%v err=%v", released, err)
	}
	got, ok, err := entities.LoadPullRequestCancellationReport(ctx, 1001, 7, holder)
	if err != nil || !ok || string(got) != string(report) {
		t.Fatalf("report ok=%v err=%v body=%s", ok, err, got)
	}
	active, err := entities.PullRequestAdmissionBarrierActive(ctx, 1001, 7)
	if err != nil || active {
		t.Fatalf("barrier active=%v err=%v after release", active, err)
	}
	if _, ok, err := entities.LoadPullRequestCancellationReport(ctx, 1001, 7, holder+"x"); err != nil || ok {
		t.Fatalf("foreign holder report ok=%v err=%v", ok, err)
	}
	if released, err := entities.ReleasePullRequestAdmissionBarrier(ctx, 1001, 7, holder); err != nil || released {
		t.Fatalf("repeat plain release released=%v err=%v, want inactive false", released, err)
	}
}

func TestEntityStorePullRequestAdmissionBarrierValidation(t *testing.T) {
	f := newFakeServer(t)
	ctx := context.Background()
	cluster := redis.NewClusterClient(&redis.ClusterOptions{
		Addrs: []string{f.Addr},
		ClusterSlots: func(context.Context) ([]redis.ClusterSlot, error) {
			return []redis.ClusterSlot{{Start: 0, End: 16383, Nodes: []redis.ClusterNode{{ID: "n1", Addr: f.Addr}}}}, nil
		},
	})
	t.Cleanup(func() { _ = cluster.Close() })
	entities, err := NewEntityStore(NewClusterPin(cluster), newTestClock(), Pin{Local: 1, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := entities.AcquirePullRequestAdmissionBarrier(ctx, 0, 7, "holder", time.Minute); !errors.Is(err, ErrBadInput) {
		t.Fatalf("acquire invalid repository err=%v", err)
	}
	if _, err := entities.AcquirePullRequestAdmissionBarrier(ctx, 1001, 7, "", time.Minute); !errors.Is(err, ErrBadInput) {
		t.Fatalf("acquire empty holder err=%v", err)
	}
	if _, err := entities.ReleasePullRequestAdmissionBarrierWithReport(ctx, 1001, 7, "", nil, 0); !errors.Is(err, ErrBadInput) {
		t.Fatalf("release empty holder err=%v", err)
	}
	if _, err := entities.ReleasePullRequestAdmissionBarrierWithReport(ctx, 1001, 7, "holder", json.RawMessage(`{}`), 0); !errors.Is(err, ErrBadInput) {
		t.Fatalf("release report without ttl err=%v", err)
	}
	if _, ok, err := entities.LoadPullRequestCancellationReport(ctx, 1001, 0, "holder"); !errors.Is(err, ErrBadInput) || ok {
		t.Fatalf("load invalid pull ok=%v err=%v", ok, err)
	}
	if _, err := entities.PullRequestAdmissionBarrierActive(ctx, 0, 7); !errors.Is(err, ErrBadInput) {
		t.Fatalf("active invalid repository err=%v", err)
	}
	if _, err := entities.AcquirePullRequestAdmissionBarrier(ctx, 1001, 7, "holder", time.Minute); err != nil {
		t.Fatal(err)
	}
	barrierKey, err := PullRequestAdmissionBarrierKey(1001, 7)
	if err != nil {
		t.Fatal(err)
	}
	if err := cluster.HSet(ctx, barrierKey, "expires_at_ms", "malformed").Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := entities.PullRequestAdmissionBarrierActive(ctx, 1001, 7); !errors.Is(err, ErrAdmissionBarrierHeld) {
		t.Fatalf("malformed barrier expiry err=%v, want fail-closed holder error", err)
	}
}

func TestPullRequestAdmissionBarrierScriptKeyBoundaries(t *testing.T) {
	noop := "{tenant:ctl-job}:pr-cancel:none"
	key, enabled, err := pullRequestAdmissionBarrierScriptKey(json.RawMessage(`{"id":"job_01ARZ3NDEKTSV4RRFFQ69G5FE1"}`))
	if err != nil || enabled || key != noop {
		t.Fatalf("non-pull key=%q enabled=%v err=%v, want noop", key, enabled, err)
	}
	if _, _, err := pullRequestAdmissionBarrierScriptKey(json.RawMessage(`{`)); !errors.Is(err, ErrBadInput) {
		t.Fatalf("malformed payload err=%v", err)
	}
	if _, _, err := pullRequestAdmissionBarrierScriptKey(json.RawMessage(`{"impact":{"repository_id":0,"source_event":{"event_type":"pull_request","pull_number":7}}}`)); !errors.Is(err, ErrBadInput) {
		t.Fatalf("missing repository identity err=%v", err)
	}
	key, enabled, err = pullRequestAdmissionBarrierScriptKey(json.RawMessage(`{"impact":{"repository_id":1001,"source_event":{"event_type":"pull_request","pull_number":7}}}`))
	if err != nil || !enabled || key == noop {
		t.Fatalf("pull key=%q enabled=%v err=%v, want exact barrier", key, enabled, err)
	}
	want, err := PullRequestAdmissionBarrierKey(1001, 7)
	if err != nil {
		t.Fatal(err)
	}
	if key != want {
		t.Fatalf("pull key=%q, want %q", key, want)
	}
}

func TestPullRequestCancellationKeyValidation(t *testing.T) {
	if _, err := PullRequestAdmissionBarrierKey(0, 7); !errors.Is(err, ErrKey) {
		t.Fatalf("barrier zero repository err=%v", err)
	}
	if _, err := PullRequestAdmissionBarrierKey(1001, 9007199254740992); !errors.Is(err, ErrKey) {
		t.Fatalf("barrier unsafe pull err=%v", err)
	}
	if _, err := PullRequestCancellationReportKey(1001, 7, ""); !errors.Is(err, ErrKey) {
		t.Fatalf("report empty holder err=%v", err)
	}
	first, err := PullRequestCancellationReportKey(1001, 7, "holder-a")
	if err != nil {
		t.Fatal(err)
	}
	second, err := PullRequestCancellationReportKey(1001, 7, "holder-b")
	if err != nil {
		t.Fatal(err)
	}
	if first == second {
		t.Fatal("distinct cancellation holders share one report key")
	}
}

type scanRoundTripHook struct {
	roundTrips int64
	commands   int64
}

func (h *scanRoundTripHook) reset() {
	h.roundTrips = 0
	h.commands = 0
}

func (h *scanRoundTripHook) DialHook(next redis.DialHook) redis.DialHook {
	return next
}

func (h *scanRoundTripHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		h.roundTrips++
		h.commands++
		return next(ctx, cmd)
	}
}

func (h *scanRoundTripHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		h.roundTrips++
		h.commands += int64(len(cmds))
		return next(ctx, cmds)
	}
}

func newScanBenchStore(tb testing.TB) (*fakeServer, *redis.Client, *EntityStore, *scanRoundTripHook) {
	tb.Helper()
	f := newFakeServerTB(tb)
	client := redis.NewClient(&redis.Options{Addr: f.Addr})
	tb.Cleanup(func() { _ = client.Close() })
	hook := &scanRoundTripHook{}
	client.AddHook(hook)
	store, err := NewEntityStore(NewStandalonePin(client), newTestClock(), Pin{})
	if err != nil {
		tb.Fatal(err)
	}
	return f, client, store, hook
}

func seedRawEntitiesFast(tb testing.TB, client *redis.Client, kind domain.EntityKind, prefix string, count int, payloadFor func(id string, idx int) string) []string {
	tb.Helper()
	ctx := context.Background()
	idxKey, err := EntityIndexKey(kind)
	if err != nil {
		tb.Fatal(err)
	}
	ids := make([]string, 0, count)
	for start := 0; start < count; start += 256 {
		end := min(start+256, count)
		pipe := client.Pipeline()
		for i := start; i < end; i++ {
			id := fmt.Sprintf("%s_%06d", prefix, i)
			entKey, err := EntitySlotKey(kind, id)
			if err != nil {
				tb.Fatal(err)
			}
			pipe.HSet(ctx, entKey, "id", id, "rev", "1", "payload", payloadFor(id, i))
			pipe.ZAdd(ctx, idxKey, redis.Z{Score: 0, Member: id})
			ids = append(ids, id)
		}
		if _, err := pipe.Exec(ctx); err != nil {
			tb.Fatal(err)
		}
	}
	return ids
}

func TestEntityStoreScanPipelinedParityErrorsAndRoundTrips(t *testing.T) {
	ctx := context.Background()
	f, client, store, hook := newScanBenchStore(t)

	// Seed 300 valid pools (> maxJobBatchLoadChunk), plus 2 stale index entries and 1 invalid key member.
	const totalValid = maxJobBatchLoadChunk + 44
	wantIDs := seedRawEntitiesFast(t, client, domain.KindPool, "polp", totalValid, func(id string, _ int) string {
		return fmt.Sprintf(`{"id":%q,"revision":1}`, id)
	})
	idxKey, err := EntityIndexKey(domain.KindPool)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.ZAdd(ctx, idxKey,
		redis.Z{Score: 0, Member: "polp_000010_stale"},
		redis.Z{Score: 0, Member: "polp_000270_stale"},
		redis.Z{Score: 0, Member: "polp_{bad}"},
	).Err(); err != nil {
		t.Fatal(err)
	}

	// Single large scan (> maxJobBatchLoadChunk) returns all 300 valid IDs in order and skips stale/invalid entries.
	hook.reset()
	gotAll, next, err := store.Scan(ctx, domain.KindPool, "", totalValid)
	if err != nil {
		t.Fatalf("Scan(all): %v", err)
	}
	if next != "" {
		t.Fatalf("Scan(all) next = %q, want empty", next)
	}
	if len(gotAll) != totalValid {
		t.Fatalf("Scan(all) len = %d, want %d", len(gotAll), totalValid)
	}
	for i, raw := range gotAll {
		id, err := extractPayloadID(raw)
		if err != nil || id != wantIDs[i] {
			t.Fatalf("Scan(all)[%d] id=%q err=%v, want %q", i, id, err, wantIDs[i])
		}
	}
	if hook.roundTrips > 10 {
		t.Fatalf("Scan(%d) used %d round-trips, want pipelined <= 10", totalValid, hook.roundTrips)
	}

	// Paginated scan with limit=100 matches exact ordering and cursor handoff.
	const pageLimit = 100
	var pagedIDs []string
	cursor := ""
	pages := 0
	for {
		raws, nextCur, err := store.Scan(ctx, domain.KindPool, cursor, pageLimit)
		if err != nil {
			t.Fatalf("paged Scan page %d: %v", pages, err)
		}
		pages++
		for _, raw := range raws {
			id, err := extractPayloadID(raw)
			if err != nil {
				t.Fatal(err)
			}
			pagedIDs = append(pagedIDs, id)
		}
		if nextCur == "" {
			break
		}
		cursor = nextCur
	}
	wantPages := (totalValid + pageLimit - 1) / pageLimit
	if pages != wantPages || len(pagedIDs) != totalValid {
		t.Fatalf("paged scan pages=%d len=%d, want %d and %d", pages, len(pagedIDs), wantPages, totalValid)
	}
	for i := range wantIDs {
		if pagedIDs[i] != wantIDs[i] {
			t.Fatalf("pagedIDs[%d] = %q, want %q", i, pagedIDs[i], wantIDs[i])
		}
	}

	// Scan inspects the limit+1 document to determine next cursor, and stops before inspecting later malformed records.
	fourthKey, err := EntitySlotKey(domain.KindPool, wantIDs[3])
	if err != nil {
		t.Fatal(err)
	}
	if err := client.HSet(ctx, fourthKey, "rev", "not-a-number").Err(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.Scan(ctx, domain.KindPool, "", 3); err == nil || !strings.Contains(err.Error(), "invalid revision") {
		t.Fatalf("Scan(limit=3) with malformed limit+1 doc = %v, want invalid revision", err)
	}
	if err := client.HSet(ctx, fourthKey, "rev", "1").Err(); err != nil {
		t.Fatal(err)
	}
	badLateID := wantIDs[5]
	badLateKey, err := EntitySlotKey(domain.KindPool, badLateID)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.HSet(ctx, badLateKey, "rev", "not-a-number").Err(); err != nil {
		t.Fatal(err)
	}
	earlyItems, earlyNext, err := store.Scan(ctx, domain.KindPool, "", 3)
	if err != nil {
		t.Fatalf("Scan(limit=3) before later malformed key failed: %v", err)
	}
	if len(earlyItems) != 3 || earlyNext != wantIDs[2] {
		t.Fatalf("Scan(limit=3) len=%d next=%q, want 3 and %q", len(earlyItems), earlyNext, wantIDs[2])
	}

	// Earlier malformed error in the chunk beats a later Redis read error in the same chunk.
	errReadKey, err := EntitySlotKey(domain.KindPool, wantIDs[7])
	if err != nil {
		t.Fatal(err)
	}
	f.Mu.Lock()
	f.CommandError = func(args []string) *replyError {
		if len(args) >= 2 && strings.EqualFold(args[0], "HMGET") && args[1] == errReadKey {
			return errReply("ERR injected read failure")
		}
		return nil
	}
	f.Mu.Unlock()
	if _, _, err := store.Scan(ctx, domain.KindPool, "", 10); err == nil || !strings.Contains(err.Error(), "invalid revision") {
		t.Fatalf("Scan with earlier malformed + later read error = %v, want invalid revision", err)
	}

	// Repair the malformed key so the injected Redis read error is now the first error in ID order.
	if err := client.HSet(ctx, badLateKey, "rev", "1").Err(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.Scan(ctx, domain.KindPool, "", 10); err == nil || !strings.Contains(err.Error(), "injected read failure") {
		t.Fatalf("Scan with read error = %v, want injected read failure", err)
	}
	f.Mu.Lock()
	f.CommandError = nil
	f.Mu.Unlock()
}

func TestEntityStoreScanChunkBoundsRemainingHMGet(t *testing.T) {
	ctx := context.Background()
	_, client, store, hook := newScanBenchStore(t)

	// Seed 50 valid pools plus 2 stale index entries inside the first 21 lexicographical members.
	seedRawEntitiesFast(t, client, domain.KindPool, "polb", 50, func(id string, _ int) string {
		return fmt.Sprintf(`{"id":%q,"revision":1}`, id)
	})
	idxKey, err := EntityIndexKey(domain.KindPool)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.ZAdd(ctx, idxKey,
		redis.Z{Score: 0, Member: "polb_000005_stale"},
		redis.Z{Score: 0, Member: "polb_000006_stale"},
	).Err(); err != nil {
		t.Fatal(err)
	}

	// Limit=1 only issues 1 ZRANGE + 2 HMGet commands (not a full maxJobBatchLoadChunk).
	hook.reset()
	gotOne, nextOne, err := store.Scan(ctx, domain.KindPool, "", 1)
	if err != nil || len(gotOne) != 1 || nextOne == "" {
		t.Fatalf("Scan(limit=1) = len=%d next=%q err=%v", len(gotOne), nextOne, err)
	}
	if hook.commands > 3 {
		t.Fatalf("Scan(limit=1) issued %d commands, want <= 3 (1 ZRANGE + 2 HMGet)", hook.commands)
	}

	// Limit=20: first ZRANGE(21) returns 19 valid + 2 stale (21 HMGet), leaving only 2 needed on batch 2.
	// Second ZRANGE(21) must only pipeline 2 HMGet commands instead of 21.
	hook.reset()
	gotPage, nextPage, err := store.Scan(ctx, domain.KindPool, "", 20)
	if err != nil || len(gotPage) != 20 || nextPage == "" {
		t.Fatalf("Scan(limit=20) = len=%d next=%q err=%v", len(gotPage), nextPage, err)
	}
	// Expected: 2 ZRANGE + 21 HMGet (batch 1) + 2 HMGet (batch 2) = 25 commands (vs 44 without remaining cap).
	if hook.commands > 26 {
		t.Fatalf("Scan(limit=20 with 2 stale) issued %d commands, want <= 26 (bounded to remaining needed HMGet)", hook.commands)
	}
}

func TestEntityStoreScanRoundTripReductionAt1000Jobs(t *testing.T) {
	ctx := context.Background()
	_, client, store, hook := newScanBenchStore(t)
	const totalJobs = 1024
	seedRawEntitiesFast(t, client, domain.KindJob, "job", totalJobs, func(id string, _ int) string {
		return fmt.Sprintf(`{"id":%q,"revision":1,"state":"succeeded"}`, id)
	})

	hook.reset()
	cursor := ""
	total := 0
	for {
		raws, next, err := store.Scan(ctx, domain.KindJob, cursor, 256)
		if err != nil {
			t.Fatalf("Scan: %v", err)
		}
		total += len(raws)
		if next == "" {
			break
		}
		cursor = next
	}
	if total != totalJobs {
		t.Fatalf("scanned %d jobs, want %d", total, totalJobs)
	}
	// Serial loadDoc would issue > 1024 round-trips; pipelined scan with limit=256 uses <= 16.
	if hook.roundTrips > 16 {
		t.Fatalf("pipelined Scan of %d jobs took %d round-trips, want <= 16", totalJobs, hook.roundTrips)
	}
}

func BenchmarkEntityStoreScan_1000Jobs(b *testing.B) {
	const (
		totalJobs     = 1000
		queuedJobs    = 5
		onlineSystems = 10
	)
	ctx := context.Background()
	_, client, store, hook := newScanBenchStore(b)
	seedRawEntitiesFast(b, client, domain.KindSystem, "sys", onlineSystems, func(id string, _ int) string {
		return fmt.Sprintf(`{"id":%q,"revision":1,"pool_id":"pool_1","status":"online"}`, id)
	})
	jobIDs := seedRawEntitiesFast(b, client, domain.KindJob, "job", totalJobs, func(id string, idx int) string {
		state := domain.JobSucceeded
		if idx < queuedJobs {
			state = domain.JobQueued
		}
		return fmt.Sprintf(`{"id":%q,"revision":1,"state":%q}`, id, state)
	})
	queuedIdxKey, err := JobStateIndexKey(domain.JobQueued)
	if err != nil {
		b.Fatal(err)
	}
	for _, id := range jobIDs[:queuedJobs] {
		if err := client.ZAdd(ctx, queuedIdxKey, redis.Z{Score: 0, Member: id}).Err(); err != nil {
			b.Fatal(err)
		}
	}

	b.Run("Before_SerialLoadDoc_Page20", func(b *testing.B) {
		jobIdxKey, err := EntityIndexKey(domain.KindJob)
		if err != nil {
			b.Fatal(err)
		}
		c, err := store.pin.Cmdable(ctx, jobIdxKey)
		if err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		hook.reset()
		for range b.N {
			cur := ""
			count := 0
			for {
				start := "-"
				if cur != "" {
					start = "(" + cur
				}
				ids, err := c.ZRangeArgs(ctx, redis.ZRangeArgs{
					Key:   jobIdxKey,
					Start: start,
					Stop:  "+",
					ByLex: true,
					Count: 21,
				}).Result()
				if err != nil {
					b.Fatal(err)
				}
				if len(ids) == 0 {
					break
				}
				loaded := 0
				lastID := ""
				for _, id := range ids {
					cur = id
					entKey, err := EntitySlotKey(domain.KindJob, id)
					if err != nil {
						continue
					}
					raw, _, err := store.loadDoc(ctx, entKey)
					if err != nil {
						b.Fatal(err)
					}
					if loaded == 20 {
						cur = lastID
						break
					}
					var job domain.Job
					if json.Unmarshal(raw, &job) == nil && job.State == domain.JobQueued {
						count++
					}
					lastID = id
					loaded++
				}
				if len(ids) < 21 {
					break
				}
			}
			if count != queuedJobs {
				b.Fatalf("count = %d, want %d", count, queuedJobs)
			}
		}
		b.ReportMetric(float64(hook.roundTrips)/float64(b.N), "roundtrips/op")
		b.ReportMetric(float64(hook.commands)/float64(b.N), "cmds/op")
	})

	b.Run("After_PipelinedScan_1000Jobs_Limit256", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		hook.reset()
		for range b.N {
			cursor := ""
			seen := 0
			for {
				raws, next, err := store.Scan(ctx, domain.KindJob, cursor, 256)
				if err != nil {
					b.Fatal(err)
				}
				seen += len(raws)
				if next == "" {
					break
				}
				cursor = next
			}
			if seen != totalJobs {
				b.Fatalf("seen = %d, want %d", seen, totalJobs)
			}
		}
		b.ReportMetric(float64(hook.roundTrips)/float64(b.N), "roundtrips/op")
		b.ReportMetric(float64(hook.commands)/float64(b.N), "cmds/op")
	})

	b.Run("After_Overview_PipelinedSystems_And_ZCardQueued", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		hook.reset()
		for range b.N {
			raws, next, err := store.Scan(ctx, domain.KindSystem, "", 256)
			if err != nil || next != "" || len(raws) != onlineSystems {
				b.Fatalf("systems scan len=%d next=%q err=%v", len(raws), next, err)
			}
			counts, err := store.JobFilterIndexCardinalities(ctx, []JobFilterIndex{
				{Kind: JobFilterState, State: domain.JobQueued},
			})
			if err != nil || len(counts) != 1 || counts[0] != queuedJobs {
				b.Fatalf("queued cardinality counts=%v err=%v", counts, err)
			}
		}
		b.ReportMetric(float64(hook.roundTrips)/float64(b.N), "roundtrips/op")
		b.ReportMetric(float64(hook.commands)/float64(b.N), "cmds/op")
	})
}
