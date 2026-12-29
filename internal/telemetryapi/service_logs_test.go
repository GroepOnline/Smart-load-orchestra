package telemetryapi

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"strconv"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func newRedisBackedLogService(t testing.TB, pageLimit int, logHash map[string]string) (*Service, *fakeRedisCounts) {
	t.Helper()
	return newRedisBackedLogServiceWithMeta(t, pageLimit, nil, logHash)
}

func newRedisBackedLogServiceWithMeta(t testing.TB, pageLimit int, attHash, logHash map[string]string) (*Service, *fakeRedisCounts) {
	t.Helper()
	key, err := redisstore.PoolAttemptKey("pool_1", "att_1")
	if err != nil {
		t.Fatal(err)
	}
	counts := &fakeRedisCounts{}
	values := map[string]map[string]string{
		key + ":logs": logHash,
	}
	if attHash != nil {
		values[key] = attHash
	}
	slots := fakeSlots{
		values: values,
		counts: counts,
	}
	logs, ledger, err := NewRedisReadModel(slots)
	if err != nil {
		t.Fatal(err)
	}
	entities := newMemEntities()
	if tt, ok := t.(*testing.T); ok {
		seed(tt, entities)
	} else {
		now := time.UnixMilli(1700000000000).UTC()
		env := domain.Envelope{SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now}
		sysEnv := env
		sysEnv.ID = "sys_1"
		jobEnv := env
		jobEnv.ID = "job_1"
		attEnv := env
		attEnv.ID = "att_1"
		sysRaw, _ := json.Marshal(domain.System{Envelope: sysEnv, PoolID: "pool_1", Status: domain.SystemOnline})
		jobRaw, _ := json.Marshal(domain.Job{Envelope: jobEnv, PoolID: "pool_1", State: domain.JobRunning})
		attRaw, _ := json.Marshal(domain.Attempt{Envelope: attEnv, JobID: "job_1", SystemID: "sys_1"})
		_ = entities.Create(context.Background(), domain.KindSystem, sysRaw)
		_ = entities.Create(context.Background(), domain.KindJob, jobRaw)
		_ = entities.Create(context.Background(), domain.KindAttempt, attRaw)
	}
	svc, err := NewService(Config{
		PageLimit:                   pageLimit,
		MaxFilteredEventScanBatches: 16,
		TicketTTL:                   time.Minute,
		TicketTenant:                "telemetry",
		StreamPollInterval:          time.Millisecond,
		MutationIdempotencyTTL:      time.Minute,
		MaxBodyBytes:                1 << 20,
	}, Dependencies{
		Entities:    entities,
		Logs:        logs,
		Ledger:      ledger,
		Tickets:     &memTickets{},
		Idempotency: &memIdem{},
		Clock:       fixedClock{},
	})
	if err != nil {
		t.Fatal(err)
	}
	return svc, counts
}

func TestAttemptLogsBoundedHMGETContiguousMultiPage(t *testing.T) {
	hash := map[string]string{}
	for i := range 7 {
		hash[strconv.Itoa(i)] = "line-" + strconv.Itoa(i)
	}
	svc, counts := newRedisBackedLogServiceWithMeta(t, 2, map[string]string{"log_max_offset": "6"}, hash)
	ctx := context.Background()

	var cursor *string
	var collected []telemetryhttp.LogRecord
	for pageNum := range 4 {
		p, err := svc.GetAttemptLogs(ctx, "att_1", cursor)
		if err != nil {
			t.Fatalf("page %d: %v", pageNum, err)
		}
		collected = append(collected, p.Items...)
		if pageNum < 3 {
			if len(p.Items) != 2 || p.Next == nil {
				t.Fatalf("page %d: got items=%d next=%v", pageNum, len(p.Items), p.Next)
			}
			if counts.hGet != 0 || counts.hGetAll != 0 || counts.hLen != 0 {
				t.Fatalf("page %d: expected zero HGet/HGetAll/HLen on non-terminal page, got %+v", pageNum, counts)
			}
		} else {
			if len(p.Items) != 1 || p.Next != nil {
				t.Fatalf("final page: got items=%d next=%v", len(p.Items), p.Next)
			}
			if counts.hGet != 1 || counts.hGetAll != 0 || counts.hLen != 0 {
				t.Fatalf("final page: expected single HGet and zero HGetAll/HLen, got %+v", counts)
			}
		}
		cursor = p.Next
	}
	if len(collected) != 7 {
		t.Fatalf("collected %d items, want 7", len(collected))
	}
	for i, rec := range collected {
		if rec.Offset != i || rec.Message != "line-"+strconv.Itoa(i) {
			t.Fatalf("item %d = %#v", i, rec)
		}
	}
	if counts.hMGet != 4 {
		t.Fatalf("hMGet=%d, want 4", counts.hMGet)
	}

	tailCursor := "6"
	for poll := range 2 {
		p, err := svc.GetAttemptLogs(ctx, "att_1", &tailCursor)
		if err != nil {
			t.Fatalf("tail poll %d: %v", poll, err)
		}
		if p.Items == nil || len(p.Items) != 0 || p.Next != nil {
			t.Fatalf("tail poll %d: got %#v", poll, p)
		}
		if counts.hGetAll != 0 || counts.hLen != 0 {
			t.Fatalf("tail poll %d: expected zero HGetAll/HLen, got %+v", poll, counts)
		}
	}
	if counts.hMGet != 6 || counts.hGet != 3 {
		t.Fatalf("after tail polls: got %+v, want hMGet=6 hGet=3", counts)
	}
}

func TestAttemptLogsBoundedHMGETEmptyAndSinglePage(t *testing.T) {
	ctx := context.Background()

	t.Run("empty", func(t *testing.T) {
		svc, counts := newRedisBackedLogService(t, 2, map[string]string{})
		p, err := svc.GetAttemptLogs(ctx, "att_1", nil)
		if err != nil {
			t.Fatal(err)
		}
		if p.Items == nil || len(p.Items) != 0 || p.Next != nil {
			t.Fatalf("empty page=%#v", p)
		}
		if counts.hGetAll != 0 || counts.hLen != 1 || counts.hMGet != 1 {
			t.Fatalf("counts=%+v", counts)
		}
	})

	t.Run("single partial page", func(t *testing.T) {
		svc, counts := newRedisBackedLogService(t, 3, map[string]string{"0": "a", "1": "b"})
		p, err := svc.GetAttemptLogs(ctx, "att_1", nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(p.Items) != 2 || p.Next != nil || p.Items[0].Message != "a" || p.Items[1].Message != "b" {
			t.Fatalf("single partial page=%#v", p)
		}
		if counts.hGetAll != 0 || counts.hLen != 1 || counts.hMGet != 1 {
			t.Fatalf("counts=%+v", counts)
		}
	})

	t.Run("single exact page", func(t *testing.T) {
		svc, counts := newRedisBackedLogService(t, 2, map[string]string{"0": "a", "1": "b"})
		p, err := svc.GetAttemptLogs(ctx, "att_1", nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(p.Items) != 2 || p.Next != nil || p.Items[0].Offset != 0 || p.Items[1].Offset != 1 {
			t.Fatalf("single exact page=%#v", p)
		}
		if counts.hGetAll != 0 || counts.hLen != 1 || counts.hMGet != 1 {
			t.Fatalf("counts=%+v", counts)
		}
	})
}

func TestAttemptLogsSparseAndNonNumericFallback(t *testing.T) {
	ctx := context.Background()
	hash := map[string]string{
		"0":     "zero",
		"2":     "two",
		"5":     "five",
		"10":    "ten",
		"meta":  "ignored",
		"-1":    "negative",
		"bogus": "nope",
	}

	for _, tc := range []struct {
		name             string
		attHash          map[string]string
		tailExpectHGetAl int
	}{
		{"without log_max_offset", nil, 3},
		{"with log_max_offset", map[string]string{"log_max_offset": "10"}, 2},
		{"with malformed log_max_offset", map[string]string{"log_max_offset": "not-an-int"}, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc, counts := newRedisBackedLogServiceWithMeta(t, 2, tc.attHash, hash)

			p1, err := svc.GetAttemptLogs(ctx, "att_1", nil)
			if err != nil || len(p1.Items) != 2 || p1.Next == nil || *p1.Next != "2" {
				t.Fatalf("page1=%#v err=%v", p1, err)
			}
			if p1.Items[0].Offset != 0 || p1.Items[1].Offset != 2 {
				t.Fatalf("page1 items=%#v", p1.Items)
			}

			p2, err := svc.GetAttemptLogs(ctx, "att_1", p1.Next)
			if err != nil || len(p2.Items) != 2 || p2.Next != nil {
				t.Fatalf("page2=%#v err=%v", p2, err)
			}
			if p2.Items[0].Offset != 5 || p2.Items[1].Offset != 10 {
				t.Fatalf("page2 items=%#v", p2.Items)
			}
			if counts.hGetAll != 2 {
				t.Fatalf("expected 2 fallback HGetAll calls for sparse log, got %d", counts.hGetAll)
			}

			tailCursor := "10"
			p3, err := svc.GetAttemptLogs(ctx, "att_1", &tailCursor)
			if err != nil || p3.Items == nil || len(p3.Items) != 0 || p3.Next != nil {
				t.Fatalf("tail=%#v err=%v", p3, err)
			}
			if counts.hGetAll != tc.tailExpectHGetAl {
				t.Fatalf("after tail poll: hGetAll=%d, want %d", counts.hGetAll, tc.tailExpectHGetAl)
			}
		})
	}

	t.Run("expired logs hash with log_max_offset", func(t *testing.T) {
		svc, counts := newRedisBackedLogServiceWithMeta(t, 2, map[string]string{"log_max_offset": "5"}, map[string]string{})
		pastCursor := "5"
		p, err := svc.GetAttemptLogs(ctx, "att_1", &pastCursor)
		if err != nil || p.Items == nil || len(p.Items) != 0 || p.Next != nil {
			t.Fatalf("past max=%#v err=%v", p, err)
		}
		if counts.hLen != 0 || counts.hGetAll != 0 {
			t.Fatalf("past max expected zero HLen/HGetAll, got %+v", counts)
		}
		beforeCursor := "2"
		p, err = svc.GetAttemptLogs(ctx, "att_1", &beforeCursor)
		if err != nil || p.Items == nil || len(p.Items) != 0 || p.Next != nil {
			t.Fatalf("before max=%#v err=%v", p, err)
		}
		if counts.hLen != 1 || counts.hGetAll != 0 {
			t.Fatalf("before max expected HLen=1 HGetAll=0, got %+v", counts)
		}
	})
}

func TestAttemptLogsCursorValidationAndOverflowGuards(t *testing.T) {
	ctx := context.Background()

	t.Run("invalid cursor fails fast without querying Valkey", func(t *testing.T) {
		svc, counts := newRedisBackedLogService(t, 2, map[string]string{"0": "zero"})
		for _, bad := range []string{"abc", "-1", "99999999999999999999999"} {
			c := bad
			if _, err := svc.GetAttemptLogs(ctx, "att_1", &c); !errors.Is(err, ErrBadRequest) {
				t.Fatalf("cursor=%q err=%v, want ErrBadRequest", bad, err)
			}
		}
		if counts.hMGet != 0 || counts.hLen != 0 || counts.hGetAll != 0 {
			t.Fatalf("expected zero Valkey calls on invalid cursor, got %+v", counts)
		}
	})

	t.Run("missing attempt keeps ErrNotFound precedence over bad cursor", func(t *testing.T) {
		svc, counts := newRedisBackedLogService(t, 2, map[string]string{"0": "zero"})
		bad := "not-a-number"
		if _, err := svc.GetAttemptLogs(ctx, "att_missing", &bad); !errors.Is(err, ErrNotFound) {
			t.Fatalf("err=%v, want ErrNotFound", err)
		}
		if counts.hMGet != 0 || counts.hLen != 0 || counts.hGetAll != 0 {
			t.Fatalf("expected zero Valkey calls on missing attempt, got %+v", counts)
		}
	})

	t.Run("MaxInt64 cursor returns empty without overflow", func(t *testing.T) {
		svc, counts := newRedisBackedLogService(t, 20, map[string]string{
			"0":                                  "zero",
			strconv.FormatInt(math.MaxInt64, 10): "max",
		})
		maxCursor := strconv.FormatInt(math.MaxInt64, 10)
		p, err := svc.GetAttemptLogs(ctx, "att_1", &maxCursor)
		if err != nil {
			t.Fatal(err)
		}
		if p.Items == nil || len(p.Items) != 0 || p.Next != nil {
			t.Fatalf("max cursor page=%#v", p)
		}
		if counts.hMGet != 0 || counts.hLen != 0 || counts.hGetAll != 0 {
			t.Fatalf("expected zero Valkey calls at MaxInt64, got %+v", counts)
		}
	})

	t.Run("near MaxInt cursor clamps HMGet range without wrapping negative", func(t *testing.T) {
		maxStr := strconv.Itoa(math.MaxInt)
		prevStr := strconv.Itoa(math.MaxInt - 1)
		svc, counts := newRedisBackedLogService(t, 20, map[string]string{
			prevStr: "almost",
			maxStr:  "last",
		})
		cursor := strconv.Itoa(math.MaxInt - 2)
		p, err := svc.GetAttemptLogs(ctx, "att_1", &cursor)
		if err != nil {
			t.Fatal(err)
		}
		if len(p.Items) != 2 || p.Next != nil {
			t.Fatalf("near-max page=%#v", p)
		}
		if p.Items[0].Offset != math.MaxInt-1 || p.Items[0].Message != "almost" ||
			p.Items[1].Offset != math.MaxInt || p.Items[1].Message != "last" {
			t.Fatalf("near-max items=%#v", p.Items)
		}
		if counts.hMGet != 1 || counts.hLen != 0 || counts.hGetAll != 0 {
			t.Fatalf("expected single HMGet and zero fallback, got %+v", counts)
		}
	})

	t.Run("offsets exceeding MaxInt are ignored without integer truncation", func(t *testing.T) {
		overflowStr := strconv.FormatUint(uint64(math.MaxInt)+1, 10)
		items, hasMore := paginateLogFields(map[string]string{
			"0":         "ok",
			overflowStr: "overflow",
		}, -1, 10)
		if hasMore || len(items) != 1 || items[0].Offset != 0 || items[0].Message != "ok" {
			t.Fatalf("items=%#v hasMore=%v, want single offset 0 item", items, hasMore)
		}
	})
}

func TestAttemptLogsPageErrorPropagation(t *testing.T) {
	ctx := context.Background()
	errBoom := errors.New("valkey down")
	key, err := redisstore.PoolAttemptKey("pool_1", "att_1")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name  string
		slots fakeSlots
	}{
		{"cmdable", fakeSlots{cmdableErr: errBoom}},
		{"hmget", fakeSlots{hmgetErr: errBoom}},
		{"hget", fakeSlots{values: map[string]map[string]string{key + ":logs": {}}, hgetErr: errBoom}},
		{"hlen", fakeSlots{values: map[string]map[string]string{key + ":logs": {}}, hlenErr: errBoom}},
		{"hgetall", fakeSlots{values: map[string]map[string]string{key + ":logs": {"5": "gap"}}, hgetallErr: errBoom}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logs, _, err := NewRedisReadModel(tc.slots)
			if err != nil {
				t.Fatal(err)
			}
			if _, _, err := logs.AttemptLogsPage(ctx, "pool_1", "att_1", -1, 2); !errors.Is(err, errBoom) {
				t.Fatalf("err=%v, want %v", err, errBoom)
			}
		})
	}
	logs, _, err := NewRedisReadModel(fakeSlots{})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := logs.AttemptLogsPage(ctx, "", "att_1", -1, 2); err == nil {
		t.Fatal("empty poolID accepted")
	}
}

func BenchmarkGetAttemptLogsPagination(b *testing.B) {
	const totalLines = 2000
	const pageLimit = 20
	hash := make(map[string]string, totalLines)
	for i := range totalLines {
		hash[strconv.Itoa(i)] = "log line payload for attempt execution"
	}
	ctx := context.Background()

	b.Run("BoundedHMGET", func(b *testing.B) {
		svc, _ := newRedisBackedLogServiceWithMeta(b, pageLimit, map[string]string{"log_max_offset": strconv.Itoa(totalLines - 1)}, hash)
		b.ResetTimer()
		for range b.N {
			var cursor *string
			read := 0
			for {
				p, err := svc.GetAttemptLogs(ctx, "att_1", cursor)
				if err != nil {
					b.Fatal(err)
				}
				read += len(p.Items)
				if p.Next == nil {
					break
				}
				cursor = p.Next
			}
			if read != totalLines {
				b.Fatalf("read %d, want %d", read, totalLines)
			}
		}
	})

	b.Run("TailPollSteadyState", func(b *testing.B) {
		lastCursor := strconv.Itoa(totalLines - 1)
		svc, counts := newRedisBackedLogServiceWithMeta(b, pageLimit, map[string]string{"log_max_offset": lastCursor}, hash)
		b.ResetTimer()
		for range b.N {
			p, err := svc.GetAttemptLogs(ctx, "att_1", &lastCursor)
			if err != nil {
				b.Fatal(err)
			}
			if len(p.Items) != 0 || p.Next != nil {
				b.Fatalf("unexpected tail page=%#v", p)
			}
		}
		if counts.hGetAll != 0 {
			b.Fatalf("expected zero HGetAll on steady-state tail poll, got %d", counts.hGetAll)
		}
	})

	b.Run("LegacyHGetAll", func(b *testing.B) {
		key, err := redisstore.PoolAttemptKey("pool_1", "att_1")
		if err != nil {
			b.Fatal(err)
		}
		slots := fakeSlots{values: map[string]map[string]string{key + ":logs": hash}}
		logs, _, err := NewRedisReadModel(slots)
		if err != nil {
			b.Fatal(err)
		}
		b.ResetTimer()
		for range b.N {
			after := int64(-1)
			read := 0
			for {
				fields, err := logs.AttemptLogs(ctx, "pool_1", "att_1")
				if err != nil {
					b.Fatal(err)
				}
				items, hasMore := paginateLogFields(fields, after, pageLimit)
				read += len(items)
				if !hasMore || len(items) == 0 {
					break
				}
				after = int64(items[len(items)-1].Offset)
			}
			if read != totalLines {
				b.Fatalf("read %d, want %d", read, totalLines)
			}
		}
	})
}
