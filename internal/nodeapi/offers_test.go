package nodeapi

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/coder/websocket"
	"github.com/redis/go-redis/v9"
)

func seedClaimedPoolAttempts(tb testing.TB, env *nodeTestEnv, poolID string, count int) {
	tb.Helper()
	ctx := context.Background()
	busySys := env.createSystemInPool(tb, domain.SystemOnline, poolID)
	sysKey, err := redisstore.PoolSystemKey(poolID, busySys)
	if err != nil {
		tb.Fatal(err)
	}
	env.fake.mu.Lock()
	env.fake.hash(sysKey)["max_concurrency"] = strconv.Itoa(count + 10)
	env.fake.hash(sysKey)["available_slots"] = strconv.Itoa(count + 10)
	env.fake.hash(sysKey)["capacity_cpu_millis"] = strconv.Itoa((count + 10) * 1000)
	env.fake.hash(sysKey)["cpu_millis"] = strconv.Itoa((count + 10) * 1000)
	env.fake.hash(sysKey)["capacity_memory_bytes"] = strconv.Itoa((count + 10) * 1024)
	env.fake.hash(sysKey)["memory_bytes"] = strconv.Itoa((count + 10) * 1024)
	env.fake.mu.Unlock()

	for i := range count {
		attID := fmt.Sprintf("att_active_%03d", i)
		jobID := fmt.Sprintf("job_active_%03d", i)
		offerTestAttempt(tb, env.store, poolID, busySys, attID, jobID)
		if _, _, err := env.store.ClaimAttempt(ctx, poolID, busySys, attID, time.Minute, redisstore.Pin{}); err != nil {
			tb.Fatalf("claim active attempt %d: %v", i, err)
		}
	}
}

func TestOfferedAttemptsIdleRunnerConstantValkeyRPCs(t *testing.T) {
	ctx := context.Background()
	for _, activeCount := range []int{10, 200} {
		t.Run(fmt.Sprintf("active_%d", activeCount), func(t *testing.T) {
			env := newNodeTestEnv(t)
			poolID, idleSysID := env.createSystem(t, domain.SystemOnline)
			seedClaimedPoolAttempts(t, env, poolID, activeCount)

			var totalRPCs, zrangeRPCs, hgetallRPCs atomic.Int64
			env.fake.mu.Lock()
			env.fake.onCommand = func(args []string) {
				totalRPCs.Add(1)
				switch strings.ToUpper(args[0]) {
				case "ZRANGE", "ZRANGEBYSCORE":
					zrangeRPCs.Add(1)
				case "HGETALL":
					hgetallRPCs.Add(1)
				}
			}
			env.fake.mu.Unlock()

			attempts, err := env.svc.OfferedAttemptsInPool(ctx, poolID, idleSysID)
			if err != nil {
				t.Fatalf("OfferedAttemptsInPool: %v", err)
			}
			if len(attempts) != 0 {
				t.Fatalf("idle runner got %d offers, want 0", len(attempts))
			}
			if got := totalRPCs.Load(); got != 1 {
				t.Fatalf("total Valkey RPCs=%d, want 1 (active=%d)", got, activeCount)
			}
			if got := zrangeRPCs.Load(); got != 1 {
				t.Fatalf("ZRANGE/ZRANGEBYSCORE RPCs=%d, want 1 (active=%d)", got, activeCount)
			}
			if got := hgetallRPCs.Load(); got != 0 {
				t.Fatalf("HGETALL RPCs=%d, want 0 (active=%d)", got, activeCount)
			}
		})
	}
}

func TestOfferedAttemptsPipelinedFetchAndStaleExpiredPruning(t *testing.T) {
	ctx := context.Background()
	env := newNodeTestEnv(t)
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	now := env.clock.Now().UTC()
	poolDoc := domain.Pool{
		Envelope: domain.Envelope{ID: poolID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Name:     "pool-offers-test",
	}
	poolRaw, err := json.Marshal(poolDoc)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindPool, poolRaw); err != nil {
		t.Fatal(err)
	}
	otherSysID := env.createSystemInPool(t, domain.SystemOnline, poolID)

	// Valid offer for sysID.
	validAttID := env.id(t, domain.KindAttempt)
	offerTestAttempt(t, env.store, poolID, sysID, validAttID, env.id(t, domain.KindJob))

	// Offer for another system, plus a claimed attempt for sysID.
	otherAttID := env.id(t, domain.KindAttempt)
	offerTestAttempt(t, env.store, poolID, otherSysID, otherAttID, env.id(t, domain.KindJob))

	claimedAttID := env.id(t, domain.KindAttempt)
	offerTestAttempt(t, env.store, poolID, sysID, claimedAttID, env.id(t, domain.KindJob))
	if _, _, err := env.store.ClaimAttempt(ctx, poolID, sysID, claimedAttID, time.Minute, redisstore.Pin{}); err != nil {
		t.Fatal(err)
	}

	// Inject stale non-offered entries into sysID's offer index.
	offersKey, err := redisstore.PoolSystemOffersKey(poolID, sysID)
	if err != nil {
		t.Fatal(err)
	}
	futureExp := env.clock.Now().Add(time.Minute).UnixMilli()
	env.fake.mu.Lock()
	env.fake.zset(offersKey)[otherAttID] = futureExp
	env.fake.zset(offersKey)[claimedAttID] = futureExp
	env.fake.zset(offersKey)["att_missing_hash"] = futureExp
	env.fake.mu.Unlock()

	attempts, err := env.svc.OfferedAttempts(ctx, sysID)
	if err != nil {
		t.Fatalf("OfferedAttempts: %v", err)
	}
	if len(attempts) != 1 || attempts[0].ID != validAttID {
		t.Fatalf("offers=%+v, want only %s", attempts, validAttID)
	}

	// All 3 stale entries must have been pruned from the offer index.
	env.fake.mu.Lock()
	for _, stale := range []string{otherAttID, claimedAttID, "att_missing_hash"} {
		if _, ok := env.fake.zsets[offersKey][stale]; ok {
			env.fake.mu.Unlock()
			t.Fatalf("stale entry %q was not pruned from %s", stale, offersKey)
		}
	}
	if _, ok := env.fake.zsets[offersKey][validAttID]; !ok {
		env.fake.mu.Unlock()
		t.Fatalf("valid offer %q was unexpectedly pruned", validAttID)
	}
	env.fake.mu.Unlock()

	// Expire the valid offer: poll omits it and ReapExpiredLeases prunes it.
	env.clock.Advance(31 * time.Second)
	attempts, err = env.svc.OfferedAttempts(ctx, sysID)
	if err != nil || len(attempts) != 0 {
		t.Fatalf("expired offers=%+v err=%v, want empty", attempts, err)
	}
	reaped, err := env.svc.ReapExpiredLeases(ctx)
	if err != nil || reaped < 1 {
		t.Fatalf("ReapExpiredLeases reaped=%d err=%v", reaped, err)
	}
	env.fake.mu.Lock()
	_, stillPresent := env.fake.zsets[offersKey][validAttID]
	env.fake.mu.Unlock()
	if stillPresent {
		t.Fatalf("expired offer %q was not pruned by ReapExpiredLeases", validAttID)
	}
}

func TestOpenNodeChannelCachesPoolIDAcrossPollTicks(t *testing.T) {
	env := newNodeTestEnv(t)
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	h := testHandler(t, env, sysID)

	rec := doJSON(t, h, "POST", "/v1/node/"+sysID+"/ws-ticket", nil, map[string]string{"Idempotency-Key": "ws-cache-pool"})
	if rec.Code != 200 {
		t.Fatalf("ticket status=%d body=%s", rec.Code, rec.Body.String())
	}
	var ticketResp struct {
		Ticket string `json:"ticket"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &ticketResp); err != nil {
		t.Fatal(err)
	}

	var sysEntityReads atomic.Int64
	var offerIndexScans atomic.Int64
	offersKey, err := redisstore.PoolSystemOffersKey(poolID, sysID)
	if err != nil {
		t.Fatal(err)
	}
	env.fake.mu.Lock()
	env.fake.onCommand = func(args []string) {
		if len(args) < 2 {
			return
		}
		cmd := strings.ToUpper(args[0])
		if (cmd == "HGETALL" || cmd == "HMGET" || cmd == "HGET") && strings.Contains(args[1], ":ent:"+sysID) {
			sysEntityReads.Add(1)
		}
		if (cmd == "ZRANGE" || cmd == "ZRANGEBYSCORE") && args[1] == offersKey {
			offerIndexScans.Add(1)
		}
	}
	env.fake.mu.Unlock()

	srv := httptest.NewServer(h)
	defer srv.Close()
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/v1/node/" + sysID + "/channel"
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, wsURL, &websocket.DialOptions{
		Subprotocols: []string{"ticket." + ticketResp.Ticket},
	})
	if err != nil {
		t.Fatalf("dial channel: %v", err)
	}
	defer func() { _ = conn.Close(websocket.StatusNormalClosure, "") }()

	frameCh := make(chan nodeFrame, 4)
	readErrCh := make(chan error, 1)
	go func() {
		for {
			_, payload, readErr := conn.Read(ctx)
			if readErr != nil {
				readErrCh <- readErr
				return
			}
			var frame nodeFrame
			if err := json.Unmarshal(payload, &frame); err != nil {
				readErrCh <- err
				return
			}
			frameCh <- frame
		}
	}()

	// Wait for at least 3 offer-index polls (initial + 2 ticks) before offering work.
	deadline := time.Now().Add(time.Second)
	for offerIndexScans.Load() < 3 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if scans := offerIndexScans.Load(); scans < 3 {
		t.Fatalf("expected >=3 offer index polls, got %d", scans)
	}
	if reads := sysEntityReads.Load(); reads != 1 {
		t.Fatalf("system entity loaded %d times across %d polls, want 1 (cached on connect)", reads, offerIndexScans.Load())
	}

	// Offer a new attempt while connected and verify it is delivered without reloading the system entity.
	attID := env.id(t, domain.KindAttempt)
	offerTestAttempt(t, env.store, poolID, sysID, attID, env.id(t, domain.KindJob))
	select {
	case frame := <-frameCh:
		if frame.Type != "offer" || frame.Sequence != 0 {
			t.Fatalf("unexpected frame: %+v", frame)
		}
	case err := <-readErrCh:
		t.Fatalf("read offer frame: %v", err)
	case <-ctx.Done():
		t.Fatalf("timed out waiting for offer frame")
	}
	if reads := sysEntityReads.Load(); reads != 1 {
		t.Fatalf("system entity loaded %d times after offer delivery, want 1", reads)
	}
}

// legacyScanPoolLeases mirrors the pre-1GR-2000 full-pool lease scan for
// apples-to-apples benchmark comparison against OfferedAttemptsInPool.
func legacyScanPoolLeases(ctx context.Context, svc *Service, poolID, sysID string) ([]Attempt, error) {
	leasesKey, err := redisstore.PoolLeasesKey(poolID)
	if err != nil {
		return nil, err
	}
	c, err := svc.cmd(ctx, leasesKey)
	if err != nil {
		return nil, err
	}
	out := make([]Attempt, 0)
	offset := int64(0)
	nowMs := svc.deps.Store.NowMs()
	for len(out) < svc.cfg.ChannelPageLimit {
		ids, err := c.ZRangeArgs(ctx, redis.ZRangeArgs{
			Key:     leasesKey,
			Start:   "(" + strconv.FormatInt(nowMs, 10),
			Stop:    "+inf",
			ByScore: true,
			Offset:  offset,
			Count:   int64(svc.cfg.ChannelPageLimit),
		}).Result()
		if err != nil {
			return nil, err
		}
		if len(ids) == 0 {
			break
		}
		offset += int64(len(ids))
		for _, attemptID := range ids {
			projection, err := svc.readAttempt(ctx, poolID, attemptID)
			if err != nil {
				continue
			}
			if projection.SystemID != sysID || projection.State != domain.AttemptOffered {
				continue
			}
			out = append(out, projection)
			if len(out) >= svc.cfg.ChannelPageLimit {
				break
			}
		}
		if len(ids) < svc.cfg.ChannelPageLimit {
			break
		}
	}
	return out, nil
}

func BenchmarkOfferedAttemptsIdleRunner(b *testing.B) {
	ctx := context.Background()
	for _, activeCount := range []int{10, 200} {
		b.Run(fmt.Sprintf("active_%d/per_runner_offer_index", activeCount), func(b *testing.B) {
			env := newNodeTestEnv(b)
			poolID, idleSysID := env.createSystem(b, domain.SystemOnline)
			seedClaimedPoolAttempts(b, env, poolID, activeCount)

			var rpcs, hgetalls atomic.Int64
			env.fake.mu.Lock()
			env.fake.onCommand = func(args []string) {
				rpcs.Add(1)
				if strings.EqualFold(args[0], "HGETALL") {
					hgetalls.Add(1)
				}
			}
			env.fake.mu.Unlock()

			b.ResetTimer()
			for range b.N {
				attempts, err := env.svc.OfferedAttemptsInPool(ctx, poolID, idleSysID)
				if err != nil || len(attempts) != 0 {
					b.Fatalf("attempts=%d err=%v", len(attempts), err)
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(rpcs.Load())/float64(b.N), "rpcs/op")
			b.ReportMetric(float64(hgetalls.Load())/float64(b.N), "hgetall/op")
		})

		b.Run(fmt.Sprintf("active_%d/legacy_full_pool_lease_scan", activeCount), func(b *testing.B) {
			env := newNodeTestEnv(b)
			poolID, idleSysID := env.createSystem(b, domain.SystemOnline)
			seedClaimedPoolAttempts(b, env, poolID, activeCount)

			var rpcs, hgetalls atomic.Int64
			env.fake.mu.Lock()
			env.fake.onCommand = func(args []string) {
				rpcs.Add(1)
				if strings.EqualFold(args[0], "HGETALL") {
					hgetalls.Add(1)
				}
			}
			env.fake.mu.Unlock()

			b.ResetTimer()
			for range b.N {
				attempts, err := legacyScanPoolLeases(ctx, env.svc, poolID, idleSysID)
				if err != nil || len(attempts) != 0 {
					b.Fatalf("attempts=%d err=%v", len(attempts), err)
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(rpcs.Load())/float64(b.N), "rpcs/op")
			b.ReportMetric(float64(hgetalls.Load())/float64(b.N), "hgetall/op")
		})
	}
}
