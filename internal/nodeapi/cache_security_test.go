package nodeapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type forbidSeparateCacheTelemetryHSetSlots struct {
	redisstore.SlotClientProvider
	hsetCalled atomic.Bool
}

func (s *forbidSeparateCacheTelemetryHSetSlots) Cmdable(ctx context.Context, key string) (redis.Cmdable, error) {
	c, err := s.SlotClientProvider.Cmdable(ctx, key)
	if err != nil {
		return nil, err
	}
	return forbidSeparateCacheTelemetryHSetCmdable{Cmdable: c, hsetCalled: &s.hsetCalled}, nil
}

type forbidSeparateCacheTelemetryHSetCmdable struct {
	redis.Cmdable
	hsetCalled *atomic.Bool
}

func (c forbidSeparateCacheTelemetryHSetCmdable) HSet(ctx context.Context, key string, values ...any) *redis.IntCmd {
	for _, v := range values {
		if str, ok := v.(string); ok && str == "cache_telemetry" {
			c.hsetCalled.Store(true)
			return redis.NewIntResult(0, errors.New("unexpected post-commit cache_telemetry HSET"))
		}
	}
	return c.Cmdable.HSet(ctx, key, values...)
}

func TestCompleteAttemptPersistsCacheTelemetryAtomicallyWithoutPostCommitHSet(t *testing.T) {
	env := newNodeTestEnv(t)
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	jobID, _ := seedAttemptPolicyEntities(t, env, poolID, "tenant-tel-atomic", "trusted", true, nil)

	slots := &forbidSeparateCacheTelemetryHSetSlots{SlotClientProvider: env.svc.deps.Slots}
	env.svc.deps.Slots = slots

	h := testHandler(t, env, sysID)
	att := claimTestAttemptHTTP(t, env, h, poolID, sysID, jobID, "claim-tel-atomic-1")

	body := map[string]any{
		"exit_code":     0,
		"completion_id": att.ID + ":complete",
		"cache_telemetry": map[string]any{
			"hits":        6,
			"misses":      4,
			"remote_hits": 3,
		},
	}
	headers := map[string]string{
		"Idempotency-Key": "complete-tel-atomic-1",
		"X-Fence-Token":   strconv.FormatInt(att.FenceToken, 10),
	}

	res := doJSON(t, h, http.MethodPost, "/v1/node/attempts/"+att.ID+"/complete", body, headers)
	if res.Code != http.StatusOK {
		t.Fatalf("expected atomic completion 200, got %d body=%s", res.Code, res.Body.String())
	}
	if slots.hsetCalled.Load() {
		t.Fatal("cache_telemetry must be persisted atomically with completion, not via a post-commit HSET")
	}
	var completed Attempt
	if err := json.Unmarshal(res.Body.Bytes(), &completed); err != nil {
		t.Fatal(err)
	}
	if completed.CacheTelemetry == nil || completed.CacheTelemetry.Hits != 6 || completed.CacheTelemetry.Misses != 4 {
		t.Fatalf("expected persisted cache_telemetry, got %+v", completed.CacheTelemetry)
	}
	// Idempotent replay also returns the exact same telemetry without any separate HSET.
	replay := doJSON(t, h, http.MethodPost, "/v1/node/attempts/"+att.ID+"/complete", body, headers)
	if replay.Code != http.StatusOK {
		t.Fatalf("expected replay 200, got %d body=%s", replay.Code, replay.Body.String())
	}
	if slots.hsetCalled.Load() {
		t.Fatal("replay must not trigger a separate cache_telemetry HSET")
	}
	tel, err := env.entities.LoadPoolSystemsTelemetryBatch(context.Background(), poolID, []string{sysID}, env.clock.Now().UnixMilli())
	if err != nil || len(tel) != 1 || !tel[0].Learn.HasCacheOutcome || tel[0].Learn.CacheHitRatioMicro != 600_000 {
		t.Fatalf("expected LearnState cache hit ratio 600000, err=%v tel=%+v", err, tel)
	}
}

func TestPresignCacheBatchFailsClosedOnMissingProfile(t *testing.T) {
	env := newNodeTestEnv(t)
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	jobID, _ := seedAttemptPolicyEntities(t, env, poolID, "tenant-missing-prof", "trusted", true, nil)
	cs := saveCacheStoreEntity(t, env, "missing-prof-store", 300)
	updatePoolCacheStore(t, env, poolID, &cs.ID)

	env.svc.deps.CachePresigner = &stubCachePresigner{
		fn: func(_ context.Context, _ CachePresignBatchInput) ([]PresignedCacheItem, error) {
			t.Fatal("presigner must not be invoked when execution profile is missing")
			return nil, nil
		},
	}

	h := testHandler(t, env, sysID)
	att := claimTestAttemptHTTP(t, env, h, poolID, sysID, jobID, "claim-missing-prof")

	// Point the job to a non-existent ExecutionProfile to simulate missing profile metadata.
	rawJob, jobRev, err := env.entities.Load(context.Background(), domain.KindJob, jobID)
	if err != nil {
		t.Fatalf("load job: %v", err)
	}
	var job domain.Job
	if err := json.Unmarshal(rawJob, &job); err != nil {
		t.Fatal(err)
	}
	job.ProfileID = domain.DeterministicEntityID(domain.KindExecutionProfile, "deleted-profile")
	updatedJob, err := json.Marshal(job)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := env.entities.Save(context.Background(), domain.KindJob, updatedJob, jobRev); err != nil {
		t.Fatalf("save job with missing profile: %v", err)
	}

	res := doJSON(t, h, http.MethodPost, "/v1/node/attempts/"+att.ID+"/cache/presign", map[string]any{
		"items": []map[string]any{{"key": "gocache/v1/action/0123456789abcdef", "method": "GET"}},
	}, map[string]string{
		"Idempotency-Key": "batch-missing-prof",
		"X-Fence-Token":   strconv.FormatInt(att.FenceToken, 10),
	})
	if res.Code != http.StatusNotFound {
		t.Fatalf("expected 404 fail-closed when execution profile is missing, got %d body=%s", res.Code, res.Body.String())
	}
}
