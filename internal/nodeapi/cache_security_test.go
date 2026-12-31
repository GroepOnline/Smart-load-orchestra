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

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type failOnceCacheTelemetrySlots struct {
	redisstore.SlotClientProvider
	failRemaining atomic.Int32
}

func (s *failOnceCacheTelemetrySlots) Cmdable(ctx context.Context, key string) (redis.Cmdable, error) {
	c, err := s.SlotClientProvider.Cmdable(ctx, key)
	if err != nil {
		return nil, err
	}
	return failOnceCacheTelemetryCmdable{Cmdable: c, failRemaining: &s.failRemaining}, nil
}

type failOnceCacheTelemetryCmdable struct {
	redis.Cmdable
	failRemaining *atomic.Int32
}

func (c failOnceCacheTelemetryCmdable) HSet(ctx context.Context, key string, values ...any) *redis.IntCmd {
	for _, v := range values {
		if str, ok := v.(string); ok && str == "cache_telemetry" {
			if c.failRemaining.Add(-1) >= 0 {
				return redis.NewIntResult(0, errors.New("injected cache telemetry write failure"))
			}
			break
		}
	}
	return c.Cmdable.HSet(ctx, key, values...)
}

func TestCompleteAttemptCacheTelemetryFailureIsRetryable(t *testing.T) {
	env := newNodeTestEnv(t)
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	jobID, _ := seedAttemptPolicyEntities(t, env, poolID, "tenant-tel-retry", "trusted", true, nil)

	slots := &failOnceCacheTelemetrySlots{SlotClientProvider: env.svc.deps.Slots}
	slots.failRemaining.Store(1)
	env.svc.deps.Slots = slots

	h := testHandler(t, env, sysID)
	att := claimTestAttemptHTTP(t, env, h, poolID, sysID, jobID, "claim-tel-retry-1")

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
		"Idempotency-Key": "complete-tel-retry-1",
		"X-Fence-Token":   strconv.FormatInt(att.FenceToken, 10),
	}

	// First attempt fails when cache_telemetry persistence fails, aborting idempotency.
	first := doJSON(t, h, http.MethodPost, "/v1/node/attempts/"+att.ID+"/complete", body, headers)
	if first.Code < 500 {
		t.Fatalf("expected 5xx when cache_telemetry persistence fails, got %d body=%s", first.Code, first.Body.String())
	}

	// Retrying with the exact same Idempotency-Key succeeds and persists cache_telemetry.
	retry := doJSON(t, h, http.MethodPost, "/v1/node/attempts/"+att.ID+"/complete", body, headers)
	if retry.Code != http.StatusOK {
		t.Fatalf("expected retry to succeed with 200, got %d body=%s", retry.Code, retry.Body.String())
	}
	var completed Attempt
	if err := json.Unmarshal(retry.Body.Bytes(), &completed); err != nil {
		t.Fatal(err)
	}
	if completed.CacheTelemetry == nil || completed.CacheTelemetry.Hits != 6 || completed.CacheTelemetry.Misses != 4 {
		t.Fatalf("expected persisted cache_telemetry on retry, got %+v", completed.CacheTelemetry)
	}
	tel, err := env.entities.LoadPoolSystemsTelemetryBatch(context.Background(), poolID, []string{sysID}, env.clock.Now().UnixMilli())
	if err != nil || len(tel) != 1 || !tel[0].Learn.HasCacheOutcome || tel[0].Learn.CacheHitRatioMicro != 600_000 {
		t.Fatalf("expected LearnState cache hit ratio 600000 after retry, err=%v tel=%+v", err, tel)
	}
}

func TestEntityCacheSecretResolverRejectsNonCacheBindings(t *testing.T) {
	env := newNodeTestEnv(t)
	t.Setenv("TEST_CACHE_SECRET_VAL", `{"access_key_id":"AKIA","secret_access_key":"SEC","region":"auto"}`)

	saveSecret := func(name string, bindings []string) string {
		now := env.clock.Now().UTC()
		ref := domain.SecretRef{
			Envelope: domain.Envelope{
				ID:            domain.DeterministicEntityID(domain.KindSecretRef, name),
				SchemaVersion: domain.SchemaV1,
				Revision:      1,
				CreatedAt:     now,
				UpdatedAt:     now,
			},
			Provider:        domain.SecretEnv,
			ExternalURI:     "TEST_CACHE_SECRET_VAL",
			RotationVersion: 1,
			AllowedBindings: bindings,
		}
		raw, err := json.Marshal(ref)
		if err != nil {
			t.Fatal(err)
		}
		if err := env.entities.Create(context.Background(), domain.KindSecretRef, raw); err != nil {
			t.Fatalf("create secret ref %s: %v", name, err)
		}
		return ref.ID
	}

	webhookOnly := saveSecret("webhook-only", []string{"webhook"})
	cacheAllowed := saveSecret("cache-ok", []string{"cache"})
	cacheStoreAllowed := saveSecret("cache-store-ok", []string{"cache_store"})

	authResolver, err := auth.NewResolver(auth.ResolverConfig{MaxSecretBytes: 4096})
	if err != nil {
		t.Fatalf("auth.NewResolver: %v", err)
	}
	defer func() { _ = authResolver.Close() }()

	r := entityCacheSecretResolver{entities: env.entities, resolver: authResolver}
	if _, err := r.ResolveCacheSecret(context.Background(), webhookOnly); !errors.Is(err, auth.ErrSecretBindingDenied) {
		t.Fatalf("expected ErrSecretBindingDenied for webhook-only SecretRef, got %v", err)
	}
	if raw, err := r.ResolveCacheSecret(context.Background(), cacheAllowed); err != nil || len(raw) == 0 {
		t.Fatalf("expected cache-bound SecretRef to resolve, got err=%v len=%d", err, len(raw))
	}
	if raw, err := r.ResolveCacheSecret(context.Background(), cacheStoreAllowed); err != nil || len(raw) == 0 {
		t.Fatalf("expected cache_store-bound SecretRef to resolve, got err=%v len=%d", err, len(raw))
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
