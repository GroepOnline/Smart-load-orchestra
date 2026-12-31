package nodeapi

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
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

func TestAttemptCacheHitRatioMicroLargeCountsNoOverflow(t *testing.T) {
	const microScale int64 = 1_000_000
	cases := []struct {
		name  string
		ct    *domain.AttemptCacheTelemetry
		want  int64
		hasOK bool
	}{
		{name: "nil", ct: nil, want: 0, hasOK: false},
		{name: "zero_total", ct: &domain.AttemptCacheTelemetry{Hits: 0, Misses: 0}, want: 0, hasOK: false},
		{name: "ordinary_80pct", ct: &domain.AttemptCacheTelemetry{Hits: 8, Misses: 2}, want: 800_000, hasOK: true},
		{name: "large_perfect_10e12", ct: &domain.AttemptCacheTelemetry{Hits: 10_000_000_000_000, Misses: 0}, want: 1_000_000, hasOK: true},
		{name: "max_int64_perfect", ct: &domain.AttemptCacheTelemetry{Hits: math.MaxInt64, Misses: 0}, want: 1_000_000, hasOK: true},
		{name: "max_int64_half_each_overflow_total", ct: &domain.AttemptCacheTelemetry{Hits: math.MaxInt64, Misses: math.MaxInt64}, want: 500_000, hasOK: true},
		{name: "zero_hits_large_misses", ct: &domain.AttemptCacheTelemetry{Hits: 0, Misses: math.MaxInt64}, want: 0, hasOK: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := attemptCacheHitRatioMicro(tc.ct, microScale)
			if ok != tc.hasOK || got != tc.want {
				t.Fatalf("attemptCacheHitRatioMicro(%+v) = (%d, %v), want (%d, %v)", tc.ct, got, ok, tc.want, tc.hasOK)
			}
		})
	}
}

func TestEntityCacheSecretResolverRejectsNonCacheBindings(t *testing.T) {
	env := newNodeTestEnv(t)
	t.Setenv("TEST_CACHE_SECRET_VAL", `{"access_key_id":"AKIA","secret_access_key":"SEC","region":"auto"}`)

	saveSecret := func(name string, bindings []string) string {
		now := env.clock.Now().UTC()
		ref := domain.SecretRef{
			ID:              domain.DeterministicEntityID(domain.KindSecretRef, name),
			SchemaVersion:   domain.SchemaV1,
			Revision:        1,
			CreatedAt:       now,
			UpdatedAt:       now,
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

func TestClampUint64ToInt64(t *testing.T) {
	cases := []struct {
		name string
		in   uint64
		want int64
	}{
		{name: "zero", in: 0, want: 0},
		{name: "typical", in: 600_000, want: 600_000},
		{name: "max_int64", in: math.MaxInt64, want: math.MaxInt64},
		{name: "max_int64_plus_one", in: uint64(math.MaxInt64) + 1, want: math.MaxInt64},
		{name: "max_uint64", in: math.MaxUint64, want: math.MaxInt64},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := clampUint64ToInt64(tc.in); got != tc.want {
				t.Fatalf("clampUint64ToInt64(%d) = %d, want %d", tc.in, got, tc.want)
			}
		})
	}
}

func TestReplayCachePresignBatchAndValidationEdgeCases(t *testing.T) {
	body := []byte(`{"cache_store_id":"cs_01JTEST","items":[{"key":"gocache/v1/action/a","method":"GET","url":"https://example.invalid/obj"}]}`)
	resp, status, raw, err := replayCachePresignBatch(redisstore.IdempotencyRecord{StatusCode: http.StatusOK, Body: body})
	if err != nil || status != http.StatusOK || resp.CacheStoreID != "cs_01JTEST" || string(raw) != string(body) {
		t.Fatalf("unexpected replay result: resp=%+v status=%d err=%v", resp, status, err)
	}
	if _, _, _, err := replayCachePresignBatch(redisstore.IdempotencyRecord{StatusCode: http.StatusOK, Body: []byte("{bad")}); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected ErrConflict on corrupt replay JSON, got %v", err)
	}
	neg := int64(-1)
	if err := validateCachePresignItems([]CachePresignItem{{Key: "gocache/v1/action/a", Method: http.MethodPut, SizeBytes: &neg}}); !errors.Is(err, ErrUnprocessable) {
		t.Fatalf("expected ErrUnprocessable on negative size_bytes, got %v", err)
	}
	if err := validateCachePresignItems([]CachePresignItem{{Key: "gocache/v1/action/a", Method: http.MethodPut, SHA256: "not-hex"}}); !errors.Is(err, ErrUnprocessable) {
		t.Fatalf("expected ErrUnprocessable on invalid sha256, got %v", err)
	}
	if err := validateCachePresignItems([]CachePresignItem{{Key: "gocache/v1/action/a", Method: http.MethodDelete}}); !errors.Is(err, ErrUnprocessable) {
		t.Fatalf("expected ErrUnprocessable on invalid method, got %v", err)
	}
}
