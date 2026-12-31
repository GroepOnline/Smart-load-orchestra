package nodeapi

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type stubCachePresigner struct {
	fn func(ctx context.Context, in CachePresignBatchInput) ([]PresignedCacheItem, error)
}

func (s *stubCachePresigner) PresignCacheBatch(ctx context.Context, in CachePresignBatchInput) ([]PresignedCacheItem, error) {
	return s.fn(ctx, in)
}

func saveCacheStoreEntity(t *testing.T, env *nodeTestEnv, name string, ttlSec int64) domain.CacheStore {
	t.Helper()
	now := env.clock.Now().UTC()
	cs := domain.CacheStore{
		Envelope: domain.Envelope{
			ID:            domain.DeterministicEntityID(domain.KindCacheStore, name),
			SchemaVersion: domain.SchemaV1,
			Revision:      1,
			CreatedAt:     now,
			UpdatedAt:     now,
		},
		Endpoint:        "https://cache.example.test",
		Bucket:          "go-cache-" + name,
		SecretRef:       domain.DeterministicEntityID(domain.KindSecretRef, "sec-"+name),
		PresignTTLSec:   ttlSec,
		PartSizeBytes:   8 * 1024 * 1024,
		NamespacePolicy: domain.NamespacePolicy{Trusted: "trusted/", Untrusted: "untrusted/"},
	}
	raw, err := json.Marshal(cs)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(context.Background(), domain.KindCacheStore, raw); err != nil {
		t.Fatalf("create cache store %s: %v", name, err)
	}
	return cs
}

func updatePoolCacheStore(t *testing.T, env *nodeTestEnv, poolID string, cacheStoreID *string) {
	t.Helper()
	raw, rev, err := env.entities.Load(context.Background(), domain.KindPool, poolID)
	if err != nil {
		now := env.clock.Now().UTC()
		pool := domain.Pool{
			Envelope:     domain.Envelope{ID: poolID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
			Name:         "test-pool",
			Tiers:        []domain.PoolTier{{Tier: 1, Placement: "spread"}},
			CacheStoreID: cacheStoreID,
		}
		created, merr := json.Marshal(pool)
		if merr != nil {
			t.Fatal(merr)
		}
		if cerr := env.entities.Create(context.Background(), domain.KindPool, created); cerr != nil {
			t.Fatalf("create pool: %v", cerr)
		}
		return
	}
	var pool domain.Pool
	if err := json.Unmarshal(raw, &pool); err != nil {
		t.Fatal(err)
	}
	pool.CacheStoreID = cacheStoreID
	updated, err := json.Marshal(pool)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := env.entities.Save(context.Background(), domain.KindPool, updated, rev); err != nil {
		t.Fatalf("save pool: %v", err)
	}
}

func updateProfileCacheBinding(t *testing.T, env *nodeTestEnv, profileID, policy string, cacheStoreID *string) {
	t.Helper()
	raw, rev, err := env.entities.Load(context.Background(), domain.KindExecutionProfile, profileID)
	if err != nil {
		t.Fatalf("load profile: %v", err)
	}
	var prof domain.ExecutionProfile
	if err := json.Unmarshal(raw, &prof); err != nil {
		t.Fatal(err)
	}
	prof.CachePolicy = policy
	prof.CacheStoreID = cacheStoreID
	updated, err := json.Marshal(prof)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := env.entities.Save(context.Background(), domain.KindExecutionProfile, updated, rev); err != nil {
		t.Fatalf("save profile: %v", err)
	}
}

func claimTestAttemptHTTP(t *testing.T, env *nodeTestEnv, h http.Handler, poolID, sysID, jobID, idem string) Attempt {
	t.Helper()
	attID := env.id(t, domain.KindAttempt)
	offerTestAttempt(t, env.store, poolID, sysID, attID, jobID)
	res := doJSON(t, h, http.MethodPost, "/v1/node/"+sysID+"/leases/claim", map[string]any{"attempt_id": attID}, map[string]string{"Idempotency-Key": idem})
	if res.Code != http.StatusOK {
		t.Fatalf("claim status=%d body=%s", res.Code, res.Body.String())
	}
	var att Attempt
	if err := json.Unmarshal(res.Body.Bytes(), &att); err != nil {
		t.Fatal(err)
	}
	return att
}

func jobProfileID(t *testing.T, env *nodeTestEnv, jobID string) string {
	t.Helper()
	raw, _, err := env.entities.Load(context.Background(), domain.KindJob, jobID)
	if err != nil {
		t.Fatalf("load job: %v", err)
	}
	var job domain.Job
	if err := json.Unmarshal(raw, &job); err != nil {
		t.Fatal(err)
	}
	return job.ProfileID
}

func TestGetAttemptJobCachePrecedenceAndOptOut(t *testing.T) {
	env := newNodeTestEnv(t)
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	jobID, _ := seedAttemptPolicyEntities(t, env, poolID, "tenant-cache", "trusted", true, nil)
	profileID := jobProfileID(t, env, jobID)

	poolStore := saveCacheStoreEntity(t, env, "pool-default", 300)
	profStore := saveCacheStoreEntity(t, env, "profile-override", 600)
	h := testHandler(t, env, sysID)
	att := claimTestAttemptHTTP(t, env, h, poolID, sysID, jobID, "claim-prec-1")

	// 1. Unbound -> cache omitted.
	job, err := env.svc.GetAttemptJob(context.Background(), sysID, att.ID)
	if err != nil {
		t.Fatalf("GetAttemptJob unbound: %v", err)
	}
	if job.Cache != nil {
		t.Fatalf("expected nil cache when unbound, got %+v", job.Cache)
	}

	// 2. Pool-level default -> resolves pool store.
	updateProfileCacheBinding(t, env, profileID, "shared", nil)
	updatePoolCacheStore(t, env, poolID, &poolStore.ID)
	job, err = env.svc.GetAttemptJob(context.Background(), sysID, att.ID)
	if err != nil || job.Cache == nil || job.Cache.CacheStoreID != poolStore.ID || job.Cache.PresignTTLSec != 300 {
		t.Fatalf("expected pool cache store %q, got err=%v cache=%+v", poolStore.ID, err, job.Cache)
	}

	// 3. Profile-level override -> profile wins over pool.
	updateProfileCacheBinding(t, env, profileID, "shared", &profStore.ID)
	job, err = env.svc.GetAttemptJob(context.Background(), sysID, att.ID)
	if err != nil || job.Cache == nil || job.Cache.CacheStoreID != profStore.ID || job.Cache.PresignTTLSec != 600 {
		t.Fatalf("expected profile cache store %q, got err=%v cache=%+v", profStore.ID, err, job.Cache)
	}

	// 4. Opt-out policies omit cache.
	for _, policy := range []string{"none", "disabled", "ephemeral", "off"} {
		updateProfileCacheBinding(t, env, profileID, policy, &profStore.ID)
		job, err = env.svc.GetAttemptJob(context.Background(), sysID, att.ID)
		if err != nil {
			t.Fatalf("GetAttemptJob policy=%s: %v", policy, err)
		}
		if job.Cache != nil {
			t.Fatalf("expected nil cache for policy=%s, got %+v", policy, job.Cache)
		}
	}
}

func TestPresignCacheBatchLeaseFenceAndGuardEnforcement(t *testing.T) {
	env := newNodeTestEnv(t)
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	jobID, _ := seedAttemptPolicyEntities(t, env, poolID, "tenant-cache", "trusted", true, nil)
	profileID := jobProfileID(t, env, jobID)
	cs := saveCacheStoreEntity(t, env, "batch-store", 300)
	updateProfileCacheBinding(t, env, profileID, "shared", nil)
	updatePoolCacheStore(t, env, poolID, &cs.ID)

	env.svc.deps.CachePresigner = &stubCachePresigner{
		fn: func(_ context.Context, in CachePresignBatchInput) ([]PresignedCacheItem, error) {
			out := make([]PresignedCacheItem, len(in.Items))
			for i, item := range in.Items {
				out[i] = PresignedCacheItem{
					Key:       item.Key,
					Method:    item.Method,
					URL:       "https://cache.example.test/signed/" + item.Key,
					ExpiresAt: env.clock.Now().UTC().Add(5 * time.Minute),
				}
			}
			return out, nil
		},
	}

	h := testHandler(t, env, sysID)
	att := claimTestAttemptHTTP(t, env, h, poolID, sysID, jobID, "claim-batch-1")
	path := "/v1/node/attempts/" + att.ID + "/cache/presign"
	body := map[string]any{
		"items": []map[string]any{
			{"key": "gocache/v1/action/0123456789abcdef", "method": "GET"},
			{"key": "gocache/v1/output/fedcba9876543210", "method": "PUT"},
		},
	}

	// Happy path.
	okRes := doJSON(t, h, http.MethodPost, path, body, map[string]string{
		"Idempotency-Key": "batch-ok-1",
		"X-Fence-Token":   strconv.FormatInt(att.FenceToken, 10),
	})
	if okRes.Code != http.StatusOK {
		t.Fatalf("presign batch status=%d body=%s", okRes.Code, okRes.Body.String())
	}
	var resp CachePresignBatchResponse
	if err := json.Unmarshal(okRes.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if resp.CacheStoreID != cs.ID || len(resp.Items) != 2 {
		t.Fatalf("unexpected presign batch response: %+v", resp)
	}

	// Mismatched fence token -> 409 Conflict.
	badFence := doJSON(t, h, http.MethodPost, path, body, map[string]string{
		"Idempotency-Key": "batch-bad-fence",
		"X-Fence-Token":   strconv.FormatInt(att.FenceToken+99, 10),
	})
	if badFence.Code != http.StatusConflict {
		t.Fatalf("expected 409 for bad fence, got %d body=%s", badFence.Code, badFence.Body.String())
	}

	// Traversal key -> 422 Unprocessable.
	badKey := doJSON(t, h, http.MethodPost, path, map[string]any{
		"items": []map[string]any{{"key": "../other-tenant/escape", "method": "GET"}},
	}, map[string]string{
		"Idempotency-Key": "batch-bad-key",
		"X-Fence-Token":   strconv.FormatInt(att.FenceToken, 10),
	})
	if badKey.Code != http.StatusUnprocessableEntity {
		t.Fatalf("expected 422 for traversal key, got %d body=%s", badKey.Code, badKey.Body.String())
	}

	// Disabled cache_policy -> 403 Forbidden.
	updateProfileCacheBinding(t, env, profileID, "none", nil)
	disabled := doJSON(t, h, http.MethodPost, path, body, map[string]string{
		"Idempotency-Key": "batch-disabled",
		"X-Fence-Token":   strconv.FormatInt(att.FenceToken, 10),
	})
	if disabled.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for disabled cache_policy, got %d body=%s", disabled.Code, disabled.Body.String())
	}

	// Expired lease -> 409 Conflict.
	updateProfileCacheBinding(t, env, profileID, "shared", nil)
	env.clock.Advance(time.Hour)
	expired := doJSON(t, h, http.MethodPost, path, body, map[string]string{
		"Idempotency-Key": "batch-expired",
		"X-Fence-Token":   strconv.FormatInt(att.FenceToken, 10),
	})
	if expired.Code != http.StatusConflict {
		t.Fatalf("expected 409 for expired lease, got %d body=%s", expired.Code, expired.Body.String())
	}
}

func TestCompleteAttemptPersistsCacheTelemetryAndUpdatesLearnState(t *testing.T) {
	env := newNodeTestEnv(t)
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	jobID, _ := seedAttemptPolicyEntities(t, env, poolID, "tenant-tel", "trusted", true, nil)

	h := testHandler(t, env, sysID)
	att := claimTestAttemptHTTP(t, env, h, poolID, sysID, jobID, "claim-tel-1")

	res := doJSON(t, h, http.MethodPost, "/v1/node/attempts/"+att.ID+"/complete", map[string]any{
		"exit_code":     0,
		"completion_id": att.ID + ":complete",
		"cache_telemetry": map[string]any{
			"hits":                  8,
			"misses":                2,
			"remote_hits":           5,
			"remote_misses":         2,
			"remote_download_bytes": 16384,
			"remote_upload_bytes":   4096,
			"remote_latency_ms":     45,
		},
	}, map[string]string{
		"Idempotency-Key": "complete-tel-1",
		"X-Fence-Token":   strconv.FormatInt(att.FenceToken, 10),
	})
	if res.Code != http.StatusOK {
		t.Fatalf("complete status=%d body=%s", res.Code, res.Body.String())
	}
	var completed Attempt
	if err := json.Unmarshal(res.Body.Bytes(), &completed); err != nil {
		t.Fatal(err)
	}
	if completed.CacheTelemetry == nil || completed.CacheTelemetry.Hits != 8 || completed.CacheTelemetry.RemoteHits != 5 {
		t.Fatalf("expected persisted cache_telemetry, got %+v", completed.CacheTelemetry)
	}

	// Verify Valkey LearnState recorded the 80% cache hit ratio (800_000 micro).
	tel, err := env.entities.LoadPoolSystemsTelemetryBatch(context.Background(), poolID, []string{sysID}, env.clock.Now().UnixMilli())
	if err != nil || len(tel) != 1 {
		t.Fatalf("LoadPoolSystemsTelemetryBatch: err=%v len=%d", err, len(tel))
	}
	if !tel[0].Learn.HasCacheOutcome || tel[0].Learn.CacheHitRatioMicro != 800_000 {
		t.Fatalf("expected LearnState cache hit ratio 800000, got %+v", tel[0].Learn)
	}
}
