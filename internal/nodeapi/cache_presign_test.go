package nodeapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type stubNodeCachePresigner struct {
	calls int
	last  CachePresignBatchRequest
	err   error
}

func (s *stubNodeCachePresigner) PresignCacheBatch(_ context.Context, req CachePresignBatchRequest) ([]PresignedCacheItem, error) {
	s.calls++
	s.last = req
	if s.err != nil {
		return nil, s.err
	}
	out := make([]PresignedCacheItem, 0, len(req.Items))
	for _, it := range req.Items {
		out = append(out, PresignedCacheItem{
			Key:        it.Key,
			Method:     it.Method,
			URL:        "https://cas.internal.example/" + req.TrustTier + "/" + req.TenantID + "/" + it.Key,
			ExpiresAt:  time.Date(2026, 12, 31, 12, 5, 0, 0, time.UTC),
			StorageKey: req.TrustTier + "/" + req.TenantID + "/" + it.Key,
		})
	}
	return out, nil
}

func seedCacheStoreEntity(t *testing.T, env *nodeTestEnv, secretRefID string) domain.CacheStore {
	t.Helper()
	now := env.clock.Now().UTC()
	cs := domain.CacheStore{
		Envelope: domain.Envelope{
			ID:            env.id(t, domain.KindCacheStore),
			SchemaVersion: domain.SchemaV1,
			Revision:      1,
			CreatedAt:     now,
			UpdatedAt:     now,
		},
		Endpoint:        "https://s3.internal.example",
		Bucket:          "build-cache",
		SecretRef:       secretRefID,
		PresignTTLSec:   300,
		PartSizeBytes:   5 * 1024 * 1024,
		NamespacePolicy: domain.NamespacePolicy{Trusted: "trusted/", Untrusted: "untrusted/"},
	}
	raw, err := json.Marshal(cs)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(context.Background(), domain.KindCacheStore, raw); err != nil {
		t.Fatal(err)
	}
	return cs
}

func updatePoolCacheStore(t *testing.T, env *nodeTestEnv, poolID, cacheStoreID string) {
	t.Helper()
	ctx := context.Background()
	raw, rev, err := env.entities.Load(ctx, domain.KindPool, poolID)
	if errors.Is(err, redisstore.ErrNotFound) {
		now := env.clock.Now().UTC()
		pool := domain.Pool{
			Envelope:     domain.Envelope{ID: poolID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
			Name:         "test-pool",
			Tiers:        []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}},
			CacheStoreID: &cacheStoreID,
		}
		encoded, marshalErr := json.Marshal(pool)
		if marshalErr != nil {
			t.Fatal(marshalErr)
		}
		if createErr := env.entities.Create(ctx, domain.KindPool, encoded); createErr != nil {
			t.Fatal(createErr)
		}
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	var pool domain.Pool
	if err := json.Unmarshal(raw, &pool); err != nil {
		t.Fatal(err)
	}
	pool.CacheStoreID = &cacheStoreID
	pool.Revision = rev + 1
	updated, err := json.Marshal(pool)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := env.entities.Save(ctx, domain.KindPool, updated, rev); err != nil {
		t.Fatal(err)
	}
}

func createProfileWithCache(t *testing.T, env *nodeTestEnv, cachePolicy string, cacheStoreID *string) string {
	t.Helper()
	now := env.clock.Now().UTC()
	profileID := env.id(t, domain.KindExecutionProfile)
	profile := domain.ExecutionProfile{
		ID: profileID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
		PreferredIsolationOrder: []string{string(domain.AdapterLinuxSandbox)},
		SpecsByIsolation:        map[string]map[string]any{string(domain.AdapterLinuxSandbox): {}},
		DefaultResources:        domain.Resources{CPUMillis: 1000, MemoryBytes: 256 * 1024 * 1024},
		TimeoutSec:              300,
		CachePolicy:             cachePolicy,
		CacheStoreID:            cacheStoreID,
		AllowedSecretRefs:       []string{},
	}
	raw, err := json.Marshal(profile)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(context.Background(), domain.KindExecutionProfile, raw); err != nil {
		t.Fatal(err)
	}
	return profileID
}

func TestGetAttemptJobRemoteCachePrecedenceAndOptOut(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	secID := env.id(t, domain.KindSecretRef)
	poolCache := seedCacheStoreEntity(t, env, secID)
	profileCache := seedCacheStoreEntity(t, env, secID)

	createClaimedAttempt := func(name, profileID string) (string, string) {
		localPoolID, localSysID := env.createSystem(t, domain.SystemOnline)
		updatePoolCacheStore(t, env, localPoolID, poolCache.ID)
		attemptID, jobID := env.id(t, domain.KindAttempt), env.id(t, domain.KindJob)
		now := env.clock.Now().UTC()
		job := domain.Job{
			ID: jobID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
			TenantID: "tenant-a", PoolID: localPoolID, SourceID: env.id(t, domain.KindSource), ProfileID: profileID,
			Priority: 1, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral, EstimatedUnits: 1,
			IdempotencyKey: "job-" + name, State: domain.JobRunning, Impact: testJobImpact(now),
		}
		raw, _ := json.Marshal(job)
		if err := env.entities.Create(ctx, domain.KindJob, raw); err != nil {
			t.Fatal(err)
		}
		offerTestAttempt(t, env.store, localPoolID, localSysID, attemptID, jobID)
		if _, status, _, err := env.svc.ClaimLease(ctx, localSysID, "claim-"+name, []byte(`{"attempt_id":"`+attemptID+`"}`), attemptID); err != nil || status != 200 {
			t.Fatalf("claim %s status=%d err=%v", name, status, err)
		}
		return localSysID, attemptID
	}

	// 1. Profile cache_store_id overrides pool cache_store_id.
	profOverride := createProfileWithCache(t, env, "tiered-local", &profileCache.ID)
	sysOverride, attOverride := createClaimedAttempt("override", profOverride)
	gotOverride, err := env.svc.GetAttemptJob(ctx, sysOverride, attOverride)
	if err != nil {
		t.Fatalf("GetAttemptJob override: %v", err)
	}
	if gotOverride.RemoteCache == nil || gotOverride.RemoteCache.CacheStoreID != profileCache.ID {
		t.Fatalf("override RemoteCache=%+v, want %q", gotOverride.RemoteCache, profileCache.ID)
	}

	// 2. Pool cache_store_id applies when profile leaves it unset.
	profFallback := createProfileWithCache(t, env, "tiered-local", nil)
	sysFallback, attFallback := createClaimedAttempt("fallback", profFallback)
	gotFallback, err := env.svc.GetAttemptJob(ctx, sysFallback, attFallback)
	if err != nil {
		t.Fatalf("GetAttemptJob fallback: %v", err)
	}
	if gotFallback.RemoteCache == nil || gotFallback.RemoteCache.CacheStoreID != poolCache.ID {
		t.Fatalf("fallback RemoteCache=%+v, want %q", gotFallback.RemoteCache, poolCache.ID)
	}

	// 3. CachePolicy opt-out ("none", "disabled", "ephemeral", "off") omits RemoteCache.
	for _, policy := range []string{"none", "disabled", "ephemeral", "off"} {
		profOptOut := createProfileWithCache(t, env, policy, &profileCache.ID)
		sysOptOut, attOptOut := createClaimedAttempt("optout-"+policy, profOptOut)
		gotOptOut, err := env.svc.GetAttemptJob(ctx, sysOptOut, attOptOut)
		if err != nil {
			t.Fatalf("GetAttemptJob opt-out %s: %v", policy, err)
		}
		if gotOptOut.RemoteCache != nil {
			t.Fatalf("policy %q must omit RemoteCache, got %+v", policy, gotOptOut.RemoteCache)
		}
	}
}

func TestPresignCacheBatchLeaseFenceAndCompletionTelemetry(t *testing.T) {
	env := newNodeTestEnv(t)
	presigner := &stubNodeCachePresigner{}
	env.svc.deps.CachePresigner = presigner

	ctx := context.Background()
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	secID := env.id(t, domain.KindSecretRef)
	cs := seedCacheStoreEntity(t, env, secID)
	updatePoolCacheStore(t, env, poolID, cs.ID)
	profID := createProfileWithCache(t, env, "tiered-local", nil)

	attemptID, jobID := env.id(t, domain.KindAttempt), env.id(t, domain.KindJob)
	now := env.clock.Now().UTC()
	job := domain.Job{
		ID: jobID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
		TenantID: "tenant-a", PoolID: poolID, SourceID: env.id(t, domain.KindSource), ProfileID: profID,
		Priority: 1, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral, EstimatedUnits: 1,
		IdempotencyKey: "job-presign-1", State: domain.JobRunning, Impact: testJobImpact(now),
	}
	raw, _ := json.Marshal(job)
	if err := env.entities.Create(ctx, domain.KindJob, raw); err != nil {
		t.Fatal(err)
	}
	offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)
	claimed, status, _, err := env.svc.ClaimLease(ctx, sysID, "claim-presign", []byte(`{"attempt_id":"`+attemptID+`"}`), attemptID)
	if err != nil || status != 200 {
		t.Fatalf("claim status=%d err=%v", status, err)
	}

	reqBody := []byte(`{"items":[{"key":"gocache/v1/actions/deadbeef.json","method":"GET"}]}`)
	items := []CachePresignItem{{Key: "gocache/v1/actions/deadbeef.json", Method: http.MethodGet}}

	// Stale fence token must be rejected with ErrConflict / ERR_FENCE_MISMATCH.
	if _, _, _, err := env.svc.PresignCacheBatch(ctx, sysID, attemptID, claimed.FenceToken+99, items, "idem-stale", reqBody); !errors.Is(err, ErrConflict) || !strings.Contains(err.Error(), "ERR_FENCE_MISMATCH") {
		t.Fatalf("stale fence err=%v, want ErrConflict with ERR_FENCE_MISMATCH", err)
	}

	// Valid lease and fence token succeeds and replays idempotently.
	resp1, st1, _, err := env.svc.PresignCacheBatch(ctx, sysID, attemptID, claimed.FenceToken, items, "idem-ok-1", reqBody)
	if err != nil || st1 != http.StatusOK || resp1.CacheStoreID != cs.ID || len(resp1.Items) != 1 {
		t.Fatalf("PresignCacheBatch 1: status=%d resp=%+v err=%v", st1, resp1, err)
	}
	if presigner.calls != 1 || presigner.last.TenantID != "tenant-a" || presigner.last.TrustTier != "trusted" {
		t.Fatalf("unexpected presigner call: count=%d last=%+v", presigner.calls, presigner.last)
	}
	_, st2, rawReplay, err := env.svc.PresignCacheBatch(ctx, sysID, attemptID, claimed.FenceToken, items, "idem-ok-1", reqBody)
	if err != nil || st2 != http.StatusOK || len(rawReplay) == 0 {
		t.Fatalf("PresignCacheBatch replay: status=%d rawLen=%d err=%v", st2, len(rawReplay), err)
	}
	if presigner.calls != 1 {
		t.Fatalf("idempotent replay must not re-invoke presigner, calls=%d", presigner.calls)
	}

	// CompleteAttemptWithTelemetry emits cache telemetry event and folds warmth into LearnState.
	telem := &domain.CacheTelemetry{
		CacheHits:           8,
		CacheMisses:         2,
		RemoteHits:          5,
		RemoteMisses:        2,
		RemoteDownloadBytes: 4096,
		RemoteUploadBytes:   1024,
		RemoteTransferMs:    35,
	}
	usage := int64(5)
	durMs := int64(500)
	_, compStatus, _, err := env.svc.CompleteAttemptWithTelemetry(
		ctx, sysID, attemptID, claimed.FenceToken, 0, string(domain.OutcomeClassPassed), "", &usage, &durMs, nil, telem,
		"complete-telem-1", []byte(`{"exit_code":0,"completion_id":"c1"}`),
	)
	if err != nil || compStatus != http.StatusOK {
		t.Fatalf("CompleteAttemptWithTelemetry: status=%d err=%v", compStatus, err)
	}
	poolTelem, err := env.entities.LoadPoolSystemsTelemetryBatch(ctx, poolID, []string{sysID}, env.clock.Now().UnixMilli()+100)
	if err != nil {
		t.Fatalf("LoadPoolSystemsTelemetryBatch: %v", err)
	}
	learn := poolTelem[0].Learn
	if !learn.HasCacheOutcome || learn.CacheHitRatioMicro != 800_000 {
		t.Fatalf("Learn cache warmth = (%d, %v), want (800000, true)", learn.CacheHitRatioMicro, learn.HasCacheOutcome)
	}
}

func TestNewWiredCachePresignerWithFileSecret(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	secretDir := t.TempDir()
	secretFile := filepath.Join(secretDir, "cas-creds.json")
	if err := os.WriteFile(secretFile, []byte(`{"access_key_id":"AKIATEST","secret_access_key":"SECRETTEST","region":"eu-west-1"}`), 0o600); err != nil {
		t.Fatal(err)
	}

	now := env.clock.Now().UTC()
	secRef := domain.SecretRef{
		Envelope: domain.Envelope{
			ID:            env.id(t, domain.KindSecretRef),
			SchemaVersion: domain.SchemaV1,
			Revision:      1,
			CreatedAt:     now,
			UpdatedAt:     now,
		},
		Provider:        domain.SecretFile,
		ExternalURI:     "cas-creds.json",
		AllowedBindings: []string{"cache_store"},
		RotationVersion: 1,
	}
	rawRef, _ := json.Marshal(secRef)
	if err := env.entities.Create(ctx, domain.KindSecretRef, rawRef); err != nil {
		t.Fatal(err)
	}
	cs := seedCacheStoreEntity(t, env, secRef.ID)

	resolver, err := auth.NewResolver(auth.ResolverConfig{FileRoot: secretDir, MaxSecretBytes: 4096})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resolver.Close() }()

	presigner, err := NewWiredCachePresigner(CachePresignerWireConfig{
		Entities: env.entities,
		Resolver: resolver,
		Binding:  "cache_store",
		Version:  "test",
	})
	if err != nil {
		t.Fatalf("NewWiredCachePresigner: %v", err)
	}
	signed, err := presigner.PresignCacheBatch(ctx, CachePresignBatchRequest{
		CacheStore: cs,
		TrustTier:  "trusted",
		TenantID:   "tenant-x",
		AttemptID:  "att_1",
		Items:      []CachePresignItem{{Key: "gocache/v1/actions/001122.json", Method: http.MethodGet}},
	})
	if err != nil {
		t.Fatalf("PresignCacheBatch: %v", err)
	}
	if len(signed) != 1 || !strings.Contains(signed[0].URL, "X-Amz-Signature=") {
		t.Fatalf("unexpected signed URLs: %+v", signed)
	}
	if strings.Contains(signed[0].URL, "SECRETTEST") {
		t.Fatal("presigned URL must never leak secret access key")
	}

	// Fallback returns nil when no resolver or CHEF_SECRET_FILE_ROOT is set.
	t.Setenv("CHEF_SECRET_FILE_ROOT", "")
	pNil, closerNil, err := NewWiredCachePresignerWithFallback(CachePresignerWireConfig{Entities: env.entities, Version: "test"})
	if err != nil || pNil != nil || closerNil != nil {
		t.Fatalf("empty fallback = (%v, %v, %v), want (nil, nil, nil)", pNil, closerNil, err)
	}

	// Fallback builds a file-backed resolver from CHEF_SECRET_FILE_ROOT.
	t.Setenv("CHEF_SECRET_FILE_ROOT", secretDir)
	pEnv, closerEnv, err := NewWiredCachePresignerWithFallback(CachePresignerWireConfig{Entities: env.entities, MaxResponseBytes: 4096, Version: "test"})
	if err != nil || pEnv == nil || closerEnv == nil {
		t.Fatalf("env fallback = (%v, %v, %v), want wired presigner and closer", pEnv, closerEnv, err)
	}
	_ = closerEnv.Close()
}

func TestHTTPPresignCacheBatchAndValidationErrors(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	secID := env.id(t, domain.KindSecretRef)
	cs := seedCacheStoreEntity(t, env, secID)
	updatePoolCacheStore(t, env, poolID, cs.ID)
	profID := createProfileWithCache(t, env, "tiered-local", nil)

	attemptID, jobID := env.id(t, domain.KindAttempt), env.id(t, domain.KindJob)
	now := env.clock.Now().UTC()
	job := domain.Job{
		ID: jobID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
		TenantID: "tenant-a", PoolID: poolID, SourceID: env.id(t, domain.KindSource), ProfileID: profID,
		Priority: 1, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral, EstimatedUnits: 1,
		IdempotencyKey: "job-http-presign", State: domain.JobRunning, Impact: testJobImpact(now),
	}
	raw, _ := json.Marshal(job)
	if err := env.entities.Create(ctx, domain.KindJob, raw); err != nil {
		t.Fatal(err)
	}
	offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)
	claimed, status, _, err := env.svc.ClaimLease(ctx, sysID, "claim-http-presign", []byte(`{"attempt_id":"`+attemptID+`"}`), attemptID)
	if err != nil || status != http.StatusOK {
		t.Fatalf("claim status=%d err=%v", status, err)
	}

	// Without CachePresigner configured, PresignCacheBatch returns ErrNotImplemented.
	if _, _, _, err := env.svc.PresignCacheBatch(ctx, sysID, attemptID, claimed.FenceToken, []CachePresignItem{{Key: "gocache/v1/a", Method: http.MethodGet}}, "k0", []byte(`{}`)); !errors.Is(err, ErrNotImplemented) {
		t.Fatalf("without presigner err=%v, want ErrNotImplemented", err)
	}

	// Validation errors on items.
	env.svc.deps.CachePresigner = &stubNodeCachePresigner{}
	if _, _, _, err := env.svc.PresignCacheBatch(ctx, sysID, attemptID, claimed.FenceToken, nil, "k1", []byte(`{}`)); !errors.Is(err, ErrUnprocessable) {
		t.Fatalf("empty items err=%v, want ErrUnprocessable", err)
	}
	if _, _, _, err := env.svc.PresignCacheBatch(ctx, sysID, attemptID, claimed.FenceToken, []CachePresignItem{{Key: "gocache/v1/a", Method: "DELETE"}}, "k2", []byte(`{}`)); !errors.Is(err, ErrUnprocessable) {
		t.Fatalf("bad method err=%v, want ErrUnprocessable", err)
	}
	if _, _, _, err := env.svc.PresignCacheBatch(ctx, sysID, attemptID, claimed.FenceToken, []CachePresignItem{{Key: "../escape", Method: http.MethodGet}}, "k3", []byte(`{}`)); !errors.Is(err, ErrUnprocessable) {
		t.Fatalf("traversal key err=%v, want ErrUnprocessable", err)
	}
	if _, _, _, err := env.svc.PresignCacheBatch(ctx, sysID, attemptID, claimed.FenceToken, []CachePresignItem{{Key: "gocache/v1/a", Method: http.MethodPut, SHA256: "short"}}, "k4", []byte(`{}`)); !errors.Is(err, ErrUnprocessable) {
		t.Fatalf("bad sha256 err=%v, want ErrUnprocessable", err)
	}
}
