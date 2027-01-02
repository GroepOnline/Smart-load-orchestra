package cachepresign

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	nodehttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/node"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/storage"
)

type memEntityStore struct {
	domain.EntityStore
	items map[domain.EntityKind]map[string][]byte
}

func newMemEntityStore() *memEntityStore {
	return &memEntityStore{items: make(map[domain.EntityKind]map[string][]byte)}
}

func (m *memEntityStore) put(kind domain.EntityKind, id string, v any) {
	raw, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	if m.items[kind] == nil {
		m.items[kind] = make(map[string][]byte)
	}
	m.items[kind][id] = raw
}

func (m *memEntityStore) Load(_ context.Context, kind domain.EntityKind, id string) (json.RawMessage, int64, error) {
	if byID := m.items[kind]; byID != nil {
		if raw, ok := byID[id]; ok {
			return json.RawMessage(raw), 1, nil
		}
	}
	return nil, 0, redisstore.ErrNotFound
}

func (m *memEntityStore) Create(context.Context, domain.EntityKind, json.RawMessage) error {
	return nil
}
func (m *memEntityStore) Save(context.Context, domain.EntityKind, json.RawMessage, int64) (int64, error) {
	return 0, nil
}
func (m *memEntityStore) Delete(context.Context, domain.EntityKind, string, int64) error { return nil }
func (m *memEntityStore) Scan(context.Context, domain.EntityKind, string, int) ([]json.RawMessage, string, error) {
	return nil, "", nil
}

var testErrs = ErrorSentinels{
	Unprocessable: errors.New("unprocessable"),
	Forbidden:     errors.New("forbidden"),
	NotFound:      errors.New("not_found"),
	Conflict:      errors.New("conflict"),
}

func TestAttemptCacheHitRatioMicroAndTelemetryHelpers(t *testing.T) {
	const microScale = int64(1_000_000)
	for _, tc := range []struct {
		name  string
		ct    *domain.AttemptCacheTelemetry
		want  int64
		hasOK bool
	}{
		{name: "nil", ct: nil, want: 0, hasOK: false},
		{name: "zero_total", ct: &domain.AttemptCacheTelemetry{}, want: 0, hasOK: false},
		{name: "ordinary_80pct", ct: &domain.AttemptCacheTelemetry{Hits: 8, Misses: 2}, want: 800_000, hasOK: true},
		{name: "max_int64_perfect", ct: &domain.AttemptCacheTelemetry{Hits: math.MaxInt64}, want: 1_000_000, hasOK: true},
		{name: "max_int64_half", ct: &domain.AttemptCacheTelemetry{Hits: math.MaxInt64, Misses: math.MaxInt64}, want: 500_000, hasOK: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := AttemptCacheHitRatioMicro(tc.ct, microScale)
			if ok != tc.hasOK || got != tc.want {
				t.Fatalf("got (%d,%v), want (%d,%v)", got, ok, tc.want, tc.hasOK)
			}
		})
	}

	if DecodeCacheTelemetry(nil) != nil {
		t.Fatal("expected nil for nil telemetry")
	}
	h, m := int64(5), int64(1)
	decoded := DecodeCacheTelemetry(&nodehttp.AttemptCacheTelemetry{Hits: &h, Misses: &m})
	if decoded.Hits != 5 || decoded.Misses != 1 {
		t.Fatalf("unexpected decoded telemetry: %+v", decoded)
	}
	raw, err := EncodeOptionalCacheTelemetry(decoded)
	if err != nil || raw == "" {
		t.Fatalf("EncodeOptionalCacheTelemetry: raw=%q err=%v", raw, err)
	}
	if empty, err := EncodeOptionalCacheTelemetry(nil); err != nil || empty != "" {
		t.Fatalf("expected empty for nil telemetry, got %q %v", empty, err)
	}
	parsed, err := ParseAttemptCacheTelemetry(raw, "att_1")
	if err != nil || parsed.Hits != 5 {
		t.Fatalf("ParseAttemptCacheTelemetry: %+v err=%v", parsed, err)
	}
	if _, err := ParseAttemptCacheTelemetry("{bad", "att_1"); err == nil {
		t.Fatal("expected parse error for invalid json")
	}
	if _, err := ParseAttemptCacheTelemetry(`{"hits":-1}`, "att_1"); err == nil {
		t.Fatal("expected validation error for negative hits")
	}
	ev := CacheTelemetryEventMap(parsed)
	if ev["hits"] != int64(5) {
		t.Fatalf("unexpected event map: %+v", ev)
	}
}

func TestValidateReplayAndResolveCacheStore(t *testing.T) {
	body := []byte(`{"cache_store_id":"cs_01JTEST","items":[{"key":"gocache/v1/action/a","method":"GET","url":"https://example.invalid/obj"}]}`)
	resp, status, raw, err := ReplayBatch(redisstore.IdempotencyRecord{StatusCode: http.StatusOK, Body: body}, testErrs)
	if err != nil || status != http.StatusOK || resp.CacheStoreID != "cs_01JTEST" || string(raw) != string(body) {
		t.Fatalf("unexpected replay result: resp=%+v status=%d err=%v", resp, status, err)
	}
	if _, _, _, err := ReplayBatch(redisstore.IdempotencyRecord{StatusCode: http.StatusOK, Body: []byte("{bad")}, testErrs); !errors.Is(err, testErrs.Conflict) {
		t.Fatalf("expected Conflict on corrupt replay JSON, got %v", err)
	}

	sha := "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	sz := int64(12)
	items := ItemsFromHTTP([]nodehttp.CachePresignItem{{Key: "gocache/v1/action/a", Method: "PUT", Sha256: &sha, SizeBytes: &sz}})
	if err := ValidateItems(items, testErrs); err != nil {
		t.Fatalf("ValidateItems valid: %v", err)
	}
	neg := int64(-1)
	if err := ValidateItems([]CachePresignItem{{Key: "gocache/v1/action/a", Method: http.MethodPut, SizeBytes: &neg}}, testErrs); !errors.Is(err, testErrs.Unprocessable) {
		t.Fatalf("expected Unprocessable on negative size_bytes, got %v", err)
	}
	if err := ValidateItems([]CachePresignItem{{Key: "gocache/v1/action/a", Method: http.MethodPut, SHA256: "not-hex"}}, testErrs); !errors.Is(err, testErrs.Unprocessable) {
		t.Fatalf("expected Unprocessable on invalid sha256, got %v", err)
	}
	if err := ValidateItems([]CachePresignItem{{Key: "gocache/v1/action/a", Method: http.MethodDelete}}, testErrs); !errors.Is(err, testErrs.Unprocessable) {
		t.Fatalf("expected Unprocessable on invalid method, got %v", err)
	}
	if err := ValidateItems(nil, testErrs); !errors.Is(err, testErrs.Unprocessable) {
		t.Fatalf("expected Unprocessable on empty items, got %v", err)
	}

	store := newMemEntityStore()
	csID := domain.DeterministicEntityID(domain.KindCacheStore, "cs-unit")
	poolID := domain.DeterministicEntityID(domain.KindPool, "pool-unit")
	profID := domain.DeterministicEntityID(domain.KindExecutionProfile, "prof-unit")
	jobID := domain.DeterministicEntityID(domain.KindJob, "job-unit")
	cs := domain.CacheStore{
		ID:              csID,
		Revision:        1,
		Endpoint:        "https://s3.example.test",
		Bucket:          "cache-bucket",
		PresignTTLSec:   300,
		PartSizeBytes:   5 << 20,
		NamespacePolicy: domain.NamespacePolicy{Trusted: "trusted/", Untrusted: "untrusted/"},
	}
	store.put(domain.KindCacheStore, csID, cs)
	store.put(domain.KindPool, poolID, domain.Pool{ID: poolID, CacheStoreID: &csID})
	store.put(domain.KindExecutionProfile, profID, domain.ExecutionProfile{ID: profID, CachePolicy: "shared"})
	store.put(domain.KindJob, jobID, domain.Job{ID: jobID, TenantID: "t1", TrustTier: "trusted", ProfileID: profID})

	gotStore, err := ResolveAttemptCacheStore(context.Background(), store, poolID, &domain.ExecutionProfile{CachePolicy: "shared"})
	if err != nil || gotStore == nil || gotStore.ID != csID {
		t.Fatalf("ResolveAttemptCacheStore: %+v err=%v", gotStore, err)
	}
	if cfg := ConfigFromStore(gotStore, "trusted"); cfg == nil || cfg.CacheStoreID != csID || cfg.Mode != "read_write" {
		t.Fatalf("ConfigFromStore trusted: %+v", cfg)
	}
	if cfg := ConfigFromStore(gotStore, "untrusted"); cfg == nil || cfg.CacheStoreID != csID || cfg.Mode != "read_only" {
		t.Fatalf("ConfigFromStore untrusted: %+v", cfg)
	}
	if ConfigFromStore(nil, "trusted") != nil {
		t.Fatal("expected nil ConfigFromStore for nil store")
	}
	if disabled, err := ResolveAttemptCacheStore(context.Background(), store, poolID, &domain.ExecutionProfile{CachePolicy: "disabled"}); err != nil || disabled != nil {
		t.Fatalf("expected nil store when disabled, got %+v %v", disabled, err)
	}

	loadJSON := func(ctx context.Context, kind domain.EntityKind, id string, dst any) error {
		raw, _, err := store.Load(ctx, kind, id)
		if err != nil {
			return err
		}
		return json.Unmarshal(raw, dst)
	}
	in, err := PrepareInput(context.Background(), store, loadJSON, "att_1", poolID, jobID, items, testErrs)
	if err != nil || in.CacheStore.ID != csID {
		t.Fatalf("PrepareInput: %+v err=%v", in, err)
	}
	if err := AuthorizeBatch(cs, storage.ScopeTrusted, "t1", items, testErrs); err != nil {
		t.Fatalf("AuthorizeBatch trusted: %v", err)
	}
	if err := AuthorizeBatch(cs, storage.ScopeUntrusted, "t1", items, testErrs); !errors.Is(err, testErrs.Forbidden) {
		t.Fatalf("expected Forbidden for untrusted PUT, got %v", err)
	}
	getItems := []CachePresignItem{{Key: "gocache/v1/action/a", Method: http.MethodGet}}
	if err := AuthorizeBatch(cs, storage.ScopeUntrusted, "t1", getItems, testErrs); err != nil {
		t.Fatalf("expected untrusted GET to succeed, got %v", err)
	}
}

func TestStorageCachePresignerAndSecretBinding(t *testing.T) {
	store := newMemEntityStore()
	t.Setenv("TEST_CACHE_SECRET_VAL", `{"access_key_id":"AKIA","secret_access_key":"SEC","region":"us-east-1"}`)

	saveSecret := func(name string, bindings []string) string {
		now := time.Date(2026, 12, 31, 0, 0, 0, 0, time.UTC)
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
		store.put(domain.KindSecretRef, ref.ID, ref)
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

	r := entityCacheSecretResolver{entities: store, resolver: authResolver}
	if _, err := r.ResolveCacheSecret(context.Background(), webhookOnly); !errors.Is(err, auth.ErrSecretBindingDenied) {
		t.Fatalf("expected ErrSecretBindingDenied, got %v", err)
	}
	if raw, err := r.ResolveCacheSecret(context.Background(), cacheAllowed); err != nil || len(raw) == 0 {
		t.Fatalf("expected cache-bound secret to resolve: err=%v len=%d", err, len(raw))
	}
	if raw, err := r.ResolveCacheSecret(context.Background(), cacheStoreAllowed); err != nil || len(raw) == 0 {
		t.Fatalf("expected cache_store-bound secret to resolve: err=%v len=%d", err, len(raw))
	}

	if _, _, err := NewStorageCachePresigner(StorageCachePresignerConfig{}); err == nil {
		t.Fatal("expected error when Entities is nil")
	}
	presigner, closer, err := NewStorageCachePresigner(StorageCachePresignerConfig{
		Entities:         store,
		Resolver:         authResolver,
		DefaultRegion:    "us-east-1",
		STSTimeout:       5 * time.Second,
		MaxResponseBytes: 4096,
		Version:          "0.1.0-test",
		Clock:            func() time.Time { return time.Date(2026, 12, 31, 0, 0, 0, 0, time.UTC) },
	})
	if err != nil {
		t.Fatalf("NewStorageCachePresigner: %v", err)
	}
	if closer != nil {
		defer func() { _ = closer.Close() }()
	}
	sz := int64(8)
	minted, err := presigner.PresignCacheBatch(context.Background(), CachePresignBatchInput{
		AttemptID: "att_1",
		JobID:     "job_1",
		TenantID:  "tenant-a",
		TrustTier: "trusted",
		CacheStore: domain.CacheStore{
			ID:              "cs_1",
			Revision:        1,
			Endpoint:        "https://s3.example.test",
			Bucket:          "cache-bucket",
			SecretRef:       cacheAllowed,
			PresignTTLSec:   300,
			NamespacePolicy: domain.NamespacePolicy{Trusted: "trusted/", Untrusted: "untrusted/"},
		},
		Items: []CachePresignItem{{
			Key:       "gocache/v1/action/abcd",
			Method:    http.MethodPut,
			SHA256:    "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
			SizeBytes: &sz,
		}},
	})
	if err != nil || len(minted) != 1 || minted[0].URL == "" {
		t.Fatalf("PresignCacheBatch: minted=%+v err=%v", minted, err)
	}
	// Default resolver path (owned closer) + invalid trust tier.
	p2, c2, err := NewStorageCachePresigner(StorageCachePresignerConfig{
		Entities:         store,
		DefaultRegion:    "us-east-1",
		STSTimeout:       5 * time.Second,
		MaxResponseBytes: 4096,
		Version:          "0.1.0-test",
	})
	if err != nil || c2 == nil {
		t.Fatalf("expected owned closer with default resolver: err=%v closer=%v", err, c2)
	}
	defer func() { _ = c2.Close() }()
	if _, err := p2.PresignCacheBatch(context.Background(), CachePresignBatchInput{TrustTier: "invalid"}); err == nil {
		t.Fatal("expected error for invalid trust tier")
	}
}

type stubCachePresigner struct {
	items []PresignedCacheItem
	err   error
}

func (s stubCachePresigner) PresignCacheBatch(context.Context, CachePresignBatchInput) ([]PresignedCacheItem, error) {
	return s.items, s.err
}

func TestExecuteBatchDecodeCompletionAndOutcomeLearning(t *testing.T) {
	store := newMemEntityStore()
	csID := domain.DeterministicEntityID(domain.KindCacheStore, "cs-exec")
	poolID := domain.DeterministicEntityID(domain.KindPool, "pool-exec")
	jobID := domain.DeterministicEntityID(domain.KindJob, "job-exec")
	store.put(domain.KindCacheStore, csID, domain.CacheStore{
		ID:              csID,
		Revision:        1,
		NamespacePolicy: domain.NamespacePolicy{Trusted: "trusted/", Untrusted: "untrusted/"},
	})
	store.put(domain.KindPool, poolID, domain.Pool{ID: poolID, CacheStoreID: &csID})
	store.put(domain.KindJob, jobID, domain.Job{ID: jobID, TenantID: "t1", TrustTier: "trusted"})
	loadJSON := func(ctx context.Context, kind domain.EntityKind, id string, dst any) error {
		raw, _, err := store.Load(ctx, kind, id)
		if err != nil {
			return err
		}
		return json.Unmarshal(raw, dst)
	}
	items := []CachePresignItem{{Key: "gocache/v1/obj/aa", Method: http.MethodGet}}
	resp, body, err := ExecuteBatch(
		context.Background(),
		stubCachePresigner{items: []PresignedCacheItem{{Key: "gocache/v1/obj/aa", Method: http.MethodGet, URL: "https://example.test/obj"}}},
		store, loadJSON, "att_1", poolID, jobID, items, func(e error) error { return e }, testErrs,
	)
	if err != nil || resp.CacheStoreID != csID || len(body) == 0 {
		t.Fatalf("ExecuteBatch: resp=%+v body=%q err=%v", resp, string(body), err)
	}
	if _, _, err := ExecuteBatch(
		context.Background(),
		stubCachePresigner{err: errors.New("boom")},
		store, loadJSON, "att_1", poolID, jobID, items, func(e error) error { return e }, testErrs,
	); err == nil {
		t.Fatal("expected presigner error")
	}

	usage := 42
	dur := int64(250)
	oc := nodehttp.CompletionOutcomeClass("succeeded")
	dig := "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	hits, misses := int64(3), int64(1)
	comp, err := DecodeCompletionBody(nodehttp.Completion{
		MeasuredUsage:      &usage,
		MeasuredDurationMs: &dur,
		OutcomeClass:       &oc,
		ExecutorDigest:     &dig,
		CacheTelemetry:     &nodehttp.AttemptCacheTelemetry{Hits: &hits, Misses: &misses},
	}, testErrs.Unprocessable)
	if err != nil || *comp.MeasuredUsage != 42 || *comp.MeasuredDurationMS != 250 || comp.OutcomeClass != "succeeded" || comp.ExecutorDigest != dig || comp.CacheTelemetry == nil {
		t.Fatalf("DecodeCompletionBody: %+v err=%v", comp, err)
	}
	negDur := int64(-1)
	if _, err := DecodeCompletionBody(nodehttp.Completion{MeasuredDurationMs: &negDur}, testErrs.Unprocessable); !errors.Is(err, testErrs.Unprocessable) {
		t.Fatalf("expected unprocessable for negative duration, got %v", err)
	}
	bigUsage := int(1<<53 + 1)
	if _, err := DecodeCompletionBody(nodehttp.Completion{MeasuredUsage: &bigUsage}, testErrs.Unprocessable); !errors.Is(err, testErrs.Unprocessable) {
		t.Fatalf("expected unprocessable for oversized usage, got %v", err)
	}

	learn := BuildOutcomeLearning(comp.MeasuredDurationMS, 100, 500, comp.MeasuredUsage, 0.25, 0.5, comp.CacheTelemetry)
	if learn.LatencyMS != 250 || learn.CostMicro != 42_000_000 || learn.GammaMicro == 0 || learn.PeakGammaMicro == 0 || !learn.HasCacheOutcome || learn.CacheHitRatioMicro != 750_000 {
		t.Fatalf("BuildOutcomeLearning: %+v", learn)
	}
	learnFallback := BuildOutcomeLearning(nil, 100, 500, nil, 0, 0, nil)
	if learnFallback.LatencyMS != 400 || learnFallback.HasCacheOutcome {
		t.Fatalf("BuildOutcomeLearning fallback: %+v", learnFallback)
	}
}
