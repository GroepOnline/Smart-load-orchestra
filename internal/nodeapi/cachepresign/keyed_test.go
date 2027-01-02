package cachepresign

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/storage"
)

type MemoryKeyedCacheIndex struct {
	mu      sync.RWMutex
	records map[string]map[string]KeyedCacheRecord
}

func NewMemoryKeyedCacheIndex() *MemoryKeyedCacheIndex {
	return &MemoryKeyedCacheIndex{records: make(map[string]map[string]KeyedCacheRecord)}
}

func keyedCachePartition(cacheStoreID string, scope storage.Scope, tenant string) string {
	return cacheStoreID + "\x00" + string(scope) + "\x00" + tenant
}

func (m *MemoryKeyedCacheIndex) GetKeyedCache(_ context.Context, cacheStoreID string, scope storage.Scope, tenant, key string) (KeyedCacheRecord, bool, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	bucket := m.records[keyedCachePartition(cacheStoreID, scope, tenant)]
	if bucket == nil {
		return KeyedCacheRecord{}, false, nil
	}
	rec, ok := bucket[key]
	return rec, ok, nil
}

func (m *MemoryKeyedCacheIndex) ListKeyedCacheByPrefix(_ context.Context, cacheStoreID string, scope storage.Scope, tenant, prefix string) ([]KeyedCacheRecord, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	bucket := m.records[keyedCachePartition(cacheStoreID, scope, tenant)]
	if bucket == nil {
		return nil, nil
	}
	var out []KeyedCacheRecord
	for key, rec := range bucket {
		if strings.HasPrefix(key, prefix) {
			out = append(out, rec)
		}
	}
	return out, nil
}

func (m *MemoryKeyedCacheIndex) PutKeyedCache(_ context.Context, cacheStoreID string, scope storage.Scope, tenant string, rec KeyedCacheRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	part := keyedCachePartition(cacheStoreID, scope, tenant)
	bucket := m.records[part]
	if bucket == nil {
		bucket = make(map[string]KeyedCacheRecord)
		m.records[part] = bucket
	}
	bucket[rec.Key] = rec
	return nil
}

func setupKeyedCacheTestStore(t *testing.T, trustTier, tenantID string) (*memEntityStore, func(context.Context, domain.EntityKind, string, any) error, string, string, string) {
	t.Helper()
	store := newMemEntityStore()
	csID := "csh_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	prfID := "prf_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	jobID := "job_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	poolID := "polp_01ARZ3NDEKTSV4RRFFQ69G5FAV"

	store.put(domain.KindCacheStore, csID, domain.CacheStore{
		ID:            csID,
		PresignTTLSec: 300,
		PartSizeBytes: 8 << 20,
		NamespacePolicy: domain.NamespacePolicy{
			Trusted:   "trusted-cache",
			Untrusted: "untrusted-cache",
		},
	})
	store.put(domain.KindExecutionProfile, prfID, domain.ExecutionProfile{
		ID:           prfID,
		CachePolicy:  "shared",
		CacheStoreID: &csID,
	})
	store.put(domain.KindJob, jobID, domain.Job{
		ID:        jobID,
		TenantID:  tenantID,
		ProfileID: prfID,
		TrustTier: trustTier,
	})
	loadJSON := func(ctx context.Context, kind domain.EntityKind, id string, dst any) error {
		raw, _, err := store.Load(ctx, kind, id)
		if err != nil {
			return err
		}
		return json.Unmarshal(raw, dst)
	}
	return store, loadJSON, csID, poolID, jobID
}

type recordingKeyedPresigner struct {
	lastInput CachePresignBatchInput
}

func (r *recordingKeyedPresigner) PresignCacheBatch(_ context.Context, in CachePresignBatchInput) ([]PresignedCacheItem, error) {
	r.lastInput = in
	exp := time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)
	out := make([]PresignedCacheItem, len(in.Items))
	for i, item := range in.Items {
		out[i] = PresignedCacheItem{
			Key:       item.Key,
			Method:    item.Method,
			URL:       "https://cache.example.invalid/" + item.Key,
			ExpiresAt: exp,
			Headers:   map[string]string{"x-cache-scope": in.TrustTier},
		}
	}
	return out, nil
}

func TestResolveKeyedCacheExactPrefixAndTenantIsolation(t *testing.T) {
	entities, loadJSON, csID, poolID, jobID := setupKeyedCacheTestStore(t, "trusted", "tenant-a")
	idx := NewMemoryKeyedCacheIndex()
	presigner := &recordingKeyedPresigner{}
	shaOld := strings.Repeat("a", 64)
	shaNew := strings.Repeat("b", 64)
	shaExact := strings.Repeat("c", 64)
	shaOther := strings.Repeat("d", 64)

	t1 := time.Date(2027, 1, 1, 10, 0, 0, 0, time.UTC)
	t2 := time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)
	t3 := time.Date(2027, 1, 1, 14, 0, 0, 0, time.UTC)

	_ = idx.PutKeyedCache(context.Background(), csID, storage.ScopeTrusted, "tenant-a", KeyedCacheRecord{
		Key: "Linux-node-old", ObjectKey: "keyed/v1/Linux-node-old.tar.gz", SHA256: shaOld, SizeBytes: 100, CreatedAt: t1,
	})
	_ = idx.PutKeyedCache(context.Background(), csID, storage.ScopeTrusted, "tenant-a", KeyedCacheRecord{
		Key: "Linux-node-new", ObjectKey: "keyed/v1/Linux-node-new.tar.gz", SHA256: shaNew, SizeBytes: 200, CreatedAt: t2,
	})
	_ = idx.PutKeyedCache(context.Background(), csID, storage.ScopeTrusted, "tenant-a", KeyedCacheRecord{
		Key: "Linux-node-exact", ObjectKey: "keyed/v1/Linux-node-exact.tar.gz", SHA256: shaExact, SizeBytes: 300, CreatedAt: t1,
	})
	// Other tenant and untrusted scope records must never leak into tenant-a/trusted.
	_ = idx.PutKeyedCache(context.Background(), csID, storage.ScopeTrusted, "tenant-b", KeyedCacheRecord{
		Key: "Linux-node-cross", ObjectKey: "keyed/v1/Linux-node-cross.tar.gz", SHA256: shaOther, SizeBytes: 999, CreatedAt: t3,
	})
	_ = idx.PutKeyedCache(context.Background(), csID, storage.ScopeUntrusted, "tenant-a", KeyedCacheRecord{
		Key: "Linux-node-untrusted", ObjectKey: "keyed/v1/Linux-node-untrusted.tar.gz", SHA256: shaOther, SizeBytes: 999, CreatedAt: t3,
	})

	idErr := func(err error) error { return err }

	// 1. Exact hit wins over newer prefix entries.
	resp, _, err := ResolveKeyedCache(context.Background(), presigner, idx, entities, loadJSON, "att_1", poolID, jobID, KeyedCacheResolveRequest{
		Key:         "Linux-node-exact",
		RestoreKeys: []string{"Linux-node-"},
	}, idErr, testErrs)
	if err != nil {
		t.Fatalf("exact ResolveKeyedCache: %v", err)
	}
	if !resp.Hit || resp.MatchType != KeyedCacheMatchExact || resp.MatchedKey != "Linux-node-exact" || resp.SHA256 != shaExact {
		t.Fatalf("unexpected exact response: %+v", resp)
	}

	// 2. Prefix fallback selects newest entry within (scope, tenant) and ignores other tenants/scopes.
	resp, _, err = ResolveKeyedCache(context.Background(), presigner, idx, entities, loadJSON, "att_1", poolID, jobID, KeyedCacheResolveRequest{
		Key:         "Linux-node-miss",
		RestoreKeys: []string{"Linux-rust-", "Linux-node-"},
	}, idErr, testErrs)
	if err != nil {
		t.Fatalf("prefix ResolveKeyedCache: %v", err)
	}
	if !resp.Hit || resp.MatchType != KeyedCacheMatchPrefix || resp.MatchedKey != "Linux-node-new" || resp.SHA256 != shaNew {
		t.Fatalf("unexpected prefix response: %+v", resp)
	}

	// 3. Complete miss returns Hit=false without error.
	resp, _, err = ResolveKeyedCache(context.Background(), presigner, idx, entities, loadJSON, "att_1", poolID, jobID, KeyedCacheResolveRequest{
		Key:         "Linux-python-1",
		RestoreKeys: []string{"Linux-python-"},
	}, idErr, testErrs)
	if err != nil {
		t.Fatalf("miss ResolveKeyedCache: %v", err)
	}
	if resp.Hit || resp.MatchType != KeyedCacheMatchMiss || resp.URL != "" {
		t.Fatalf("unexpected miss response: %+v", resp)
	}
}

func TestUntrustedKeyedCacheReadOnlyAndPutForbidden(t *testing.T) {
	entities, loadJSON, csID, poolID, jobID := setupKeyedCacheTestStore(t, "untrusted", "tenant-a")
	idx := NewMemoryKeyedCacheIndex()
	presigner := &recordingKeyedPresigner{}
	sha := strings.Repeat("e", 64)
	_ = idx.PutKeyedCache(context.Background(), csID, storage.ScopeUntrusted, "tenant-a", KeyedCacheRecord{
		Key: "pr-node-1", ObjectKey: "keyed/v1/pr-node-1.tar.gz", SHA256: sha, SizeBytes: 42, CreatedAt: time.Now().UTC(),
	})

	idErr := func(err error) error { return err }

	// Untrusted GET succeeds in read-only mode.
	resp, _, err := ResolveKeyedCache(context.Background(), presigner, idx, entities, loadJSON, "att_u", poolID, jobID, KeyedCacheResolveRequest{
		Key: "pr-node-1",
	}, idErr, testErrs)
	if err != nil {
		t.Fatalf("untrusted GET failed: %v", err)
	}
	if !resp.Hit || presigner.lastInput.Items[0].Method != http.MethodGet {
		t.Fatalf("expected GET hit for untrusted attempt, got %+v", resp)
	}

	// Untrusted PUT save MUST fail with Forbidden.
	_, _, err = PresignKeyedCacheSave(context.Background(), presigner, entities, loadJSON, "att_u", poolID, jobID, KeyedCacheSaveRequest{
		Key: "pr-node-2", SHA256: sha, SizeBytes: 42,
	}, idErr, testErrs)
	if !errors.Is(err, testErrs.Forbidden) {
		t.Fatalf("expected Forbidden for untrusted save, got %v", err)
	}

	// Untrusted Commit MUST also fail with Forbidden.
	_, _, err = CommitKeyedCache(context.Background(), idx, entities, loadJSON, time.Now().UTC(), "att_u", poolID, jobID, KeyedCacheCommitRequest{
		Key: "pr-node-2", SHA256: sha, SizeBytes: 42,
	}, testErrs)
	if !errors.Is(err, testErrs.Forbidden) {
		t.Fatalf("expected Forbidden for untrusted commit, got %v", err)
	}
}

func TestTrustedKeyedCacheSaveCommitAndOutcomeLearning(t *testing.T) {
	entities, loadJSON, _, poolID, jobID := setupKeyedCacheTestStore(t, "trusted", "tenant-a")
	idx := NewMemoryKeyedCacheIndex()
	presigner := &recordingKeyedPresigner{}
	sha := strings.Repeat("f", 64)
	idErr := func(err error) error { return err }

	saveResp, _, err := PresignKeyedCacheSave(context.Background(), presigner, entities, loadJSON, "att_t", poolID, jobID, KeyedCacheSaveRequest{
		Key: "node-v1", SHA256: sha, SizeBytes: 512,
	}, idErr, testErrs)
	if err != nil {
		t.Fatalf("trusted save failed: %v", err)
	}
	if saveResp.ObjectKey != "keyed/v1/node-v1.tar.gz" || presigner.lastInput.Items[0].Method != http.MethodPut {
		t.Fatalf("unexpected save response: %+v", saveResp)
	}

	commitResp, _, err := CommitKeyedCache(context.Background(), idx, entities, loadJSON, time.Date(2027, 1, 2, 1, 0, 0, 0, time.UTC), "att_t", poolID, jobID, KeyedCacheCommitRequest{
		Key: "node-v1", SHA256: sha, SizeBytes: 512,
	}, testErrs)
	if err != nil {
		t.Fatalf("trusted commit failed: %v", err)
	}
	if commitResp.SHA256 != sha || commitResp.SizeBytes != 512 {
		t.Fatalf("unexpected commit response: %+v", commitResp)
	}

	// Verify warm telemetry integrates cleanly with BuildOutcomeLearning.
	dur := int64(250)
	usage := int64(5)
	learning := BuildOutcomeLearning(&dur, 0, 0, &usage, 0.25, 0.1, &domain.AttemptCacheTelemetry{
		Hits:                2,
		Misses:              0,
		RemoteHits:          2,
		RemoteDownloadBytes: 4096,
		RemoteLatencyMS:     18,
	})
	if !learning.HasCacheOutcome || learning.CacheHitRatioMicro != 1_000_000 {
		t.Fatalf("unexpected outcome learning: %+v", learning)
	}
}
