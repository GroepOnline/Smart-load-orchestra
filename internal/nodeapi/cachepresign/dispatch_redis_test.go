package cachepresign

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	nodehttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/node"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/storage"
)

type fakeHashCmdable struct {
	redis.Cmdable
	hashes map[string]map[string]string
	hgetEr error
	hallEr error
	hsetEr error
}

func (f *fakeHashCmdable) HGet(_ context.Context, key, field string) *redis.StringCmd {
	if f.hgetEr != nil {
		return redis.NewStringResult("", f.hgetEr)
	}
	if m := f.hashes[key]; m != nil {
		if v, ok := m[field]; ok {
			return redis.NewStringResult(v, nil)
		}
	}
	return redis.NewStringResult("", redis.Nil)
}

func (f *fakeHashCmdable) HGetAll(_ context.Context, key string) *redis.MapStringStringCmd {
	if f.hallEr != nil {
		return redis.NewMapStringStringResult(nil, f.hallEr)
	}
	out := make(map[string]string)
	if m := f.hashes[key]; m != nil {
		maps.Copy(out, m)
	}
	return redis.NewMapStringStringResult(out, nil)
}

func (f *fakeHashCmdable) HSet(_ context.Context, key string, values ...any) *redis.IntCmd {
	if f.hsetEr != nil {
		return redis.NewIntResult(0, f.hsetEr)
	}
	if f.hashes == nil {
		f.hashes = make(map[string]map[string]string)
	}
	if f.hashes[key] == nil {
		f.hashes[key] = make(map[string]string)
	}
	field, _ := values[0].(string)
	switch v := values[1].(type) {
	case []byte:
		f.hashes[key][field] = string(v)
	case string:
		f.hashes[key][field] = v
	}
	return redis.NewIntResult(1, nil)
}

type stubSlotProvider struct {
	redisstore.DurabilityPin
	client redis.Cmdable
	err    error
}

func (s stubSlotProvider) Cmdable(_ context.Context, _ string) (redis.Cmdable, error) {
	if s.err != nil {
		return nil, s.err
	}
	return s.client, nil
}

func (s stubSlotProvider) ScanSlot(_ context.Context, _, _ string, _ int64) ([]string, error) {
	return nil, nil
}

func TestRedisKeyedCacheIndex(t *testing.T) {
	t.Parallel()

	if NewRedisKeyedCacheIndex(nil) != nil {
		t.Fatal("expected nil index when slots is nil")
	}

	fake := &fakeHashCmdable{}
	idx := NewRedisKeyedCacheIndex(stubSlotProvider{client: fake})
	ctx := context.Background()

	if _, ok, err := idx.GetKeyedCache(ctx, "csh_1", storage.ScopeTrusted, "t1", "missing"); err != nil || ok {
		t.Fatalf("GetKeyedCache miss = (%v, %v), want (false, nil)", ok, err)
	}

	rec1 := KeyedCacheRecord{Key: "go-linux-aaa", SHA256: strings.Repeat("a", 64), SizeBytes: 100, CreatedAt: time.Date(2027, 1, 2, 10, 0, 0, 0, time.UTC)}
	rec2 := KeyedCacheRecord{Key: "go-linux-bbb", SHA256: strings.Repeat("b", 64), SizeBytes: 200, CreatedAt: time.Date(2027, 1, 2, 11, 0, 0, 0, time.UTC)}
	rec3 := KeyedCacheRecord{Key: "uv-linux-ccc", SHA256: strings.Repeat("c", 64), SizeBytes: 300, CreatedAt: time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)}
	for _, r := range []KeyedCacheRecord{rec1, rec2, rec3} {
		if err := idx.PutKeyedCache(ctx, "csh_1", storage.ScopeTrusted, "t1", r); err != nil {
			t.Fatalf("PutKeyedCache(%s): %v", r.Key, err)
		}
	}

	got, ok, err := idx.GetKeyedCache(ctx, "csh_1", storage.ScopeTrusted, "t1", "go-linux-aaa")
	if err != nil || !ok || got.SHA256 != rec1.SHA256 {
		t.Fatalf("GetKeyedCache = (%+v, %v, %v)", got, ok, err)
	}

	hashKey := keyedCacheRedisKey("csh_1", storage.ScopeTrusted, "t1")
	fake.hashes[hashKey]["go-linux-corrupt"] = "{bad-json"
	if _, _, err := idx.GetKeyedCache(ctx, "csh_1", storage.ScopeTrusted, "t1", "go-linux-corrupt"); err == nil {
		t.Fatal("expected unmarshal error on corrupt record")
	}

	matches, err := idx.ListKeyedCacheByPrefix(ctx, "csh_1", storage.ScopeTrusted, "t1", "go-linux-")
	if err != nil || len(matches) != 2 {
		t.Fatalf("ListKeyedCacheByPrefix = (%d matches, %v), want 2", len(matches), err)
	}

	errRedis := errors.New("redis down")
	fake.hgetEr, fake.hallEr = errRedis, errRedis
	if _, _, err := idx.GetKeyedCache(ctx, "csh_1", storage.ScopeTrusted, "t1", "go-linux-aaa"); !errors.Is(err, errRedis) {
		t.Fatalf("GetKeyedCache redis err = %v", err)
	}
	if _, err := idx.ListKeyedCacheByPrefix(ctx, "csh_1", storage.ScopeTrusted, "t1", "go-"); !errors.Is(err, errRedis) {
		t.Fatalf("ListKeyedCacheByPrefix redis err = %v", err)
	}

	errSlot := errors.New("slot unavailable")
	errIdx := NewRedisKeyedCacheIndex(stubSlotProvider{err: errSlot})
	if _, _, err := errIdx.GetKeyedCache(ctx, "csh_1", storage.ScopeTrusted, "t1", "k"); !errors.Is(err, errSlot) {
		t.Fatalf("GetKeyedCache slot err = %v", err)
	}
	if _, err := errIdx.ListKeyedCacheByPrefix(ctx, "csh_1", storage.ScopeTrusted, "t1", "k"); !errors.Is(err, errSlot) {
		t.Fatalf("ListKeyedCacheByPrefix slot err = %v", err)
	}
	if err := errIdx.PutKeyedCache(ctx, "csh_1", storage.ScopeTrusted, "t1", rec1); !errors.Is(err, errSlot) {
		t.Fatalf("PutKeyedCache slot err = %v", err)
	}
}

func TestDispatcherHTTPHandlers(t *testing.T) {
	t.Parallel()

	entities, loadJSON, _, poolID, jobID := setupKeyedCacheTestStore(t, "trusted", "tenant-a")
	idx := NewMemoryKeyedCacheIndex()
	presigner := &recordingKeyedPresigner{}
	errNotImpl := errors.New("not implemented")
	sentinels := ErrorSentinels{
		Unprocessable: errors.New("unprocessable"),
		Forbidden:     errors.New("forbidden"),
		NotFound:      errors.New("not found"),
		Conflict:      errors.New("conflict"),
	}
	runMut := func(_ context.Context, _, _, _ string, _ int64, _ string, _ []byte, exec func(string, string) ([]byte, error)) (int, []byte, error) {
		raw, err := exec(poolID, jobID)
		if err != nil {
			return http.StatusBadRequest, nil, err
		}
		return http.StatusOK, raw, nil
	}

	d := Dispatcher{
		Presigner:      presigner,
		Index:          idx,
		Entities:       entities,
		LoadEntityJSON: loadJSON,
		Now:            func() time.Time { return time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC) },
		TranslateErr:   func(err error) error { return err },
		Errors:         sentinels,
		NotImplemented: errNotImpl,
		RunMutation:    runMut,
	}
	ctx := context.Background()
	sha := strings.Repeat("a", 64)

	noPresigner := d
	noPresigner.Presigner = nil
	if _, _, _, err := noPresigner.Batch(ctx, "sys_1", "att_1", 1, nil, "idem", nil); !errors.Is(err, errNotImpl) {
		t.Fatalf("Batch nil presigner = %v", err)
	}
	if _, _, err := noPresigner.ResolveHTTP(ctx, "sys_1", "att_1", 1, nodehttp.KeyedCacheResolveRequest{Key: "k"}, "idem", nil); !errors.Is(err, errNotImpl) {
		t.Fatalf("ResolveHTTP nil presigner = %v", err)
	}
	if _, _, err := noPresigner.SaveHTTP(ctx, "sys_1", "att_1", 1, nodehttp.KeyedCacheSaveRequest{Key: "k", Sha256: sha, SizeBytes: 10}, "idem", nil); !errors.Is(err, errNotImpl) {
		t.Fatalf("SaveHTTP nil presigner = %v", err)
	}
	if _, _, err := noPresigner.CommitHTTP(ctx, "sys_1", "att_1", 1, nodehttp.KeyedCacheCommitRequest{Key: "k", Sha256: sha, SizeBytes: 10}, "idem", nil); !errors.Is(err, errNotImpl) {
		t.Fatalf("CommitHTTP nil presigner = %v", err)
	}

	if _, _, _, err := d.Batch(ctx, "sys_1", "att_1", 1, nil, "idem", nil); !errors.Is(err, sentinels.Unprocessable) {
		t.Fatalf("Batch empty items = %v", err)
	}
	if _, _, err := d.ResolveHTTP(ctx, "sys_1", "att_1", 1, nodehttp.KeyedCacheResolveRequest{Key: ""}, "idem", nil); !errors.Is(err, sentinels.Unprocessable) {
		t.Fatalf("ResolveHTTP empty key = %v", err)
	}
	if _, _, err := d.SaveHTTP(ctx, "sys_1", "att_1", 1, nodehttp.KeyedCacheSaveRequest{Key: "k", Sha256: "bad", SizeBytes: 10}, "idem", nil); !errors.Is(err, sentinels.Unprocessable) {
		t.Fatalf("SaveHTTP bad sha = %v", err)
	}
	if _, _, err := d.CommitHTTP(ctx, "sys_1", "att_1", 1, nodehttp.KeyedCacheCommitRequest{Key: "k", Sha256: "bad", SizeBytes: 10}, "idem", nil); !errors.Is(err, sentinels.Unprocessable) {
		t.Fatalf("CommitHTTP bad sha = %v", err)
	}

	batchItems := []CachePresignItem{{Key: "action/" + sha, Method: http.MethodGet}}
	resp, status, raw, err := d.Batch(ctx, "sys_1", "att_1", 1, batchItems, "idem-b", nil)
	if err != nil || status != http.StatusOK || len(resp.Items) != 1 || len(raw) == 0 {
		t.Fatalf("Batch happy = (%+v, %d, %v)", resp, status, err)
	}

	replayD := d
	replayD.RunMutation = func(_ context.Context, _, _, _ string, _ int64, _ string, _ []byte, _ func(string, string) ([]byte, error)) (int, []byte, error) {
		return http.StatusOK, raw, nil
	}
	replayed, status, _, err := replayD.Batch(ctx, "sys_1", "att_1", 1, batchItems, "idem-b", nil)
	if err != nil || status != http.StatusOK || len(replayed.Items) != 1 {
		t.Fatalf("Batch replay = (%+v, %d, %v)", replayed, status, err)
	}

	if status, body, err := d.SaveHTTP(ctx, "sys_1", "att_1", 1, nodehttp.KeyedCacheSaveRequest{Key: "go-k1", Sha256: sha, SizeBytes: 42}, "idem-s", nil); err != nil || status != http.StatusOK || len(body) == 0 {
		t.Fatalf("SaveHTTP = (%d, %q, %v)", status, string(body), err)
	}
	if status, body, err := d.CommitHTTP(ctx, "sys_1", "att_1", 1, nodehttp.KeyedCacheCommitRequest{Key: "go-k1", Sha256: sha, SizeBytes: 42}, "idem-c", nil); err != nil || status != http.StatusOK || len(body) == 0 {
		t.Fatalf("CommitHTTP = (%d, %q, %v)", status, string(body), err)
	}
	rks := []string{"go-"}
	status, body, err := d.ResolveHTTP(ctx, "sys_1", "att_1", 1, nodehttp.KeyedCacheResolveRequest{Key: "go-k1", RestoreKeys: &rks}, "idem-r", nil)
	if err != nil || status != http.StatusOK {
		t.Fatalf("ResolveHTTP = (%d, %q, %v)", status, string(body), err)
	}
	var resolved KeyedCacheResolveResponse
	if err := json.Unmarshal(body, &resolved); err != nil || !resolved.Hit || resolved.MatchedKey != "go-k1" {
		t.Fatalf("ResolveHTTP decoded = (%+v, %v)", resolved, err)
	}
}
