package cachepresign

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/storage"
	"github.com/redis/go-redis/v9"
)

type redisKeyedCacheIndex struct {
	slots redisstore.SlotClientProvider
}

// NewRedisKeyedCacheIndex returns a KeyedCacheIndex backed by the Valkey/Redis
// slot client provider, isolated per (cacheStoreID, scope, tenant) hash tag.
func NewRedisKeyedCacheIndex(slots redisstore.SlotClientProvider) KeyedCacheIndex {
	if slots == nil {
		return nil
	}
	return redisKeyedCacheIndex{slots: slots}
}

func keyedCacheRedisKey(cacheStoreID string, scope storage.Scope, tenant string) string {
	return fmt.Sprintf("{cache:%s:%s:%s}:keyed", cacheStoreID, string(scope), tenant)
}

func (r redisKeyedCacheIndex) GetKeyedCache(ctx context.Context, cacheStoreID string, scope storage.Scope, tenant, key string) (KeyedCacheRecord, bool, error) {
	hashKey := keyedCacheRedisKey(cacheStoreID, scope, tenant)
	client, err := r.slots.Cmdable(ctx, hashKey)
	if err != nil {
		return KeyedCacheRecord{}, false, err
	}
	raw, err := client.HGet(ctx, hashKey, key).Bytes()
	if errors.Is(err, redis.Nil) {
		return KeyedCacheRecord{}, false, nil
	}
	if err != nil {
		return KeyedCacheRecord{}, false, err
	}
	var rec KeyedCacheRecord
	if err := json.Unmarshal(raw, &rec); err != nil {
		return KeyedCacheRecord{}, false, err
	}
	return rec, true, nil
}

func (r redisKeyedCacheIndex) ListKeyedCacheByPrefix(ctx context.Context, cacheStoreID string, scope storage.Scope, tenant, prefix string) ([]KeyedCacheRecord, error) {
	hashKey := keyedCacheRedisKey(cacheStoreID, scope, tenant)
	client, err := r.slots.Cmdable(ctx, hashKey)
	if err != nil {
		return nil, err
	}
	all, err := client.HGetAll(ctx, hashKey).Result()
	if err != nil {
		return nil, err
	}
	var out []KeyedCacheRecord
	for key, raw := range all {
		if !strings.HasPrefix(key, prefix) {
			continue
		}
		var rec KeyedCacheRecord
		if err := json.Unmarshal([]byte(raw), &rec); err != nil {
			continue
		}
		out = append(out, rec)
	}
	return out, nil
}

func (r redisKeyedCacheIndex) PutKeyedCache(ctx context.Context, cacheStoreID string, scope storage.Scope, tenant string, rec KeyedCacheRecord) error {
	hashKey := keyedCacheRedisKey(cacheStoreID, scope, tenant)
	client, err := r.slots.Cmdable(ctx, hashKey)
	if err != nil {
		return err
	}
	encoded, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	return client.HSet(ctx, hashKey, rec.Key, encoded).Err()
}
