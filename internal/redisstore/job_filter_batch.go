package redisstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// maxJobBatchLoadChunk bounds the number of HMGET commands queued per pipeline
// round-trip so large caller slices never create unbounded Valkey pipelines.
const maxJobBatchLoadChunk = 256

// LoadedEntity holds one entity payload and revision returned by a pipelined
// batch read. When Found is false, the entity hash was absent (ErrNotFound).
type LoadedEntity struct {
	ID       string
	Payload  json.RawMessage
	Revision int64
	Found    bool
}

func parseEntityDocFields(entKey string, vals []any) (json.RawMessage, int64, error) {
	if len(vals) != 2 {
		return nil, 0, fmt.Errorf("redisstore: malformed entity record at %q", entKey)
	}
	if vals[0] == nil && vals[1] == nil {
		return nil, 0, ErrNotFound
	}
	if vals[0] == nil || vals[1] == nil {
		return nil, 0, fmt.Errorf("redisstore: malformed entity record at %q", entKey)
	}
	payloadStr, ok1 := vals[0].(string)
	revStr, ok2 := vals[1].(string)
	if !ok1 || !ok2 || payloadStr == "" {
		return nil, 0, fmt.Errorf("redisstore: malformed entity record at %q", entKey)
	}
	rev, err := strconv.ParseInt(revStr, 10, 64)
	if err != nil || rev < 1 {
		return nil, 0, fmt.Errorf("redisstore: invalid revision %q at %q", revStr, entKey)
	}
	return json.RawMessage(payloadStr), rev, nil
}

// JobFilterIndexCardinalities reads ZCARD for each same-slot job filter index
// in a single Valkey pipeline round-trip, returning counts in positional order.
func (s *jobIndexStore) JobFilterIndexCardinalities(ctx context.Context, indexes []JobFilterIndex) ([]int64, error) {
	if len(indexes) == 0 {
		return nil, nil
	}
	keys := make([]string, len(indexes))
	for i, idx := range indexes {
		key, err := resolveJobFilterIndexKey(idx)
		if err != nil {
			return nil, err
		}
		keys[i] = key
	}
	c, err := s.store.pin.Cmdable(ctx, keys[0])
	if err != nil {
		return nil, err
	}
	pipe := c.Pipeline()
	cmds := make([]*redis.IntCmd, len(keys))
	for i, key := range keys {
		cmds[i] = pipe.ZCard(ctx, key)
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return nil, fmt.Errorf("redisstore: pipeline job filter cardinalities: %w", err)
	}
	counts := make([]int64, len(keys))
	for i, cmd := range cmds {
		n, err := cmd.Result()
		if err != nil {
			return nil, fmt.Errorf("redisstore: job filter cardinality %q: %w", keys[i], err)
		}
		counts[i] = n
	}
	return counts, nil
}

// LoadJobsBatch loads payload and revision for every job ID in ids using
// same-slot pipelined HMGet commands, preserving positional order. Missing
// hashes are returned with Found=false instead of aborting the batch.
func (s *jobIndexStore) LoadJobsBatch(ctx context.Context, ids []string) ([]LoadedEntity, error) {
	return s.store.loadEntitiesBatch(ctx, domain.KindJob, ids)
}

// LoadSourcesBatch loads payload and revision for every source ID in ids using
// same-slot pipelined HMGet commands, preserving positional order. Missing
// hashes are returned with Found=false instead of aborting the batch.
func (s *jobIndexStore) LoadSourcesBatch(ctx context.Context, ids []string) ([]LoadedEntity, error) {
	return s.store.loadEntitiesBatch(ctx, domain.KindSource, ids)
}

func (s *jobIndexStore) loadEntitiesBatch(ctx context.Context, kind domain.EntityKind, ids []string) ([]LoadedEntity, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	keys := make([]string, len(ids))
	for i, id := range ids {
		entKey, err := EntitySlotKey(kind, id)
		if err != nil {
			return nil, err
		}
		keys[i] = entKey
	}
	c, err := s.store.pin.Cmdable(ctx, keys[0])
	if err != nil {
		return nil, err
	}
	out := make([]LoadedEntity, len(ids))
	for start := 0; start < len(ids); start += maxJobBatchLoadChunk {
		end := min(start+maxJobBatchLoadChunk, len(ids))
		if err := loadEntityBatchChunk(ctx, c, ids[start:end], keys[start:end], out[start:end]); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func loadEntityBatchChunk(ctx context.Context, c redis.Cmdable, ids, keys []string, dst []LoadedEntity) error {
	pipe := c.Pipeline()
	cmds := make([]*redis.SliceCmd, len(keys))
	for i, key := range keys {
		cmds[i] = pipe.HMGet(ctx, key, "payload", "rev")
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return fmt.Errorf("redisstore: pipeline load entities: %w", err)
	}
	for i, cmd := range cmds {
		vals, err := cmd.Result()
		if err != nil {
			return fmt.Errorf("redisstore: load %q: %w", keys[i], err)
		}
		payload, rev, err := parseEntityDocFields(keys[i], vals)
		if errors.Is(err, ErrNotFound) {
			dst[i] = LoadedEntity{ID: ids[i], Found: false}
			continue
		}
		if err != nil {
			return err
		}
		dst[i] = LoadedEntity{
			ID:       ids[i],
			Payload:  payload,
			Revision: rev,
			Found:    true,
		}
	}
	return nil
}
