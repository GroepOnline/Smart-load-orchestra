package cachetelemetry

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

const backfillMarkerVersion = "1"

// Rollup holds the atomic cluster-wide cache telemetry totals maintained in
// the same-slot Valkey rollup hash.
type Rollup struct {
	SampleAttempts      int64
	Hits                int64
	Misses              int64
	RemoteHits          int64
	RemoteMisses        int64
	RemoteDownloadBytes int64
	RemoteUploadBytes   int64
}

// MigrationReport summarizes one idempotent backfill pass for the same-slot
// attempt cache-telemetry rollup hash.
type MigrationReport struct {
	ScannedAttempts  int
	SampledAttempts  int
	AlreadyCompleted bool
}

// RollupKey returns the same-slot hash "{tenant:ctl-attempt}:rollup:cache_telemetry".
func RollupKey() string {
	return "{tenant:ctl-attempt}:rollup:cache_telemetry"
}

// BackfillCompleteKey returns the same-slot durable completion marker for the
// one-time cache-telemetry rollup startup backfill.
func BackfillCompleteKey() string {
	return "{tenant:ctl-attempt}:rollup-cache-telemetry-backfill-complete"
}

func parseField(raw map[string]string, field string) (int64, error) {
	v, ok := raw[field]
	if !ok || v == "" {
		return 0, nil
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("redisstore: invalid cache telemetry rollup field %q=%q: %w", field, v, err)
	}
	return n, nil
}

// LoadRollup reads the cluster-wide attempt cache-telemetry rollup hash in one
// O(1) Valkey HGETALL command.
func LoadRollup(ctx context.Context, c redis.Cmdable) (Rollup, error) {
	key := RollupKey()
	fields, err := c.HGetAll(ctx, key).Result()
	if err != nil {
		return Rollup{}, fmt.Errorf("redisstore: read attempt cache telemetry rollup %q: %w", key, err)
	}
	if len(fields) == 0 {
		return Rollup{}, nil
	}
	var out Rollup
	if out.SampleAttempts, err = parseField(fields, "sample_attempts"); err != nil {
		return Rollup{}, err
	}
	if out.Hits, err = parseField(fields, "hits"); err != nil {
		return Rollup{}, err
	}
	if out.Misses, err = parseField(fields, "misses"); err != nil {
		return Rollup{}, err
	}
	if out.RemoteHits, err = parseField(fields, "remote_hits"); err != nil {
		return Rollup{}, err
	}
	if out.RemoteMisses, err = parseField(fields, "remote_misses"); err != nil {
		return Rollup{}, err
	}
	if out.RemoteDownloadBytes, err = parseField(fields, "remote_download_bytes"); err != nil {
		return Rollup{}, err
	}
	if out.RemoteUploadBytes, err = parseField(fields, "remote_upload_bytes"); err != nil {
		return Rollup{}, err
	}
	return out, nil
}

// BackfillRollup performs a one-time idempotent startup backfill seeding
// {tenant:ctl-attempt}:rollup:cache_telemetry from pre-existing attempts and
// records a durable completion marker in the same slot.
func BackfillRollup(
	ctx context.Context,
	cmdableFor func(context.Context, string) (redis.Cmdable, error),
	scanAttempts func(context.Context, string, int) ([]json.RawMessage, string, error),
	scanLimit int,
	errBadInput error,
) (MigrationReport, error) {
	var report MigrationReport
	if scanLimit < 1 {
		return report, errBadInput
	}
	completeKey := BackfillCompleteKey()
	c, err := cmdableFor(ctx, completeKey)
	if err != nil {
		return report, err
	}
	rawMarker, err := c.Get(ctx, completeKey).Result()
	if err != nil && !errors.Is(err, redis.Nil) {
		return report, fmt.Errorf("redisstore: read attempt cache telemetry rollup backfill completion: %w", err)
	}
	if err == nil {
		if rawMarker == backfillMarkerVersion {
			report.AlreadyCompleted = true
			return report, nil
		}
		return report, fmt.Errorf("%w: malformed attempt cache telemetry rollup backfill completion marker", errBadInput)
	}

	var rollup Rollup
	for cursor := ""; ; {
		raws, next, scanErr := scanAttempts(ctx, cursor, scanLimit)
		if scanErr != nil {
			return report, scanErr
		}
		for _, raw := range raws {
			report.ScannedAttempts++
			var att struct {
				CacheTelemetry *domain.AttemptCacheTelemetry `json:"cache_telemetry,omitempty"`
			}
			if err := json.Unmarshal(raw, &att); err != nil {
				return report, fmt.Errorf("%w: decode attempt during cache telemetry rollup backfill: %w", errBadInput, err)
			}
			if att.CacheTelemetry == nil {
				continue
			}
			ct := att.CacheTelemetry
			report.SampledAttempts++
			rollup.SampleAttempts++
			rollup.Hits += max(ct.Hits, 0)
			rollup.Misses += max(ct.Misses, 0)
			rollup.RemoteHits += max(ct.RemoteHits, 0)
			rollup.RemoteMisses += max(ct.RemoteMisses, 0)
			rollup.RemoteDownloadBytes += max(ct.RemoteDownloadBytes, 0)
			rollup.RemoteUploadBytes += max(ct.RemoteUploadBytes, 0)
		}
		if next == "" {
			break
		}
		cursor = next
	}

	rollupKey := RollupKey()
	if err := c.HSet(ctx, rollupKey,
		"sample_attempts", rollup.SampleAttempts,
		"hits", rollup.Hits,
		"misses", rollup.Misses,
		"remote_hits", rollup.RemoteHits,
		"remote_misses", rollup.RemoteMisses,
		"remote_download_bytes", rollup.RemoteDownloadBytes,
		"remote_upload_bytes", rollup.RemoteUploadBytes,
	).Err(); err != nil {
		return report, fmt.Errorf("redisstore: backfill attempt cache telemetry rollup %q: %w", rollupKey, err)
	}
	if err := c.Set(ctx, completeKey, backfillMarkerVersion, 0).Err(); err != nil {
		return report, fmt.Errorf("redisstore: mark attempt cache telemetry rollup backfill complete: %w", err)
	}
	return report, nil
}
