package streamworker

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// MaxDurationMillis is the largest whole millisecond interval representable by time.Duration.
const MaxDurationMillis int64 = math.MaxInt64 / int64(time.Millisecond)

// FileConfig holds the shared Class-C JSON stream worker bounds validated by
// both the control plane and relay plane before converting to runtime Config.
type FileConfig struct {
	StreamGroup             string
	OutboxPollIntervalMS    int64
	OutboxBatchSize         int
	StreamMaxLen            int64
	StreamReadBlockMS       int64
	StreamReadBatchSize     int
	StreamClaimMinIdleMS    int64
	StreamClaimIntervalMS   int64
	StreamClaimBatchSize    int
	WorkerShutdownTimeoutMS int64
}

// Validate checks shared stream group token hygiene, millisecond duration
// overflow bounds, and positive numeric bounds fail-closed.
func (f FileConfig) Validate(prefix string) error {
	if err := ValidateStreamToken("stream_group", f.StreamGroup); err != nil {
		return fmt.Errorf("%s: %w", prefix, err)
	}
	if err := ValidateMillisBounds(prefix,
		f.OutboxPollIntervalMS,
		f.StreamReadBlockMS,
		f.StreamClaimMinIdleMS,
		f.StreamClaimIntervalMS,
		f.WorkerShutdownTimeoutMS,
	); err != nil {
		return err
	}
	if f.OutboxPollIntervalMS < 1 || f.OutboxBatchSize < 1 || f.StreamMaxLen < 1 {
		return fmt.Errorf("%s: outbox_poll_interval_ms, outbox_batch_size, and stream_max_len must be positive", prefix)
	}
	if f.StreamReadBlockMS < 1 || f.StreamReadBatchSize < 1 {
		return fmt.Errorf("%s: stream_read_block_ms and stream_read_batch_size must be positive", prefix)
	}
	if f.StreamClaimMinIdleMS < 1 || f.StreamClaimIntervalMS < 1 || f.StreamClaimBatchSize < 1 {
		return fmt.Errorf("%s: stream_claim_min_idle_ms, stream_claim_interval_ms, and stream_claim_batch_size must be positive", prefix)
	}
	if f.WorkerShutdownTimeoutMS < 1 {
		return fmt.Errorf("%s: worker_shutdown_timeout_ms must be positive", prefix)
	}
	return nil
}

// ValidateMillisBounds rejects any millisecond duration that would overflow
// time.Duration when multiplied by time.Millisecond.
func ValidateMillisBounds(prefix string, values ...int64) error {
	for _, v := range values {
		if v > MaxDurationMillis {
			return fmt.Errorf("%s: millisecond durations must not exceed %d", prefix, MaxDurationMillis)
		}
	}
	return nil
}

// ValidateStreamToken rejects empty values, surrounding whitespace, and any
// ASCII control or non-printable character in Valkey stream group or consumer names.
func ValidateStreamToken(name, val string) error {
	if val == "" || strings.TrimSpace(val) != val {
		return fmt.Errorf("%s must be non-empty without surrounding whitespace", name)
	}
	for _, r := range val {
		if r <= 0x20 || r >= 0x7f {
			return fmt.Errorf("%s contains invalid whitespace or control character", name)
		}
	}
	return nil
}

// Config configures the shared Valkey outbox-to-stream worker engine.
type Config struct {
	EventShardCount       int
	Shards                []int
	StreamGroup           string
	ConsumerName          string
	OutboxPollInterval    time.Duration
	OutboxBatchSize       int
	StreamMaxLen          int64
	StreamReadBlock       time.Duration
	StreamReadBatchSize   int
	StreamClaimMinIdle    time.Duration
	StreamClaimInterval   time.Duration
	StreamClaimBatchSize  int
	WorkerShutdownTimeout time.Duration
}

// Validate checks every shared stream worker setting fail-closed.
func (c Config) Validate() error {
	if !domain.ValidEventShardCount(c.EventShardCount) {
		return fmt.Errorf("streamworker: event_shard_count %d must be between 1 and %d", c.EventShardCount, domain.EventShardCount)
	}
	if err := ValidateStreamToken("stream_group", c.StreamGroup); err != nil {
		return fmt.Errorf("streamworker: %w", err)
	}
	if err := ValidateStreamToken("consumer_name", c.ConsumerName); err != nil {
		return fmt.Errorf("streamworker: %w", err)
	}
	if err := c.validateBounds(); err != nil {
		return err
	}
	return c.validateShards()
}

func (c Config) validateBounds() error {
	if c.OutboxPollInterval < time.Millisecond || c.OutboxBatchSize < 1 || c.StreamMaxLen < 1 {
		return errors.New("streamworker: outbox poll interval >= 1ms, outbox batch size >= 1, and stream max len >= 1 required")
	}
	if c.StreamReadBlock < time.Millisecond || c.StreamReadBatchSize < 1 {
		return errors.New("streamworker: stream read block >= 1ms and stream read batch size >= 1 required")
	}
	if c.StreamClaimMinIdle < time.Millisecond || c.StreamClaimInterval < time.Millisecond || c.StreamClaimBatchSize < 1 {
		return errors.New("streamworker: stream claim min idle/interval >= 1ms and claim batch size >= 1 required")
	}
	if c.WorkerShutdownTimeout < time.Millisecond {
		return errors.New("streamworker: worker shutdown timeout >= 1ms required")
	}
	return nil
}

func (c Config) validateShards() error {
	seen := make(map[int]struct{}, len(c.Shards))
	for _, shard := range c.Shards {
		if shard < 0 || shard >= c.EventShardCount {
			return fmt.Errorf("streamworker: shard %d out of [0, %d)", shard, c.EventShardCount)
		}
		if _, dup := seen[shard]; dup {
			return fmt.Errorf("streamworker: duplicate shard %d", shard)
		}
		seen[shard] = struct{}{}
	}
	return nil
}

// ResolvedShards returns a defensive copy of c.Shards, or [0, EventShardCount)
// when c.Shards is empty.
func (c Config) ResolvedShards() []int {
	if len(c.Shards) > 0 {
		return slices.Clone(c.Shards)
	}
	shards := make([]int, c.EventShardCount)
	for i := range shards {
		shards[i] = i
	}
	return shards
}
