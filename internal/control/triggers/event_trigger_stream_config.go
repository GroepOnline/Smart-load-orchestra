package triggers

import (
	"errors"
	"fmt"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/streamworker"
)

// EventTriggerBootstrapPolicy controls the starting offset when initializing a
// missing Valkey Streams consumer group on "{ev:<shard>}:stream".
type EventTriggerBootstrapPolicy string

const (
	// EventTriggerBootstrapTail starts new consumer groups at "$" (stream tail)
	// so first-deploy upgrades never replay historical stream entries.
	EventTriggerBootstrapTail EventTriggerBootstrapPolicy = "tail"
	// EventTriggerBootstrapBoundedReplay starts new consumer groups at
	// (now - bootstrap_replay_window_ms), strictly bounded within
	// idempotency_done_ttl_ms so replays stay deduplicated.
	EventTriggerBootstrapBoundedReplay EventTriggerBootstrapPolicy = "bounded_replay"
)

// Valid reports whether p is a supported bootstrap offset policy.
func (p EventTriggerBootstrapPolicy) Valid() bool {
	return p == EventTriggerBootstrapTail || p == EventTriggerBootstrapBoundedReplay
}

// EventTriggerStreamFileConfig is the Class-C JSON configuration block in
// configs/control-plane.json for the internal event trigger stream consumer.
// Every field is validated fail-closed with zero hardcoded product defaults.
type EventTriggerStreamFileConfig struct {
	StreamGroup             string `json:"stream_group"`
	OutboxPollIntervalMS    int64  `json:"outbox_poll_interval_ms"`
	OutboxBatchSize         int    `json:"outbox_batch_size"`
	StreamMaxLen            int64  `json:"stream_max_len"`
	StreamReadBlockMS       int64  `json:"stream_read_block_ms"`
	StreamReadBatchSize     int    `json:"stream_read_batch_size"`
	StreamClaimMinIdleMS    int64  `json:"stream_claim_min_idle_ms"`
	StreamClaimIntervalMS   int64  `json:"stream_claim_interval_ms"`
	StreamClaimBatchSize    int    `json:"stream_claim_batch_size"`
	MaxDeliveryAttempts     int    `json:"max_delivery_attempts"`
	BootstrapPolicy         string `json:"bootstrap_policy"`
	BootstrapReplayWindowMS int64  `json:"bootstrap_replay_window_ms"`
	DLQMaxLen               int64  `json:"dlq_max_len"`
	WorkerShutdownTimeoutMS int64  `json:"worker_shutdown_timeout_ms"`
}

// Validate checks every field fail-closed against idempotencyDoneTTLMS.
func (f EventTriggerStreamFileConfig) Validate(idempotencyDoneTTLMS int64) error {
	if err := eventTriggerFileStreamConfig(f).Validate("event_trigger_stream"); err != nil {
		return err
	}
	if err := streamworker.ValidateMillisBounds("event_trigger_stream", f.BootstrapReplayWindowMS); err != nil {
		return err
	}
	if f.MaxDeliveryAttempts < 1 || f.DLQMaxLen < 1 {
		return errors.New("event_trigger_stream max_delivery_attempts and dlq_max_len must be positive")
	}
	return f.validateBootstrap(idempotencyDoneTTLMS)
}

func (f EventTriggerStreamFileConfig) validateBootstrap(idempotencyDoneTTLMS int64) error {
	policy := EventTriggerBootstrapPolicy(f.BootstrapPolicy)
	if !policy.Valid() {
		return fmt.Errorf("event_trigger_stream bootstrap_policy %q must be %q or %q", f.BootstrapPolicy, EventTriggerBootstrapTail, EventTriggerBootstrapBoundedReplay)
	}
	if f.BootstrapReplayWindowMS < 0 {
		return errors.New("event_trigger_stream bootstrap_replay_window_ms must be non-negative")
	}
	if policy == EventTriggerBootstrapBoundedReplay && f.BootstrapReplayWindowMS < 1 {
		return errors.New("event_trigger_stream bootstrap_replay_window_ms must be positive when bootstrap_policy is bounded_replay")
	}
	if idempotencyDoneTTLMS < 1 {
		return errors.New("event_trigger_stream requires positive idempotency_done_ttl_ms")
	}
	if f.BootstrapReplayWindowMS > idempotencyDoneTTLMS {
		return fmt.Errorf("event_trigger_stream bootstrap_replay_window_ms (%d) must not exceed idempotency_done_ttl_ms (%d)", f.BootstrapReplayWindowMS, idempotencyDoneTTLMS)
	}
	return nil
}

// RuntimeConfig converts a validated file config into an EventTriggerStreamConfig.
func (f EventTriggerStreamFileConfig) RuntimeConfig(eventShardCount int, consumerName string, idempotencyDoneTTL time.Duration) (EventTriggerStreamConfig, error) {
	if err := streamworker.ValidateMillisBounds("event_trigger_stream",
		f.OutboxPollIntervalMS,
		f.StreamReadBlockMS,
		f.StreamClaimMinIdleMS,
		f.StreamClaimIntervalMS,
		f.WorkerShutdownTimeoutMS,
		f.BootstrapReplayWindowMS,
	); err != nil {
		return EventTriggerStreamConfig{}, err
	}
	cfg := EventTriggerStreamConfig{
		EventShardCount:       eventShardCount,
		StreamGroup:           f.StreamGroup,
		ConsumerName:          consumerName,
		OutboxPollInterval:    time.Duration(f.OutboxPollIntervalMS) * time.Millisecond,
		OutboxBatchSize:       f.OutboxBatchSize,
		StreamMaxLen:          f.StreamMaxLen,
		StreamReadBlock:       time.Duration(f.StreamReadBlockMS) * time.Millisecond,
		StreamReadBatchSize:   f.StreamReadBatchSize,
		StreamClaimMinIdle:    time.Duration(f.StreamClaimMinIdleMS) * time.Millisecond,
		StreamClaimInterval:   time.Duration(f.StreamClaimIntervalMS) * time.Millisecond,
		StreamClaimBatchSize:  f.StreamClaimBatchSize,
		MaxDeliveryAttempts:   f.MaxDeliveryAttempts,
		BootstrapPolicy:       EventTriggerBootstrapPolicy(f.BootstrapPolicy),
		BootstrapReplayWindow: time.Duration(f.BootstrapReplayWindowMS) * time.Millisecond,
		IdempotencyDoneTTL:    idempotencyDoneTTL,
		DLQMaxLen:             f.DLQMaxLen,
		WorkerShutdownTimeout: time.Duration(f.WorkerShutdownTimeoutMS) * time.Millisecond,
	}
	if err := cfg.Validate(); err != nil {
		return EventTriggerStreamConfig{}, err
	}
	return cfg, nil
}

// BuildConsumer converts f into a validated EventTriggerStreamConfig and
// constructs a ready EventTriggerStreamConsumer with deps.
func (f EventTriggerStreamFileConfig) BuildConsumer(eventShardCount int, consumerName string, idempotencyDoneTTL time.Duration, deps EventTriggerStreamDeps) (*EventTriggerStreamConsumer, error) {
	cfg, err := f.RuntimeConfig(eventShardCount, consumerName, idempotencyDoneTTL)
	if err != nil {
		return nil, err
	}
	return NewEventTriggerStreamConsumer(cfg, deps)
}

// EventTriggerStreamConfig configures EventTriggerStreamConsumer runtime loops.
type EventTriggerStreamConfig struct {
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
	MaxDeliveryAttempts   int
	BootstrapPolicy       EventTriggerBootstrapPolicy
	BootstrapReplayWindow time.Duration
	IdempotencyDoneTTL    time.Duration
	DLQMaxLen             int64
	WorkerShutdownTimeout time.Duration
}

// Validate fail-closed checks all EventTriggerStreamConfig fields.
func (c EventTriggerStreamConfig) Validate() error {
	if !domain.ValidEventShardCount(c.EventShardCount) {
		return fmt.Errorf("control: EventShardCount %d must be between 1 and %d", c.EventShardCount, domain.EventShardCount)
	}
	if err := eventTriggerStreamWorkerConfig(c).Validate(); err != nil {
		return fmt.Errorf("control: %w", err)
	}
	if c.MaxDeliveryAttempts < 1 || c.DLQMaxLen < 1 {
		return errors.New("control: max delivery attempts >= 1 and dlq max len >= 1 required")
	}
	return c.validateBootstrap()
}

func (c EventTriggerStreamConfig) validateBootstrap() error {
	if !c.BootstrapPolicy.Valid() {
		return fmt.Errorf("control: invalid BootstrapPolicy %q", c.BootstrapPolicy)
	}
	if c.BootstrapReplayWindow < 0 {
		return errors.New("control: BootstrapReplayWindow must be >= 0")
	}
	if c.BootstrapPolicy == EventTriggerBootstrapBoundedReplay && c.BootstrapReplayWindow < time.Millisecond {
		return errors.New("control: BootstrapReplayWindow must be >= 1ms when BootstrapPolicy is bounded_replay")
	}
	if c.IdempotencyDoneTTL < time.Millisecond {
		return errors.New("control: IdempotencyDoneTTL must be >= 1ms")
	}
	if c.BootstrapReplayWindow > c.IdempotencyDoneTTL {
		return fmt.Errorf("control: BootstrapReplayWindow (%s) must not exceed IdempotencyDoneTTL (%s)", c.BootstrapReplayWindow, c.IdempotencyDoneTTL)
	}
	return nil
}

func eventTriggerFileStreamConfig(f EventTriggerStreamFileConfig) streamworker.FileConfig {
	return streamworker.FileConfig{
		StreamGroup:             f.StreamGroup,
		OutboxPollIntervalMS:    f.OutboxPollIntervalMS,
		OutboxBatchSize:         f.OutboxBatchSize,
		StreamMaxLen:            f.StreamMaxLen,
		StreamReadBlockMS:       f.StreamReadBlockMS,
		StreamReadBatchSize:     f.StreamReadBatchSize,
		StreamClaimMinIdleMS:    f.StreamClaimMinIdleMS,
		StreamClaimIntervalMS:   f.StreamClaimIntervalMS,
		StreamClaimBatchSize:    f.StreamClaimBatchSize,
		WorkerShutdownTimeoutMS: f.WorkerShutdownTimeoutMS,
	}
}

func eventTriggerStreamWorkerConfig(c EventTriggerStreamConfig) streamworker.Config {
	return streamworker.Config{
		EventShardCount:       c.EventShardCount,
		Shards:                c.Shards,
		StreamGroup:           c.StreamGroup,
		ConsumerName:          c.ConsumerName,
		OutboxPollInterval:    c.OutboxPollInterval,
		OutboxBatchSize:       c.OutboxBatchSize,
		StreamMaxLen:          c.StreamMaxLen,
		StreamReadBlock:       c.StreamReadBlock,
		StreamReadBatchSize:   c.StreamReadBatchSize,
		StreamClaimMinIdle:    c.StreamClaimMinIdle,
		StreamClaimInterval:   c.StreamClaimInterval,
		StreamClaimBatchSize:  c.StreamClaimBatchSize,
		WorkerShutdownTimeout: c.WorkerShutdownTimeout,
	}
}
