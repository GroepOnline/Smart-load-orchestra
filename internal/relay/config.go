package relay

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/valkeyboot"
)

// MaxDurationMillis is the largest whole millisecond interval representable by time.Duration.
const MaxDurationMillis int64 = redisstore.MaxDurationMillis

// WaitAOFConfig holds the Class-C durability pin settings for Valkey writes.
type WaitAOFConfig struct {
	Local     int   `json:"local"`
	Replicas  int   `json:"replicas"`
	TimeoutMS int64 `json:"timeout_ms"`
}

// ValkeyClusterConfig holds Class-C Valkey Cluster topology refresh and retry
// policy values loaded from configs/relay.json.
type ValkeyClusterConfig struct {
	StateReloadIntervalMS int64 `json:"state_reload_interval_ms"`
	MaxRedirects          int   `json:"max_redirects"`
	RetryMinBackoffMS     int64 `json:"retry_min_backoff_ms"`
	RetryMaxBackoffMS     int64 `json:"retry_max_backoff_ms"`
}

// FileConfig is the Class-C JSON configuration loaded from configs/relay.json.
// Every operational interval, timeout, batch size, and limit is explicit with
// zero hardcoded defaults.
type FileConfig struct {
	SchemaVersion                         int                 `json:"schema_version"`
	EventShardCount                       int                 `json:"event_shard_count"`
	StreamGroup                           string              `json:"stream_group"`
	OutboxPollIntervalMS                  int64               `json:"outbox_poll_interval_ms"`
	OutboxBatchSize                       int                 `json:"outbox_batch_size"`
	StreamReadBlockMS                     int64               `json:"stream_read_block_ms"`
	StreamReadBatchSize                   int                 `json:"stream_read_batch_size"`
	StreamClaimMinIdleMS                  int64               `json:"stream_claim_min_idle_ms"`
	StreamClaimIntervalMS                 int64               `json:"stream_claim_interval_ms"`
	StreamClaimBatchSize                  int                 `json:"stream_claim_batch_size"`
	MaxDeliveryAttempts                   int                 `json:"max_delivery_attempts"`
	WebhookDeliveryTimeoutMS              int64               `json:"webhook_delivery_timeout_ms"`
	RetryInitialBackoffMS                 int64               `json:"retry_initial_backoff_ms"`
	RetryMaxBackoffMS                     int64               `json:"retry_max_backoff_ms"`
	RetryMaxRetryAfterMS                  int64               `json:"retry_max_retry_after_ms"`
	DestinationScanPageLimit              int                 `json:"destination_scan_page_limit"`
	DestinationCacheTTLMS                 int64               `json:"destination_cache_ttl_ms"`
	MaxConcurrentDeliveries               int                 `json:"max_concurrent_deliveries"`
	MaxConcurrentDeliveriesPerDestination int                 `json:"max_concurrent_deliveries_per_destination"`
	MaxConcurrentShardMessages            int                 `json:"max_concurrent_shard_messages"`
	StreamMaxLen                          int64               `json:"stream_max_len"`
	SecretMaxBytes                        int64               `json:"secret_max_bytes"`
	WebhookSecretBinding                  string              `json:"webhook_secret_binding"`
	HTTPReadHeaderTimeoutMS               int64               `json:"http_read_header_timeout_ms"`
	HTTPShutdownTimeoutMS                 int64               `json:"http_shutdown_timeout_ms"`
	WorkerShutdownTimeoutMS               int64               `json:"worker_shutdown_timeout_ms"`
	WaitAOF                               WaitAOFConfig       `json:"waitaof"`
	ValkeyCluster                         ValkeyClusterConfig `json:"valkey_cluster"`
}

// Config is the validated runtime configuration for a relay Worker.
type Config struct {
	EventShardCount                       int
	Shards                                []int
	StreamGroup                           string
	ConsumerName                          string
	OutboxPollInterval                    time.Duration
	OutboxBatchSize                       int
	StreamReadBlock                       time.Duration
	StreamReadBatchSize                   int
	StreamClaimMinIdle                    time.Duration
	StreamClaimInterval                   time.Duration
	StreamClaimBatchSize                  int
	MaxDeliveryAttempts                   int
	WebhookDeliveryTimeout                time.Duration
	RetryInitialBackoff                   time.Duration
	RetryMaxBackoff                       time.Duration
	RetryMaxRetryAfter                    time.Duration
	DestinationScanPageLimit              int
	DestinationCacheTTL                   time.Duration
	MaxConcurrentDeliveries               int
	MaxConcurrentDeliveriesPerDestination int
	MaxConcurrentShardMessages            int
	StreamMaxLen                          int64
	SecretMaxBytes                        int64
	WebhookSecretBinding                  string
	HTTPReadHeaderTimeout                 time.Duration
	HTTPShutdownTimeout                   time.Duration
	WorkerShutdownTimeout                 time.Duration
	WritePin                              redisstore.Pin
	ValkeyCluster                         valkeyboot.ClusterRetryConfig
}

// LoadFileConfig reads and strictly validates a Class-C relay configuration file.
func LoadFileConfig(path string) (FileConfig, error) {
	var cfg FileConfig
	raw, err := os.ReadFile(path) //nolint:gosec // reads validated or operator-configured file path
	if err != nil {
		return cfg, fmt.Errorf("relay: read config %s: %w", path, err)
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&cfg); err != nil {
		return cfg, fmt.Errorf("relay: parse config %s: %w", path, err)
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return cfg, fmt.Errorf("relay: parse config %s: trailing JSON data", path)
	}
	if err := cfg.Validate(); err != nil {
		return cfg, err
	}
	return cfg, nil
}

// Validate checks every Class-C field fail-closed.
func (c FileConfig) Validate() error {
	if c.SchemaVersion != 1 {
		return fmt.Errorf("relay: config schema_version must be 1")
	}
	if !domain.ValidEventShardCount(c.EventShardCount) {
		return fmt.Errorf("relay: event_shard_count %d must be between 1 and %d", c.EventShardCount, domain.EventShardCount)
	}
	if err := redisstore.ValidateStreamToken("stream_group", c.StreamGroup); err != nil {
		return fmt.Errorf("relay: %w", err)
	}
	if err := c.validateTimersAndBatches(); err != nil {
		return err
	}
	if c.SecretMaxBytes < 1 || c.WebhookSecretBinding == "" {
		return fmt.Errorf("relay: secret_max_bytes must be positive and webhook_secret_binding is required")
	}
	if c.WaitAOF.Local != 1 || c.WaitAOF.Replicas < 0 || c.WaitAOF.TimeoutMS <= 0 {
		return fmt.Errorf("relay: waitaof requires local=1, replicas >= 0 and timeout_ms > 0")
	}
	return c.validateValkeyCluster()
}

func (c FileConfig) validateValkeyCluster() error {
	vc := c.ValkeyCluster
	if vc.StateReloadIntervalMS < 1 || vc.MaxRedirects < 1 || vc.RetryMinBackoffMS < 1 || vc.RetryMaxBackoffMS < 1 {
		return fmt.Errorf("relay: valkey_cluster state_reload_interval_ms, max_redirects, retry_min_backoff_ms, and retry_max_backoff_ms must be positive")
	}
	if vc.RetryMaxBackoffMS < vc.RetryMinBackoffMS {
		return fmt.Errorf("relay: valkey_cluster retry_max_backoff_ms %d must be >= retry_min_backoff_ms %d", vc.RetryMaxBackoffMS, vc.RetryMinBackoffMS)
	}
	return nil
}

func (c FileConfig) validateTimersAndBatches() error {
	if err := redisstore.ValidateDurationMillisBounds(
		c.OutboxPollIntervalMS, c.StreamReadBlockMS, c.StreamClaimMinIdleMS,
		c.StreamClaimIntervalMS, c.WebhookDeliveryTimeoutMS, c.RetryInitialBackoffMS,
		c.RetryMaxBackoffMS, c.RetryMaxRetryAfterMS, c.DestinationCacheTTLMS,
		c.HTTPReadHeaderTimeoutMS, c.HTTPShutdownTimeoutMS, c.WorkerShutdownTimeoutMS,
		c.WaitAOF.TimeoutMS, c.ValkeyCluster.StateReloadIntervalMS,
		c.ValkeyCluster.RetryMinBackoffMS, c.ValkeyCluster.RetryMaxBackoffMS,
	); err != nil {
		return fmt.Errorf("relay: %w", err)
	}
	if c.OutboxPollIntervalMS < 1 || c.OutboxBatchSize < 1 {
		return fmt.Errorf("relay: outbox_poll_interval_ms and outbox_batch_size must be positive")
	}
	if c.StreamReadBlockMS < 1 || c.StreamReadBatchSize < 1 || c.StreamMaxLen < 1 {
		return fmt.Errorf("relay: stream_read_block_ms, stream_read_batch_size, and stream_max_len must be positive")
	}
	if c.StreamClaimMinIdleMS < 1 || c.StreamClaimIntervalMS < 1 || c.StreamClaimBatchSize < 1 {
		return fmt.Errorf("relay: stream claim idle, interval, and batch size must be positive")
	}
	if c.MaxDeliveryAttempts < 1 || c.WebhookDeliveryTimeoutMS < 1 || c.DestinationScanPageLimit < 1 {
		return fmt.Errorf("relay: delivery attempts, timeout, and destination scan page limit must be positive")
	}
	if err := c.validateRetryAndFanout(); err != nil {
		return err
	}
	return c.validateShutdownTimeouts()
}

func (c FileConfig) validateRetryAndFanout() error {
	if c.RetryInitialBackoffMS < 1 || c.RetryMaxBackoffMS < 1 || c.RetryMaxRetryAfterMS < 1 {
		return fmt.Errorf("relay: retry_initial_backoff_ms, retry_max_backoff_ms, and retry_max_retry_after_ms must be positive")
	}
	if c.RetryMaxBackoffMS < c.RetryInitialBackoffMS {
		return fmt.Errorf("relay: retry_max_backoff_ms %d must be >= retry_initial_backoff_ms %d", c.RetryMaxBackoffMS, c.RetryInitialBackoffMS)
	}
	if c.DestinationCacheTTLMS < 1 || c.MaxConcurrentDeliveries < 1 {
		return fmt.Errorf("relay: destination_cache_ttl_ms and max_concurrent_deliveries must be positive")
	}
	if err := validateConcurrencyLimits(c.MaxConcurrentDeliveries, c.MaxConcurrentDeliveriesPerDestination, c.MaxConcurrentShardMessages); err != nil {
		return err
	}
	return validateRetryBudgetMS(
		c.MaxDeliveryAttempts,
		c.RetryInitialBackoffMS,
		c.RetryMaxBackoffMS,
		c.RetryMaxRetryAfterMS,
		c.WebhookDeliveryTimeoutMS,
		c.StreamClaimMinIdleMS,
		c.WorkerShutdownTimeoutMS,
	)
}

func (c FileConfig) validateShutdownTimeouts() error {
	if c.HTTPReadHeaderTimeoutMS < 1 || c.HTTPShutdownTimeoutMS < 1 {
		return fmt.Errorf("relay: http_read_header_timeout_ms and http_shutdown_timeout_ms must be positive")
	}
	if c.WorkerShutdownTimeoutMS < 1 {
		return fmt.Errorf("relay: worker_shutdown_timeout_ms must be positive")
	}
	return nil
}

// RuntimeConfig converts a validated FileConfig into a typed runtime Config.
func (c FileConfig) RuntimeConfig(consumerName string) (Config, error) {
	if err := c.Validate(); err != nil {
		return Config{}, err
	}
	if err := redisstore.ValidateStreamToken("consumer_name", consumerName); err != nil {
		return Config{}, fmt.Errorf("relay: %w", err)
	}
	shards := make([]int, c.EventShardCount)
	for i := range shards {
		shards[i] = i
	}
	return Config{
		EventShardCount:                       c.EventShardCount,
		Shards:                                shards,
		StreamGroup:                           c.StreamGroup,
		ConsumerName:                          consumerName,
		OutboxPollInterval:                    time.Duration(c.OutboxPollIntervalMS) * time.Millisecond,
		OutboxBatchSize:                       c.OutboxBatchSize,
		StreamReadBlock:                       time.Duration(c.StreamReadBlockMS) * time.Millisecond,
		StreamReadBatchSize:                   c.StreamReadBatchSize,
		StreamClaimMinIdle:                    time.Duration(c.StreamClaimMinIdleMS) * time.Millisecond,
		StreamClaimInterval:                   time.Duration(c.StreamClaimIntervalMS) * time.Millisecond,
		StreamClaimBatchSize:                  c.StreamClaimBatchSize,
		MaxDeliveryAttempts:                   c.MaxDeliveryAttempts,
		WebhookDeliveryTimeout:                time.Duration(c.WebhookDeliveryTimeoutMS) * time.Millisecond,
		RetryInitialBackoff:                   time.Duration(c.RetryInitialBackoffMS) * time.Millisecond,
		RetryMaxBackoff:                       time.Duration(c.RetryMaxBackoffMS) * time.Millisecond,
		RetryMaxRetryAfter:                    time.Duration(c.RetryMaxRetryAfterMS) * time.Millisecond,
		DestinationScanPageLimit:              c.DestinationScanPageLimit,
		DestinationCacheTTL:                   time.Duration(c.DestinationCacheTTLMS) * time.Millisecond,
		MaxConcurrentDeliveries:               c.MaxConcurrentDeliveries,
		MaxConcurrentDeliveriesPerDestination: c.MaxConcurrentDeliveriesPerDestination,
		MaxConcurrentShardMessages:            c.MaxConcurrentShardMessages,
		StreamMaxLen:                          c.StreamMaxLen,
		SecretMaxBytes:                        c.SecretMaxBytes,
		WebhookSecretBinding:                  c.WebhookSecretBinding,
		HTTPReadHeaderTimeout:                 time.Duration(c.HTTPReadHeaderTimeoutMS) * time.Millisecond,
		HTTPShutdownTimeout:                   time.Duration(c.HTTPShutdownTimeoutMS) * time.Millisecond,
		WorkerShutdownTimeout:                 time.Duration(c.WorkerShutdownTimeoutMS) * time.Millisecond,
		WritePin: redisstore.Pin{
			Local:    c.WaitAOF.Local,
			Replicas: c.WaitAOF.Replicas,
			Timeout:  time.Duration(c.WaitAOF.TimeoutMS) * time.Millisecond,
		},
		ValkeyCluster: valkeyboot.ClusterRetryConfig{
			StateReloadInterval: time.Duration(c.ValkeyCluster.StateReloadIntervalMS) * time.Millisecond,
			MaxRedirects:        c.ValkeyCluster.MaxRedirects,
			MinRetryBackoff:     time.Duration(c.ValkeyCluster.RetryMinBackoffMS) * time.Millisecond,
			MaxRetryBackoff:     time.Duration(c.ValkeyCluster.RetryMaxBackoffMS) * time.Millisecond,
		},
	}, nil
}

// Validate checks a runtime Config before constructing a Worker.
func (c Config) Validate() error {
	if !domain.ValidEventShardCount(c.EventShardCount) {
		return fmt.Errorf("relay: event_shard_count %d out of range", c.EventShardCount)
	}
	if err := c.validateStreamSettings(); err != nil {
		return err
	}
	if err := c.validateTimeoutsAndSecrets(); err != nil {
		return err
	}
	if err := validateConcurrencyLimits(c.MaxConcurrentDeliveries, c.MaxConcurrentDeliveriesPerDestination, c.MaxConcurrentShardMessages); err != nil {
		return err
	}
	if err := c.WritePin.Validate(); err != nil {
		return fmt.Errorf("relay: invalid write durability pin: %w", err)
	}
	if err := c.validateValkeyCluster(); err != nil {
		return err
	}
	if !c.WritePin.Required() {
		return fmt.Errorf("relay: write durability pin must require WAITAOF")
	}
	for _, shard := range c.Shards {
		if shard < 0 || shard >= c.EventShardCount {
			return fmt.Errorf("relay: shard %d out of [0, %d)", shard, c.EventShardCount)
		}
	}
	return nil
}

func (c Config) validateValkeyCluster() error {
	vc := c.ValkeyCluster
	if vc.StateReloadInterval <= 0 || vc.MaxRedirects < 1 || vc.MinRetryBackoff <= 0 || vc.MaxRetryBackoff <= 0 {
		return fmt.Errorf("relay: valkey cluster state_reload_interval, max_redirects, min_retry_backoff, and max_retry_backoff must be positive")
	}
	if err := vc.Validate(); err != nil {
		return fmt.Errorf("relay: invalid valkey cluster config: %w", err)
	}
	return nil
}

func (c Config) validateTimeoutsAndSecrets() error {
	if c.MaxDeliveryAttempts < 1 || c.WebhookDeliveryTimeout < time.Millisecond || c.DestinationScanPageLimit < 1 {
		return fmt.Errorf("relay: max delivery attempts, webhook delivery timeout, and destination scan page limit must be positive")
	}
	if c.RetryInitialBackoff < time.Millisecond || c.RetryMaxBackoff < time.Millisecond || c.RetryMaxRetryAfter < time.Millisecond {
		return fmt.Errorf("relay: retry initial backoff, max backoff, and max retry-after must be positive")
	}
	if c.RetryMaxBackoff < c.RetryInitialBackoff {
		return fmt.Errorf("relay: retry max backoff %s must be >= retry initial backoff %s", c.RetryMaxBackoff, c.RetryInitialBackoff)
	}
	if c.DestinationCacheTTL < time.Millisecond || c.MaxConcurrentDeliveries < 1 {
		return fmt.Errorf("relay: destination cache ttl and max concurrent deliveries must be positive")
	}
	if c.HTTPReadHeaderTimeout < time.Millisecond || c.HTTPShutdownTimeout < time.Millisecond || c.WorkerShutdownTimeout < time.Millisecond {
		return fmt.Errorf("relay: http read header, http shutdown, and worker shutdown timeouts must be positive")
	}
	if c.SecretMaxBytes < 1 || strings.TrimSpace(c.WebhookSecretBinding) == "" {
		return fmt.Errorf("relay: secret max bytes must be positive and webhook secret binding is required")
	}
	return validateRetryBudgetDuration(
		c.MaxDeliveryAttempts,
		c.RetryInitialBackoff,
		c.RetryMaxBackoff,
		c.RetryMaxRetryAfter,
		c.WebhookDeliveryTimeout,
		c.StreamClaimMinIdle,
		c.WorkerShutdownTimeout,
	)
}

func (c Config) validateStreamSettings() error {
	if err := redisstore.ValidateStreamToken("StreamGroup", c.StreamGroup); err != nil {
		return fmt.Errorf("relay: %w", err)
	}
	if err := redisstore.ValidateStreamToken("ConsumerName", c.ConsumerName); err != nil {
		return fmt.Errorf("relay: %w", err)
	}
	if c.OutboxPollInterval < time.Millisecond || c.OutboxBatchSize < 1 {
		return fmt.Errorf("relay: outbox poll interval and batch size must be positive")
	}
	if c.StreamReadBlock < time.Millisecond || c.StreamReadBatchSize < 1 || c.StreamMaxLen < 1 {
		return fmt.Errorf("relay: stream read block, batch size, and stream max len must be positive")
	}
	if c.StreamClaimMinIdle < time.Millisecond || c.StreamClaimInterval < time.Millisecond || c.StreamClaimBatchSize < 1 {
		return fmt.Errorf("relay: stream claim min idle, interval, and batch size must be positive")
	}
	return nil
}

func validateConcurrencyLimits(maxDeliveries, maxPerDest, maxShardMsgs int) error {
	if maxPerDest < 1 || maxShardMsgs < 1 {
		return fmt.Errorf("relay: max_concurrent_deliveries_per_destination and max_concurrent_shard_messages must be positive")
	}
	if maxPerDest > maxDeliveries {
		return fmt.Errorf("relay: max_concurrent_deliveries_per_destination %d must be <= max_concurrent_deliveries %d",
			maxPerDest, maxDeliveries)
	}
	return nil
}

// worstCaseRetryBackoff calculates the maximum total backoff wait across
// (maxAttempts - 1) retry gaps without overflowing int64.
func worstCaseRetryBackoff(maxAttempts int, initial, maxBackoff, maxRetryAfter, limit int64) (int64, bool) {
	if maxAttempts <= 1 {
		return 0, true
	}
	var total int64
	expCap := initial
	for attempt := 0; attempt < maxAttempts-1; attempt++ {
		wait := max(expCap, maxRetryAfter)
		if wait > limit-total {
			return 0, false
		}
		total += wait
		if expCap > maxBackoff-expCap {
			expCap = maxBackoff
		} else {
			expCap *= 2
		}
	}
	return total, true
}

func validateRetryBudgetMS(maxAttempts int, initialMS, maxBackoffMS, maxRetryAfterMS, deliveryTimeoutMS, claimIdleMS, shutdownMS int64) error {
	worstMS, ok := worstCaseRetryBackoff(maxAttempts, initialMS, maxBackoffMS, maxRetryAfterMS, MaxDurationMillis)
	if !ok || int64(maxAttempts) > MaxDurationMillis/deliveryTimeoutMS {
		return fmt.Errorf("relay: worst-case retry backoff plus max_delivery_attempts * webhook_delivery_timeout_ms overflows duration bounds")
	}
	attemptsMS := int64(maxAttempts) * deliveryTimeoutMS
	if attemptsMS > MaxDurationMillis-worstMS {
		return fmt.Errorf("relay: worst-case retry backoff plus max_delivery_attempts * webhook_delivery_timeout_ms overflows duration bounds")
	}
	totalMS := worstMS + attemptsMS
	if totalMS >= claimIdleMS {
		return fmt.Errorf("relay: worst-case retry backoff (%dms) + max_delivery_attempts * webhook_delivery_timeout_ms (%d * %dms = %dms) must be < stream_claim_min_idle_ms (%dms)", worstMS, maxAttempts, deliveryTimeoutMS, attemptsMS, claimIdleMS)
	}
	if totalMS >= shutdownMS {
		return fmt.Errorf("relay: worst-case retry backoff (%dms) + max_delivery_attempts * webhook_delivery_timeout_ms (%d * %dms = %dms) must be < worker_shutdown_timeout_ms (%dms)", worstMS, maxAttempts, deliveryTimeoutMS, attemptsMS, shutdownMS)
	}
	return nil
}

func validateRetryBudgetDuration(maxAttempts int, initial, maxBackoff, maxRetryAfter, deliveryTimeout, claimIdle, shutdown time.Duration) error {
	worst, ok := worstCaseRetryBackoff(maxAttempts, int64(initial), int64(maxBackoff), int64(maxRetryAfter), math.MaxInt64)
	if !ok || int64(maxAttempts) > math.MaxInt64/int64(deliveryTimeout) {
		return fmt.Errorf("relay: worst-case retry backoff plus max delivery attempts * webhook delivery timeout overflows duration bounds")
	}
	attempts := int64(maxAttempts) * int64(deliveryTimeout)
	if attempts > math.MaxInt64-worst {
		return fmt.Errorf("relay: worst-case retry backoff plus max delivery attempts * webhook delivery timeout overflows duration bounds")
	}
	total := time.Duration(worst + attempts)
	if total >= claimIdle {
		return fmt.Errorf("relay: worst-case retry backoff (%s) + max delivery attempts * webhook delivery timeout (%d * %s = %s) must be < stream claim min idle (%s)", time.Duration(worst), maxAttempts, deliveryTimeout, time.Duration(attempts), claimIdle)
	}
	if total >= shutdown {
		return fmt.Errorf("relay: worst-case retry backoff (%s) + max delivery attempts * webhook delivery timeout (%d * %s = %s) must be < worker shutdown timeout (%s)", time.Duration(worst), maxAttempts, deliveryTimeout, time.Duration(attempts), shutdown)
	}
	return nil
}
