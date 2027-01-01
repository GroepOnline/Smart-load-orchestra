package streamworker

import (
	"slices"
	"testing"
	"time"
)

func validFileConfig() FileConfig {
	return FileConfig{
		StreamGroup:             "chef-workers",
		OutboxPollIntervalMS:    100,
		OutboxBatchSize:         64,
		StreamMaxLen:            10000,
		StreamReadBlockMS:       250,
		StreamReadBatchSize:     32,
		StreamClaimMinIdleMS:    30000,
		StreamClaimIntervalMS:   5000,
		StreamClaimBatchSize:    32,
		WorkerShutdownTimeoutMS: 15000,
	}
}

func validConfig() Config {
	return Config{
		EventShardCount:       16,
		Shards:                []int{0},
		StreamGroup:           "chef-workers",
		ConsumerName:          "worker-1",
		OutboxPollInterval:    10 * time.Millisecond,
		OutboxBatchSize:       32,
		StreamMaxLen:          1000,
		StreamReadBlock:       10 * time.Millisecond,
		StreamReadBatchSize:   16,
		StreamClaimMinIdle:    50 * time.Millisecond,
		StreamClaimInterval:   20 * time.Millisecond,
		StreamClaimBatchSize:  16,
		WorkerShutdownTimeout: time.Second,
	}
}

func TestValidateStreamToken(t *testing.T) {
	for _, valid := range []string{"chef-relay", "chef_event_triggers", "node-1:worker.0"} {
		if err := ValidateStreamToken("stream_group", valid); err != nil {
			t.Fatalf("ValidateStreamToken(%q) rejected valid token: %v", valid, err)
		}
	}
	for _, invalid := range []string{"", " ", " lead", "trail ", "has space", "has\ttab", "has\nnewline", "has\x00nul", "has\x7fdel"} {
		if err := ValidateStreamToken("stream_group", invalid); err == nil {
			t.Fatalf("ValidateStreamToken(%q) accepted invalid token", invalid)
		}
	}
}

func TestValidateMillisBounds(t *testing.T) {
	if err := ValidateMillisBounds("test", 1, MaxDurationMillis); err != nil {
		t.Fatalf("ValidateMillisBounds rejected MaxDurationMillis: %v", err)
	}
	if err := ValidateMillisBounds("test", 1, MaxDurationMillis+1); err == nil {
		t.Fatal("ValidateMillisBounds accepted MaxDurationMillis+1")
	}
}

func TestFileConfigValidate(t *testing.T) {
	base := validFileConfig()
	if err := base.Validate("test"); err != nil {
		t.Fatalf("valid FileConfig rejected: %v", err)
	}
	cases := []struct {
		name   string
		mutate func(*FileConfig)
	}{
		{"empty_group", func(c *FileConfig) { c.StreamGroup = "" }},
		{"space_group", func(c *FileConfig) { c.StreamGroup = "bad group" }},
		{"poll_zero", func(c *FileConfig) { c.OutboxPollIntervalMS = 0 }},
		{"poll_overflow", func(c *FileConfig) { c.OutboxPollIntervalMS = MaxDurationMillis + 1 }},
		{"outbox_batch_zero", func(c *FileConfig) { c.OutboxBatchSize = 0 }},
		{"stream_max_len_zero", func(c *FileConfig) { c.StreamMaxLen = 0 }},
		{"read_block_zero", func(c *FileConfig) { c.StreamReadBlockMS = 0 }},
		{"read_block_overflow", func(c *FileConfig) { c.StreamReadBlockMS = MaxDurationMillis + 1 }},
		{"read_batch_zero", func(c *FileConfig) { c.StreamReadBatchSize = 0 }},
		{"claim_idle_zero", func(c *FileConfig) { c.StreamClaimMinIdleMS = 0 }},
		{"claim_idle_overflow", func(c *FileConfig) { c.StreamClaimMinIdleMS = MaxDurationMillis + 1 }},
		{"claim_interval_zero", func(c *FileConfig) { c.StreamClaimIntervalMS = 0 }},
		{"claim_interval_overflow", func(c *FileConfig) { c.StreamClaimIntervalMS = MaxDurationMillis + 1 }},
		{"claim_batch_zero", func(c *FileConfig) { c.StreamClaimBatchSize = 0 }},
		{"shutdown_zero", func(c *FileConfig) { c.WorkerShutdownTimeoutMS = 0 }},
		{"shutdown_overflow", func(c *FileConfig) { c.WorkerShutdownTimeoutMS = MaxDurationMillis + 1 }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := base
			tc.mutate(&cfg)
			if err := cfg.Validate("test"); err == nil {
				t.Fatalf("case %s: expected error, got nil", tc.name)
			}
		})
	}
}

func TestConfigValidateAndResolvedShards(t *testing.T) {
	base := validConfig()
	if err := base.Validate(); err != nil {
		t.Fatalf("valid Config rejected: %v", err)
	}
	cases := []struct {
		name   string
		mutate func(*Config)
	}{
		{"bad_shard_count", func(c *Config) { c.EventShardCount = 0 }},
		{"bad_group", func(c *Config) { c.StreamGroup = "bad group" }},
		{"bad_consumer", func(c *Config) { c.ConsumerName = "bad\nconsumer" }},
		{"bad_poll", func(c *Config) { c.OutboxPollInterval = 0 }},
		{"bad_outbox_batch", func(c *Config) { c.OutboxBatchSize = 0 }},
		{"bad_max_len", func(c *Config) { c.StreamMaxLen = 0 }},
		{"bad_read_block", func(c *Config) { c.StreamReadBlock = 0 }},
		{"bad_read_batch", func(c *Config) { c.StreamReadBatchSize = 0 }},
		{"bad_claim_idle", func(c *Config) { c.StreamClaimMinIdle = 0 }},
		{"bad_claim_interval", func(c *Config) { c.StreamClaimInterval = 0 }},
		{"bad_claim_batch", func(c *Config) { c.StreamClaimBatchSize = 0 }},
		{"bad_shutdown", func(c *Config) { c.WorkerShutdownTimeout = 0 }},
		{"shard_negative", func(c *Config) { c.Shards = []int{-1} }},
		{"shard_oob", func(c *Config) { c.Shards = []int{16} }},
		{"shard_dup", func(c *Config) { c.Shards = []int{1, 1} }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := base
			tc.mutate(&cfg)
			if err := cfg.Validate(); err == nil {
				t.Fatalf("case %s: expected error, got nil", tc.name)
			}
		})
	}

	all := base
	all.EventShardCount = 4
	all.Shards = nil
	if got := all.ResolvedShards(); !slices.Equal(got, []int{0, 1, 2, 3}) {
		t.Fatalf("ResolvedShards() = %v, want [0 1 2 3]", got)
	}
	explicit := base
	explicit.Shards = []int{2, 5}
	got := explicit.ResolvedShards()
	got[0] = 99
	if explicit.Shards[0] != 2 {
		t.Fatal("ResolvedShards did not return defensive copy")
	}
}
