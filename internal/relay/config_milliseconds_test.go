package relay

import (
	"math"
	"strings"
	"testing"
	"time"
)

func TestFileConfigMillisecondBounds(t *testing.T) {
	cfg, err := LoadFileConfig("../../configs/relay.json")
	if err != nil {
		t.Fatal(err)
	}
	const largest = math.MaxInt64 / int64(time.Millisecond)
	independentFields := map[string]*int64{
		"OutboxPollIntervalMS":    &cfg.OutboxPollIntervalMS,
		"StreamReadBlockMS":       &cfg.StreamReadBlockMS,
		"StreamClaimMinIdleMS":    &cfg.StreamClaimMinIdleMS,
		"StreamClaimIntervalMS":   &cfg.StreamClaimIntervalMS,
		"DestinationCacheTTLMS":   &cfg.DestinationCacheTTLMS,
		"HTTPReadHeaderTimeoutMS": &cfg.HTTPReadHeaderTimeoutMS,
		"HTTPShutdownTimeoutMS":   &cfg.HTTPShutdownTimeoutMS,
		"WorkerShutdownTimeoutMS": &cfg.WorkerShutdownTimeoutMS,
		"WaitAOF.TimeoutMS":       &cfg.WaitAOF.TimeoutMS,
	}
	for name, field := range independentFields {
		t.Run(name, func(t *testing.T) {
			original := *field
			defer func() { *field = original }()
			*field = largest
			if err := cfg.Validate(); err != nil {
				t.Fatalf("largest representable interval rejected: %v", err)
			}
			*field = largest + 1
			if err := cfg.Validate(); err == nil {
				t.Error("unrepresentable interval accepted")
			}
		})
	}
	for name, mutate := range map[string]func(*FileConfig){
		"WebhookDeliveryTimeoutMS": func(c *FileConfig) { c.WebhookDeliveryTimeoutMS = largest + 1 },
		"RetryInitialBackoffMS":    func(c *FileConfig) { c.RetryInitialBackoffMS = largest + 1 },
		"RetryMaxBackoffMS":        func(c *FileConfig) { c.RetryMaxBackoffMS = largest + 1 },
		"RetryMaxRetryAfterMS":     func(c *FileConfig) { c.RetryMaxRetryAfterMS = largest + 1 },
	} {
		t.Run(name+"_overflow", func(t *testing.T) {
			c := cfg
			mutate(&c)
			if err := c.Validate(); err == nil {
				t.Error("unrepresentable interval accepted")
			}
		})
	}
	runRetryBudgetBoundCases(t, cfg, FileConfig.Validate, []retryBudgetBoundCase[FileConfig]{
		{
			name: "AttemptTimeoutMultiply",
			inRange: func(c *FileConfig) {
				c.MaxDeliveryAttempts = 2
				c.RetryInitialBackoffMS = 1
				c.RetryMaxBackoffMS = 1
				c.RetryMaxRetryAfterMS = 1
				c.WebhookDeliveryTimeoutMS = (largest - 2) / 2
				c.StreamClaimMinIdleMS = largest
				c.WorkerShutdownTimeoutMS = largest
			},
			overflow: func(c *FileConfig) {
				c.MaxDeliveryAttempts = 2
				c.RetryInitialBackoffMS = 1
				c.RetryMaxBackoffMS = 1
				c.RetryMaxRetryAfterMS = 1
				c.WebhookDeliveryTimeoutMS = largest/2 + 1
				c.StreamClaimMinIdleMS = largest
				c.WorkerShutdownTimeoutMS = largest
			},
		},
		{
			name: "AttemptTimeoutPlusBackoff",
			inRange: func(c *FileConfig) {
				c.MaxDeliveryAttempts = 3
				c.RetryInitialBackoffMS = 1
				c.RetryMaxBackoffMS = 1
				c.RetryMaxRetryAfterMS = 1
				c.WebhookDeliveryTimeoutMS = largest/3 - 1
				c.StreamClaimMinIdleMS = largest
				c.WorkerShutdownTimeoutMS = largest
			},
			overflow: func(c *FileConfig) {
				c.MaxDeliveryAttempts = 3
				c.RetryInitialBackoffMS = 1
				c.RetryMaxBackoffMS = 1
				c.RetryMaxRetryAfterMS = largest / 3
				c.WebhookDeliveryTimeoutMS = largest / 3
				c.StreamClaimMinIdleMS = largest
				c.WorkerShutdownTimeoutMS = largest
			},
		},
	})

	runtimeCfg, err := cfg.RuntimeConfig("relay-overflow-test")
	if err != nil {
		t.Fatal(err)
	}
	runRetryBudgetBoundCases(t, runtimeCfg, Config.Validate, []retryBudgetBoundCase[Config]{
		{
			name: "RuntimeAttemptTimeoutMultiply",
			inRange: func(c *Config) {
				c.MaxDeliveryAttempts = 2
				c.RetryInitialBackoff = time.Millisecond
				c.RetryMaxBackoff = time.Millisecond
				c.RetryMaxRetryAfter = time.Millisecond
				c.WebhookDeliveryTimeout = (time.Duration(math.MaxInt64) - time.Millisecond - 1) / 2
				c.StreamClaimMinIdle = time.Duration(math.MaxInt64)
				c.WorkerShutdownTimeout = time.Duration(math.MaxInt64)
			},
			overflow: func(c *Config) {
				c.MaxDeliveryAttempts = 2
				c.RetryInitialBackoff = time.Millisecond
				c.RetryMaxBackoff = time.Millisecond
				c.RetryMaxRetryAfter = time.Millisecond
				c.WebhookDeliveryTimeout = time.Duration(math.MaxInt64/2 + 1)
				c.StreamClaimMinIdle = time.Duration(math.MaxInt64)
				c.WorkerShutdownTimeout = time.Duration(math.MaxInt64)
			},
		},
		{
			name: "RuntimeAttemptTimeoutPlusBackoff",
			inRange: func(c *Config) {
				c.MaxDeliveryAttempts = 3
				c.RetryInitialBackoff = time.Millisecond
				c.RetryMaxBackoff = time.Millisecond
				c.RetryMaxRetryAfter = time.Millisecond
				c.WebhookDeliveryTimeout = time.Duration(math.MaxInt64/3) - time.Millisecond
				c.StreamClaimMinIdle = time.Duration(math.MaxInt64)
				c.WorkerShutdownTimeout = time.Duration(math.MaxInt64)
			},
			overflow: func(c *Config) {
				c.MaxDeliveryAttempts = 3
				c.RetryInitialBackoff = time.Millisecond
				c.RetryMaxBackoff = time.Millisecond
				c.RetryMaxRetryAfter = time.Duration(math.MaxInt64 / 3)
				c.WebhookDeliveryTimeout = time.Duration(math.MaxInt64 / 3)
				c.StreamClaimMinIdle = time.Duration(math.MaxInt64)
				c.WorkerShutdownTimeout = time.Duration(math.MaxInt64)
			},
		},
	})
}

type retryBudgetBoundCase[T any] struct {
	name     string
	inRange  func(*T)
	overflow func(*T)
}

func runRetryBudgetBoundCases[T any](t *testing.T, base T, validate func(T) error, cases []retryBudgetBoundCase[T]) {
	t.Helper()
	for _, tc := range cases {
		t.Run(tc.name+"_in_range", func(t *testing.T) {
			c := base
			tc.inRange(&c)
			if err := validate(c); err != nil {
				t.Fatalf("comparable in-range retry budget rejected: %v", err)
			}
		})
		t.Run(tc.name+"_overflow", func(t *testing.T) {
			c := base
			tc.overflow(&c)
			err := validate(c)
			if err == nil {
				t.Fatal("overflowing retry budget accepted")
			}
			if !strings.Contains(err.Error(), "overflows duration bounds") {
				t.Fatalf("expected overflow error, got: %v", err)
			}
		})
	}
}

func TestRelayConfigRejectsInvalidStreamTokens(t *testing.T) {
	cfg, err := LoadFileConfig("../../configs/relay.json")
	if err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{"", " lead", "trail ", "bad group", "bad\tgroup", "bad\ngroup", "bad\x7fgroup"} {
		c := cfg
		c.StreamGroup = bad
		if err := c.Validate(); err == nil {
			t.Fatalf("FileConfig.Validate accepted invalid stream_group %q", bad)
		}
		if _, err := cfg.RuntimeConfig(bad); err == nil {
			t.Fatalf("FileConfig.RuntimeConfig accepted invalid consumer_name %q", bad)
		}
		rt, err := cfg.RuntimeConfig("relay-valid-1")
		if err != nil {
			t.Fatal(err)
		}
		rtBadGroup := rt
		rtBadGroup.StreamGroup = bad
		if err := rtBadGroup.Validate(); err == nil {
			t.Fatalf("Config.Validate accepted invalid StreamGroup %q", bad)
		}
		rtBadConsumer := rt
		rtBadConsumer.ConsumerName = bad
		if err := rtBadConsumer.Validate(); err == nil {
			t.Fatalf("Config.Validate accepted invalid ConsumerName %q", bad)
		}
	}
}
