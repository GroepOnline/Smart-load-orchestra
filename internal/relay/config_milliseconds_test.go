package relay

import (
	"math"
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
		"AttemptTimeoutMultiply": func(c *FileConfig) {
			c.MaxDeliveryAttempts = 2
			c.WebhookDeliveryTimeoutMS = largest/2 + 1
			c.StreamClaimMinIdleMS = largest
			c.WorkerShutdownTimeoutMS = largest
		},
		"AttemptTimeoutPlusBackoff": func(c *FileConfig) {
			c.MaxDeliveryAttempts = 3
			c.WebhookDeliveryTimeoutMS = largest / 3
			c.RetryMaxRetryAfterMS = largest / 3
			c.StreamClaimMinIdleMS = largest
			c.WorkerShutdownTimeoutMS = largest
		},
	} {
		t.Run(name+"_overflow", func(t *testing.T) {
			c := cfg
			mutate(&c)
			if err := c.Validate(); err == nil {
				t.Error("unrepresentable interval accepted")
			}
		})
	}

	runtimeCfg, err := cfg.RuntimeConfig("relay-overflow-test")
	if err != nil {
		t.Fatal(err)
	}
	for name, mutate := range map[string]func(*Config){
		"RuntimeAttemptTimeoutMultiply": func(c *Config) {
			c.MaxDeliveryAttempts = 2
			c.WebhookDeliveryTimeout = time.Duration(math.MaxInt64/2 + 1)
			c.StreamClaimMinIdle = time.Duration(math.MaxInt64)
			c.WorkerShutdownTimeout = time.Duration(math.MaxInt64)
		},
		"RuntimeAttemptTimeoutPlusBackoff": func(c *Config) {
			c.MaxDeliveryAttempts = 3
			c.WebhookDeliveryTimeout = time.Duration(math.MaxInt64 / 3)
			c.RetryMaxRetryAfter = time.Duration(math.MaxInt64 / 3)
			c.StreamClaimMinIdle = time.Duration(math.MaxInt64)
			c.WorkerShutdownTimeout = time.Duration(math.MaxInt64)
		},
	} {
		t.Run(name+"_overflow", func(t *testing.T) {
			c := runtimeCfg
			mutate(&c)
			if err := c.Validate(); err == nil {
				t.Error("overflowing runtime retry budget accepted")
			}
		})
	}
}
