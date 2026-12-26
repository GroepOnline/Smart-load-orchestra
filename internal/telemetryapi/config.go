package telemetryapi

import (
	"errors"
	"time"
)

// Config carries Class-C telemetry read limits; chef-server injects control-plane values.
type Config struct {
	PageLimit                   int
	MaxPageLimit                int
	MaxFilteredEventScanBatches int
	TicketTTL                   time.Duration
	TicketTenant                string
	StreamPollInterval          time.Duration
	MutationIdempotencyTTL      time.Duration
	MaxBodyBytes                int64
	LedgerMaxEntries            int64
	LedgerMinRetention          time.Duration
}

func (c Config) validate() error {
	if c.PageLimit < 1 {
		return errors.New("telemetryapi: page limit must be positive")
	}
	if c.MaxPageLimit < 0 || (c.MaxPageLimit > 0 && c.MaxPageLimit < c.PageLimit) {
		return errors.New("telemetryapi: max page limit must be zero or >= page limit")
	}
	if c.MaxFilteredEventScanBatches < 1 {
		return errors.New("telemetryapi: max filtered event scan batches must be positive")
	}
	if c.TicketTTL < time.Millisecond {
		return errors.New("telemetryapi: ticket ttl must be at least one millisecond")
	}
	if c.TicketTenant == "" {
		return errors.New("telemetryapi: ticket tenant is required")
	}
	if c.StreamPollInterval < time.Millisecond {
		return errors.New("telemetryapi: stream poll interval must be positive")
	}
	if c.MutationIdempotencyTTL < time.Millisecond {
		return errors.New("telemetryapi: mutation idempotency ttl must be positive")
	}
	if c.MaxBodyBytes < 1 {
		return errors.New("telemetryapi: max body bytes must be positive")
	}
	if c.LedgerMaxEntries < 0 {
		return errors.New("telemetryapi: ledger max entries must be non-negative")
	}
	if c.LedgerMinRetention < 0 {
		return errors.New("telemetryapi: ledger min retention must be non-negative")
	}
	return nil
}
