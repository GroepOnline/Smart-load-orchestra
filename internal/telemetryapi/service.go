package telemetryapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

// Config carries Class-C telemetry read limits; chef-server injects control-plane values.
type Config struct {
	PageLimit              int
	TicketTTL              time.Duration
	TicketTenant           string
	StreamPollInterval     time.Duration
	MutationIdempotencyTTL time.Duration
	MaxBodyBytes           int64
	LedgerMaxEntries       int64
	LedgerMinRetention     time.Duration
}

func (c Config) validate() error {
	if c.PageLimit < 1 {
		return errors.New("telemetryapi: page limit must be positive")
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

// IdempotencyStore is the two-phase mutation journal telemetry tickets need.
type IdempotencyStore interface {
	Begin(ctx context.Context, tenantID, scopedKey, reqHash, resourceID, poolID string, ttl time.Duration) (redisstore.IdempotencyRecord, error)
	Commit(ctx context.Context, tenantID, scopedKey, reqHash string, status int, etag string, body []byte, ttl time.Duration) error
	Abort(ctx context.Context, tenantID, scopedKey, reqHash string) error
}

type Dependencies struct {
	Entities          domain.EntityStore
	Logs              LogReader
	Artifacts         ArtifactReader
	Ledger            LedgerReader
	Tickets           TicketStore
	Idempotency       IdempotencyStore
	Replayer          DeadLetterReplayer
	ArtifactPresigner ArtifactDownloadPresigner
	Clock             domain.Clock
}

func (d Dependencies) validate() error {
	switch {
	case d.Entities == nil:
		return errors.New("telemetryapi: nil entity store")
	case d.Logs == nil:
		return errors.New("telemetryapi: nil log reader")
	case d.Ledger == nil:
		return errors.New("telemetryapi: nil ledger reader")
	case d.Tickets == nil:
		return errors.New("telemetryapi: nil ticket store")
	case d.Idempotency == nil:
		return errors.New("telemetryapi: nil idempotency store")
	case d.Clock == nil:
		return errors.New("telemetryapi: nil clock")
	}
	return nil
}

type Service struct {
	cfg  Config
	deps Dependencies
}

func NewService(cfg Config, deps Dependencies) (*Service, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if err := deps.validate(); err != nil {
		return nil, err
	}
	return &Service{cfg: cfg, deps: deps}, nil
}

var (
	ErrNotFound       = errors.New("telemetryapi: not found")
	ErrBadRequest     = errors.New("telemetryapi: bad request")
	ErrNotImplemented = errors.New("telemetryapi: backing service unavailable")
)

type page[T any] struct {
	Items []T
	Next  *string
}

func convert[T any](raw json.RawMessage, out *T) error {
	if err := json.Unmarshal(raw, out); err != nil {
		return fmt.Errorf("telemetryapi: decode entity: %w", err)
	}
	return nil
}

func listConverted[T any](ctx context.Context, s *Service, kind domain.EntityKind, cursor *string) (page[T], error) {
	start := ""
	if cursor != nil {
		start = *cursor
	}
	raws, next, err := s.deps.Entities.Scan(ctx, kind, start, s.cfg.PageLimit)
	if err != nil {
		return page[T]{}, err
	}
	items := make([]T, 0, len(raws))
	for _, raw := range raws {
		var item T
		if err := convert(raw, &item); err != nil {
			return page[T]{}, err
		}
		items = append(items, item)
	}
	var nextp *string
	if next != "" {
		nextp = &next
	}
	return page[T]{Items: items, Next: nextp}, nil
}

func (s *Service) StreamPollInterval() time.Duration { return s.cfg.StreamPollInterval }

func (s *Service) MaxBodyBytes() int64 { return s.cfg.MaxBodyBytes }

func eventCursor(items []telemetryhttp.Event, fallback *string) string {
	if len(items) != 0 {
		return items[len(items)-1].Id
	}
	if fallback != nil {
		return *fallback
	}
	return ""
}
