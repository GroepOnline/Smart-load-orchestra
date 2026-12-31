package telemetryapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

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
	Push              redisstore.PushSubscriber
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

type artifactService struct{ svc *Service }
type attemptService struct{ svc *Service }
type eventService struct{ svc *Service }
type auditReadService struct{ svc *Service }

type Service struct {
	cfg  Config
	deps Dependencies

	artifactService
	attemptService
	eventService
	auditReadService
}

func NewService(cfg Config, deps Dependencies) (*Service, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if err := deps.validate(); err != nil {
		return nil, err
	}
	s := &Service{cfg: cfg, deps: deps}
	s.artifactService = artifactService{svc: s}
	s.attemptService = attemptService{svc: s}
	s.eventService = eventService{svc: s}
	s.auditReadService = auditReadService{svc: s}
	return s, nil
}

var (
	ErrNotFound       = errors.New("telemetryapi: not found")
	ErrBadRequest     = errors.New("telemetryapi: bad request")
	ErrBadGateway     = errors.New("telemetryapi: bad gateway")
	ErrNotImplemented = errors.New("telemetryapi: backing service unavailable")
	ErrCursorExpired  = errors.New("telemetryapi: cursor expired")
)

// Page represents a cursor-paginated slice of telemetry API items.
type Page[T any] struct {
	Items          []T
	Next           *string
	SequenceCursor *string
}

func convert[T any](raw json.RawMessage, out *T) error {
	if err := json.Unmarshal(raw, out); err != nil {
		return fmt.Errorf("telemetryapi: decode entity: %w", err)
	}
	return nil
}

func listConvertedWithLimit[T any](ctx context.Context, s *Service, kind domain.EntityKind, cursor *string, limit int) (Page[T], error) {
	start := ""
	if cursor != nil {
		start = *cursor
	}
	raws, next, err := s.deps.Entities.Scan(ctx, kind, start, limit)
	if err != nil {
		return Page[T]{}, err
	}
	items := make([]T, 0, len(raws))
	for _, raw := range raws {
		var item T
		if err := convert(raw, &item); err != nil {
			return Page[T]{}, err
		}
		items = append(items, item)
	}
	var nextp *string
	if next != "" {
		nextp = &next
	}
	return Page[T]{Items: items, Next: nextp}, nil
}

func (s *Service) StreamPollInterval() time.Duration { return s.cfg.StreamPollInterval }

func (s *Service) MaxBodyBytes() int64 { return s.cfg.MaxBodyBytes }
