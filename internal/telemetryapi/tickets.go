package telemetryapi

import (
	"context"
	"encoding/json"
	"errors"

	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/wsticket"
)

// ErrUnauthorized indicates missing, unknown, expired, or reused ticket auth.
var ErrUnauthorized = errors.New("telemetryapi: unauthorized")

// IssueTicket mints a one-time ticket under the Idempotency-Key saga. Ticket
// secrets are never accepted in a query string; clients present them as a
// WebSocket subprotocol.
func (s *Service) IssueTicket(ctx context.Context, subject, idemKey string) (telemetryhttp.Ticket, int, []byte, error) {
	if subject == "" || idemKey == "" {
		return telemetryhttp.Ticket{}, 0, nil, ErrBadRequest
	}
	reqHash := requestHash("ws-ticket", subject)
	rec, err := s.beginIdem(ctx, "ws-ticket", idemKey, reqHash)
	if err != nil {
		return telemetryhttp.Ticket{}, 0, nil, translateError(err)
	}
	if rec.Outcome == redisstore.IdemReplay {
		return telemetryhttp.Ticket{}, rec.StatusCode, rec.Body, nil
	}
	stored, err := s.deps.Tickets.Issue(ctx, subject, s.cfg.TicketTTL)
	if err != nil {
		s.abortIdem(ctx, "ws-ticket", idemKey, reqHash)
		return telemetryhttp.Ticket{}, 0, nil, translateError(err)
	}
	out := telemetryhttp.Ticket{Ticket: stored.Token, ExpiresAt: stored.ExpiresAt}
	body, err := json.Marshal(out)
	if err != nil {
		s.abortIdem(ctx, "ws-ticket", idemKey, reqHash)
		return telemetryhttp.Ticket{}, 0, nil, err
	}
	if err := s.commitIdem(ctx, "ws-ticket", idemKey, reqHash, 200, body); err != nil {
		return telemetryhttp.Ticket{}, 0, nil, translateError(err)
	}
	return out, 200, body, nil
}

// ConsumeTicket atomically validates and consumes a one-time ticket.
func (s *Service) ConsumeTicket(ctx context.Context, token string) error {
	if token == "" {
		return ErrBadRequest
	}
	rec, err := s.deps.Tickets.Consume(ctx, token)
	if err != nil {
		if errors.Is(err, wsticket.ErrNotFound) {
			return ErrNotFound
		}
		return translateError(err)
	}
	if !rec.ExpiresAt.After(s.deps.Clock.Now()) {
		return ErrBadRequest
	}
	return nil
}
