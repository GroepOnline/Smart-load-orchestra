// Package wsticket owns opaque one-time WebSocket tickets shared by the node
// and telemetry planes. Tickets live in Valkey so consume semantics survive
// process restarts and are atomic across server instances.
package wsticket

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/redis/go-redis/v9"
)

var ErrNotFound = errors.New("wsticket: ticket not found")

// Record is a validated or newly minted one-time ticket. The raw token never
// enters the stored payload; Valkey carries only metadata under a key derived
// from the token hash.
type Record struct {
	Token     string    `json:"-"`
	Subject   string    `json:"subject"`
	ExpiresAt time.Time `json:"expires_at"`
}

// Store mints and atomically consumes one-time WebSocket tickets.
type Store interface {
	Issue(ctx context.Context, subject string, ttl time.Duration) (Record, error)
	Consume(ctx context.Context, token string) (Record, error)
}

type redisStore struct {
	slots  redisstore.SlotClientProvider
	tenant string
	clock  domain.Clock
}

func NewRedisStore(slots redisstore.SlotClientProvider, tenant string, clock domain.Clock) (Store, error) {
	if slots == nil {
		return nil, errors.New("wsticket: nil slot client provider")
	}
	if tenant == "" {
		return nil, errors.New("wsticket: empty tenant")
	}
	if clock == nil {
		return nil, errors.New("wsticket: nil clock")
	}
	return redisStore{slots: slots, tenant: tenant, clock: clock}, nil
}

// FromSubprotocols extracts a ticket carried as `ticket.<token>`. Tickets are
// deliberately not accepted in query strings because URLs are routinely logged.
func FromSubprotocols(r *http.Request) (protocol, token string, ok bool) {
	for _, header := range r.Header.Values("Sec-WebSocket-Protocol") {
		for _, part := range strings.Split(header, ",") {
			candidate := strings.TrimSpace(part)
			if value, found := strings.CutPrefix(candidate, "ticket."); found && value != "" {
				return candidate, value, true
			}
		}
	}
	return "", "", false
}

func (s redisStore) key(ctx context.Context, token string) (string, redis.Cmdable, error) {
	sum := sha256.Sum256([]byte(token))
	base, err := redisstore.TenantKey(s.tenant)
	if err != nil {
		return "", nil, err
	}
	key := base + ":ws-ticket:" + hex.EncodeToString(sum[:])
	client, err := s.slots.Cmdable(ctx, key)
	return key, client, err
}

func (s redisStore) Issue(ctx context.Context, subject string, ttl time.Duration) (Record, error) {
	if subject == "" || ttl < time.Millisecond {
		return Record{}, errors.New("wsticket: invalid issue input")
	}
	buf := make([]byte, 32)
	if _, err := rand.Read(buf); err != nil {
		return Record{}, fmt.Errorf("wsticket: ticket randomness: %w", err)
	}
	rec := Record{Token: base64.RawURLEncoding.EncodeToString(buf), Subject: subject, ExpiresAt: s.clock.Now().UTC().Add(ttl)}
	key, client, err := s.key(ctx, rec.Token)
	if err != nil {
		return Record{}, err
	}
	raw, err := json.Marshal(rec)
	if err != nil {
		return Record{}, err
	}
	ok, err := client.SetNX(ctx, key, raw, ttl).Result()
	if err != nil {
		return Record{}, err
	}
	if !ok {
		return Record{}, errors.New("wsticket: ticket collision")
	}
	return rec, nil
}

func (s redisStore) Consume(ctx context.Context, token string) (Record, error) {
	key, client, err := s.key(ctx, token)
	if err != nil {
		return Record{}, err
	}
	raw, err := client.GetDel(ctx, key).Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return Record{}, ErrNotFound
		}
		return Record{}, fmt.Errorf("wsticket: consume ticket: %w", err)
	}
	var rec Record
	if err := json.Unmarshal([]byte(raw), &rec); err != nil {
		return Record{}, fmt.Errorf("wsticket: malformed ticket: %w", err)
	}
	return rec, nil
}
