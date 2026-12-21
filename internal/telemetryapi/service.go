package telemetryapi

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
	"github.com/GroepOnline/Smart-load-orchestra/internal/wsticket"
	"github.com/redis/go-redis/v9"
)

// Config carries Class-C telemetry read limits; chef-server injects control-plane values.
type Config struct {
	PageLimit              int
	TicketTTL              time.Duration
	TicketTenant           string
	StreamPollInterval     time.Duration
	MutationIdempotencyTTL time.Duration
	MaxBodyBytes           int64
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
	return nil
}

type TicketStore = wsticket.Store
type TicketRecord = wsticket.Record

// LogReader reads the pool-slot attempt log projection without exposing Redis to the service.
type LogReader interface {
	AttemptLogs(ctx context.Context, poolID, attemptID string) (map[string]string, error)
	AttemptLogsPage(ctx context.Context, poolID, attemptID string, after int64, limit int) ([]telemetryhttp.LogRecord, bool, error)
	AttemptRuntime(ctx context.Context, poolID, attemptID string) (map[string]string, error)
}

// LedgerReader reads immutable settled reservation records for one budget.
type LedgerReader interface {
	Settled(ctx context.Context, budgetID string) (map[string]string, error)
}

func NewRedisTicketStore(slots redisstore.SlotClientProvider, tenant string, clock domain.Clock) (TicketStore, error) {
	return wsticket.NewRedisStore(slots, tenant, clock)
}

type redisReadModel struct{ slots redisstore.SlotClientProvider }

func NewRedisReadModel(slots redisstore.SlotClientProvider) (LogReader, LedgerReader, error) {
	if slots == nil {
		return nil, nil, errors.New("telemetryapi: nil slot client provider")
	}
	r := redisReadModel{slots: slots}
	return r, r, nil
}

func (r redisReadModel) attemptHash(ctx context.Context, poolID, attemptID, suffix string) (map[string]string, error) {
	key, err := redisstore.PoolAttemptKey(poolID, attemptID)
	if err != nil {
		return nil, err
	}
	c, err := r.slots.Cmdable(ctx, key)
	if err != nil {
		return nil, err
	}
	return c.HGetAll(ctx, key+suffix).Result()
}

func (r redisReadModel) AttemptLogs(ctx context.Context, poolID, attemptID string) (map[string]string, error) {
	return r.attemptHash(ctx, poolID, attemptID, ":logs")
}

func attemptLogRangeFields(start int64, limit int) []string {
	count := limit + 1
	if maxExtra := int64(math.MaxInt) - start; int64(count-1) > maxExtra {
		count = int(maxExtra) + 1
	}
	fields := make([]string, count)
	for i := range count {
		fields[i] = strconv.FormatInt(start+int64(i), 10)
	}
	return fields
}

func parseContiguousLogPage(start int64, limit int, count int, vals []any) ([]telemetryhttp.LogRecord, bool) {
	items := make([]telemetryhttp.LogRecord, 0, min(limit, len(vals)))
	complete := len(vals) == count
	for i, v := range vals {
		if v == nil {
			complete = false
			break
		}
		msg, ok := v.(string)
		if !ok {
			msg = fmt.Sprint(v)
		}
		if i < limit {
			off := start + int64(i)
			if off < 0 || off > math.MaxInt {
				complete = false
				break
			}
			items = append(items, telemetryhttp.LogRecord{
				Offset:  int(off),
				Message: msg,
			})
		}
	}
	return items, complete
}

func paginateLogFields(fields map[string]string, after int64, limit int) ([]telemetryhttp.LogRecord, bool) {
	if limit <= 0 || len(fields) == 0 {
		return []telemetryhttp.LogRecord{}, false
	}
	offsets := make([]int, 0, len(fields))
	byOffset := make(map[int]string, len(fields))
	for raw, msg := range fields {
		off, err := strconv.Atoi(raw)
		if err != nil || off < 0 || int64(off) <= after {
			continue
		}
		offsets = append(offsets, off)
		byOffset[off] = msg
	}
	sort.Ints(offsets)
	items := make([]telemetryhttp.LogRecord, 0, min(limit, len(offsets)))
	for _, off := range offsets {
		if len(items) == limit {
			return items, true
		}
		items = append(items, telemetryhttp.LogRecord{Offset: off, Message: byOffset[off]})
	}
	return items, false
}

func attemptLogMaxOffset(ctx context.Context, c redis.Cmdable, key string) (int64, bool, error) {
	raw, err := c.HGet(ctx, key, "log_max_offset").Result()
	if errors.Is(err, redis.Nil) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	maxOff, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || maxOff < 0 {
		return 0, false, nil
	}
	return maxOff, true, nil
}

func tailShortCircuit(ctx context.Context, c redis.Cmdable, key string, start int64, items []telemetryhttp.LogRecord) ([]telemetryhttp.LogRecord, bool, error) {
	maxOff, ok, err := attemptLogMaxOffset(ctx, c, key)
	if err != nil || !ok {
		return nil, false, err
	}
	if start > maxOff {
		return []telemetryhttp.LogRecord{}, true, nil
	}
	if len(items) > 0 && start+int64(len(items))-1 == maxOff {
		return items, true, nil
	}
	return nil, false, nil
}

func attemptLogsFallback(ctx context.Context, c redis.Cmdable, logKey string, after, start int64, limit int, items []telemetryhttp.LogRecord) ([]telemetryhttp.LogRecord, bool, error) {
	total, err := c.HLen(ctx, logKey).Result()
	if err != nil {
		return nil, false, err
	}
	if total == 0 {
		return []telemetryhttp.LogRecord{}, false, nil
	}
	if start == 0 && int64(len(items)) == total {
		return items, false, nil
	}
	all, err := c.HGetAll(ctx, logKey).Result()
	if err != nil {
		return nil, false, err
	}
	paged, hasMore := paginateLogFields(all, after, limit)
	return paged, hasMore, nil
}

func (r redisReadModel) AttemptLogsPage(ctx context.Context, poolID, attemptID string, after int64, limit int) ([]telemetryhttp.LogRecord, bool, error) {
	key, err := redisstore.PoolAttemptKey(poolID, attemptID)
	if err != nil {
		return nil, false, err
	}
	if limit <= 0 || after >= math.MaxInt {
		return []telemetryhttp.LogRecord{}, false, nil
	}
	c, err := r.slots.Cmdable(ctx, key)
	if err != nil {
		return nil, false, err
	}
	start := max(after+1, 0)
	logKey := key + ":logs"
	fields := attemptLogRangeFields(start, limit)
	vals, err := c.HMGet(ctx, logKey, fields...).Result()
	if err != nil {
		return nil, false, err
	}
	items, complete := parseContiguousLogPage(start, limit, len(fields), vals)
	if complete {
		return items, len(fields) > limit, nil
	}
	if page, done, err := tailShortCircuit(ctx, c, key, start, items); err != nil || done {
		return page, false, err
	}
	return attemptLogsFallback(ctx, c, logKey, after, start, limit, items)
}

func (r redisReadModel) AttemptRuntime(ctx context.Context, poolID, attemptID string) (map[string]string, error) {
	return r.attemptHash(ctx, poolID, attemptID, "")
}

func (r redisReadModel) Settled(ctx context.Context, budgetID string) (map[string]string, error) {
	key, err := redisstore.BudgetSettledKey(budgetID)
	if err != nil {
		return nil, err
	}
	c, err := r.slots.Cmdable(ctx, key)
	if err != nil {
		return nil, err
	}
	return c.HGetAll(ctx, key).Result()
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
	ErrUnauthorized   = errors.New("telemetryapi: unauthorized")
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

// DeadLetterReplayer is the owning webhook dispatcher replay port for
// per-subscription hash-tagged DLQ stores ("{dlq:<subId>}").
type DeadLetterReplayer interface {
	ReplaySubscription(ctx context.Context, subID, id string) webhook.Result
}

// SubscriptionDeadLetterLister reads dead-lettered deliveries for one
// subscription from its per-subscription hash-tagged DLQ store ("{dlq:<subId>}").
type SubscriptionDeadLetterLister interface {
	ListSubscription(ctx context.Context, subID string) ([]webhook.DeadLetter, error)
}

// DeadLetterPage holds one page of redacted dead-letter summaries plus the
// total current DLQ depth for the subscription.
type DeadLetterPage struct {
	Items      []telemetryhttp.DeadLetterSummary
	Next       *string
	TotalDepth int
}

func encodeDeadLetterCursor(d webhook.DeadLetter) string {
	return d.FirstFailedAt.UTC().Format(time.RFC3339Nano) + "|" + d.ID
}

func parseDeadLetterCursor(raw string) (time.Time, string, error) {
	tsStr, id, ok := strings.Cut(raw, "|")
	if !ok || id == "" {
		return time.Time{}, "", fmt.Errorf("%w: invalid dead-letter cursor", ErrBadRequest)
	}
	ts, err := time.Parse(time.RFC3339Nano, tsStr)
	if err != nil {
		return time.Time{}, "", fmt.Errorf("%w: invalid dead-letter cursor", ErrBadRequest)
	}
	return ts.UTC(), id, nil
}

func deadLetterSummary(d webhook.DeadLetter) telemetryhttp.DeadLetterSummary {
	sum := sha256.Sum256(d.Payload)
	return telemetryhttp.DeadLetterSummary{
		EventId:       d.ID,
		Endpoint:      d.Endpoint,
		EventType:     d.EventType,
		StatusCode:    d.StatusCode,
		LastError:     d.LastError,
		Attempts:      d.Attempts,
		FirstFailedAt: d.FirstFailedAt.UTC(),
		LastFailedAt:  d.LastFailedAt.UTC(),
		PayloadSha256: hex.EncodeToString(sum[:]),
		PayloadBytes:  len(d.Payload),
	}
}

func filterDeadLettersAfterCursor(entries []webhook.DeadLetter, cursor *string) ([]webhook.DeadLetter, error) {
	if cursor == nil || *cursor == "" {
		return entries, nil
	}
	cursorTime, cursorID, err := parseDeadLetterCursor(*cursor)
	if err != nil {
		return nil, err
	}
	start := 0
	for start < len(entries) {
		c := entries[start].FirstFailedAt.UTC().Compare(cursorTime)
		if c > 0 || (c == 0 && cmp.Compare(entries[start].ID, cursorID) > 0) {
			break
		}
		start++
	}
	return entries[start:], nil
}

// ListDeadLetters returns a deterministic oldest-first page of redacted
// dead-letter summaries for subID. Raw payload bytes and secret references are
// never included in the response.
func (s *Service) ListDeadLetters(ctx context.Context, subID string, cursor *string, limit *int) (DeadLetterPage, error) {
	lister, ok := s.deps.Replayer.(SubscriptionDeadLetterLister)
	if s.deps.Replayer == nil || !ok {
		return DeadLetterPage{}, ErrNotImplemented
	}
	if subID == "" {
		return DeadLetterPage{}, ErrBadRequest
	}
	pageLimit := s.cfg.PageLimit
	if limit != nil {
		if *limit < 1 {
			return DeadLetterPage{}, fmt.Errorf("%w: limit must be positive", ErrBadRequest)
		}
		if *limit < pageLimit {
			pageLimit = *limit
		}
	}
	rawEntries, err := lister.ListSubscription(ctx, subID)
	if err != nil {
		return DeadLetterPage{}, translateError(err)
	}
	entries := slices.Clone(rawEntries)
	slices.SortFunc(entries, func(a, b webhook.DeadLetter) int {
		if c := a.FirstFailedAt.UTC().Compare(b.FirstFailedAt.UTC()); c != 0 {
			return c
		}
		return cmp.Compare(a.ID, b.ID)
	})
	totalDepth := len(entries)
	remaining, err := filterDeadLettersAfterCursor(entries, cursor)
	if err != nil {
		return DeadLetterPage{}, err
	}
	hasMore := len(remaining) > pageLimit
	if hasMore {
		remaining = remaining[:pageLimit]
	}
	items := make([]telemetryhttp.DeadLetterSummary, 0, len(remaining))
	for _, entry := range remaining {
		items = append(items, deadLetterSummary(entry))
	}
	var next *string
	if hasMore && len(remaining) > 0 {
		c := encodeDeadLetterCursor(remaining[len(remaining)-1])
		next = &c
	}
	return DeadLetterPage{Items: items, Next: next, TotalDepth: totalDepth}, nil
}

func (s *Service) ReplayDeadLetter(ctx context.Context, subID, eventID, idemKey string, rawBody []byte) (int, []byte, error) {
	if s.deps.Replayer == nil {
		return 0, nil, ErrNotImplemented
	}
	if eventID == "" {
		return 0, nil, ErrBadRequest
	}
	if idemKey == "" {
		return 0, nil, ErrBadRequest
	}
	rec, err := s.deps.Idempotency.Begin(ctx, s.cfg.TicketTenant, "dlq-replay:"+idemKey, requestHash(string(rawBody)), "", "", s.cfg.MutationIdempotencyTTL)
	if err != nil {
		return 0, nil, err
	}
	if rec.Outcome == redisstore.IdemReplay {
		return rec.StatusCode, rec.Body, nil
	}
	result := s.deps.Replayer.ReplaySubscription(ctx, subID, eventID)
	if result.Err != nil {
		_ = s.deps.Idempotency.Abort(ctx, s.cfg.TicketTenant, "dlq-replay:"+idemKey, requestHash(string(rawBody)))
		return 0, nil, fmt.Errorf("%w: replay failed", ErrNotFound)
	}
	now := s.deps.Clock.Now().UTC()
	audit := domain.Event{Envelope: domain.Envelope{ID: eventID + "_replay", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now}, Type: "webhook.deadletter.replayed", Data: map[string]any{"event_id": eventID, "subscription_id": subID, "actor": "telemetry"}}
	raw, err := json.Marshal(audit)
	if err != nil {
		return 0, nil, err
	}
	if err := s.deps.Entities.Create(ctx, domain.KindEvent, raw); err != nil && !errors.Is(err, redisstore.ErrAlreadyExists) {
		return 0, nil, err
	}
	body, _ := json.Marshal(telemetryhttp.Accepted{Id: eventID, State: "accepted"})
	if err := s.deps.Idempotency.Commit(ctx, s.cfg.TicketTenant, "dlq-replay:"+idemKey, requestHash(string(rawBody)), 202, "", body, s.cfg.MutationIdempotencyTTL); err != nil {
		return 0, nil, err
	}
	return 202, body, nil
}

func (s *Service) ListEvents(ctx context.Context, cursor *string) (page[telemetryhttp.Event], error) {
	return listConverted[telemetryhttp.Event](ctx, s, domain.KindEvent, cursor)
}

func (s *Service) ListILBInsights(ctx context.Context, cursor *string) (page[telemetryhttp.DecisionTrace], error) {
	return listConverted[telemetryhttp.DecisionTrace](ctx, s, domain.KindDecisionTrace, cursor)
}

func resourceFromData(data map[string]any, fallback string) string {
	for _, key := range []string{"id", "attempt_id", "job_id", "trace_id", "proposal_id"} {
		if v, ok := data[key].(string); ok && v != "" {
			return v
		}
	}
	return fallback
}

func (s *Service) ListAudit(ctx context.Context, cursor *string) (page[telemetryhttp.AuditRecord], error) {
	events, err := s.ListEvents(ctx, cursor)
	if err != nil {
		return page[telemetryhttp.AuditRecord]{}, err
	}
	items := make([]telemetryhttp.AuditRecord, 0, len(events.Items))
	for _, ev := range events.Items {
		actor := "system"
		if v, ok := ev.Data["actor"].(string); ok && v != "" {
			actor = v
		}
		items = append(items, telemetryhttp.AuditRecord{
			Action: ev.Type, Actor: actor, OccurredAt: ev.CreatedAt, ResourceId: resourceFromData(ev.Data, ev.Id),
		})
	}
	return page[telemetryhttp.AuditRecord]{Items: items, Next: events.Next}, nil
}

func (s *Service) loadAttempt(ctx context.Context, attemptID string) (domain.Attempt, error) {
	raw, _, err := s.deps.Entities.Load(ctx, domain.KindAttempt, attemptID)
	if err != nil {
		return domain.Attempt{}, fmt.Errorf("%w: attempt %q", ErrNotFound, attemptID)
	}
	var att domain.Attempt
	if err := json.Unmarshal(raw, &att); err != nil {
		return domain.Attempt{}, fmt.Errorf("telemetryapi: decode attempt: %w", err)
	}
	return att, nil
}

func (s *Service) loadSystemPool(ctx context.Context, systemID string) (string, error) {
	raw, _, err := s.deps.Entities.Load(ctx, domain.KindSystem, systemID)
	if err != nil {
		return "", fmt.Errorf("%w: system %q", ErrNotFound, systemID)
	}
	var sys domain.System
	if err := json.Unmarshal(raw, &sys); err != nil {
		return "", fmt.Errorf("telemetryapi: decode system: %w", err)
	}
	if sys.PoolID == "" {
		return "", fmt.Errorf("%w: system has no pool", ErrBadRequest)
	}
	return sys.PoolID, nil
}

func runtimeInt(fields map[string]string, name string) (int64, error) {
	raw := fields[name]
	if raw == "" {
		return 0, fmt.Errorf("telemetryapi: runtime attempt missing %s", name)
	}
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || v < 0 {
		return 0, fmt.Errorf("telemetryapi: runtime attempt invalid %s", name)
	}
	return v, nil
}

func runtimeInts(fields map[string]string, names ...string) (map[string]int64, error) {
	out := make(map[string]int64, len(names))
	for _, name := range names {
		v, err := runtimeInt(fields, name)
		if err != nil {
			return nil, err
		}
		out[name] = v
	}
	return out, nil
}

func optionalRuntimeInt(fields map[string]string, name string, minimum int64) (*int64, error) {
	raw := fields[name]
	if raw == "" {
		return nil, nil
	}
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || v < minimum {
		return nil, fmt.Errorf("telemetryapi: runtime attempt invalid %s", name)
	}
	return &v, nil
}

func optionalRuntimeBool(fields map[string]string, name string) (*bool, error) {
	raw := fields[name]
	if raw == "" {
		return nil, nil
	}
	if raw != "true" && raw != "false" {
		return nil, fmt.Errorf("telemetryapi: runtime attempt invalid %s", name)
	}
	v := raw == "true"
	return &v, nil
}

func runtimeTime(ms int64) time.Time {
	if ms <= 0 {
		return time.Time{}
	}
	return time.UnixMilli(ms).UTC()
}

// runtimeUpdatedAt includes the timestamps written by the pool-slot
// lifecycle scripts. The persisted updated_ms alone is the offer time.
func runtimeUpdatedAt(fields map[string]string, updatedMs int64) (time.Time, error) {
	for _, name := range []string{"claimed_ms", "renewed_ms", "completed_ms", "reconciled_ms"} {
		if _, ok := fields[name]; !ok {
			continue
		}
		ms, err := runtimeInt(fields, name)
		if err != nil {
			return time.Time{}, err
		}
		if ms == 0 || time.UnixMilli(ms).Year() > 9999 {
			return time.Time{}, fmt.Errorf("telemetryapi: runtime attempt invalid %s", name)
		}
		updatedMs = max(updatedMs, ms)
	}
	return runtimeTime(updatedMs), nil
}

func runtimeAttemptBaseline(fields map[string]string) (map[string]int64, time.Time, error) {
	ints, err := runtimeInts(fields, "fence", "estimated_units", "revision", "created_ms", "updated_ms")
	if err != nil {
		return nil, time.Time{}, err
	}
	if ints["fence"] < 1 {
		return nil, time.Time{}, fmt.Errorf("telemetryapi: runtime attempt invalid fence")
	}
	if ints["estimated_units"] < 1 {
		return nil, time.Time{}, fmt.Errorf("telemetryapi: runtime attempt invalid estimated_units")
	}
	for _, name := range []string{"created_ms", "updated_ms"} {
		if ints[name] == 0 || time.UnixMilli(ints[name]).Year() > 9999 {
			return nil, time.Time{}, fmt.Errorf("telemetryapi: runtime attempt invalid %s", name)
		}
	}
	updatedAt, err := runtimeUpdatedAt(fields, ints["updated_ms"])
	if err != nil {
		return nil, time.Time{}, err
	}
	return ints, updatedAt, nil
}

func (s *Service) GetAttempt(ctx context.Context, attemptID string) (telemetryhttp.RuntimeAttempt, error) {
	att, err := s.loadAttempt(ctx, attemptID)
	if err != nil {
		return telemetryhttp.RuntimeAttempt{}, err
	}
	poolID, err := s.loadSystemPool(ctx, att.SystemID)
	if err != nil {
		return telemetryhttp.RuntimeAttempt{}, err
	}
	fields, err := s.deps.Logs.AttemptRuntime(ctx, poolID, attemptID)
	if err != nil {
		return telemetryhttp.RuntimeAttempt{}, fmt.Errorf("telemetryapi: read attempt runtime: %w", err)
	}
	if len(fields) == 0 {
		return telemetryhttp.RuntimeAttempt{}, fmt.Errorf("%w: attempt runtime %q", ErrNotFound, attemptID)
	}
	ints, updatedAt, err := runtimeAttemptBaseline(fields)
	if err != nil {
		return telemetryhttp.RuntimeAttempt{}, err
	}
	if fields["job"] != att.JobID || fields["sys"] != att.SystemID {
		return telemetryhttp.RuntimeAttempt{}, fmt.Errorf("telemetryapi: runtime attempt identity mismatch")
	}
	out := telemetryhttp.RuntimeAttempt{
		Id:             attemptID,
		SchemaVersion:  telemetryhttp.RuntimeAttemptSchemaVersionN10,
		Revision:       ints["revision"],
		CreatedAt:      runtimeTime(ints["created_ms"]),
		UpdatedAt:      updatedAt,
		JobId:          fields["job"],
		SystemId:       fields["sys"],
		FenceToken:     ints["fence"],
		HandoffMode:    telemetryhttp.RuntimeAttemptHandoffMode(fields["kind"]),
		IsolationClass: fields["isolation"],
		EstimatedUnits: ints["estimated_units"],
		State:          telemetryhttp.RuntimeAttemptState(fields["state"]),
	}
	if !out.HandoffMode.Valid() || !out.State.Valid() || out.IsolationClass == "" {
		return telemetryhttp.RuntimeAttempt{}, fmt.Errorf("telemetryapi: runtime attempt invalid state or mode")
	}
	if err := applyRuntimeAttemptOptionalEvidence(fields, &out); err != nil {
		return telemetryhttp.RuntimeAttempt{}, err
	}
	return out, nil
}

func applyRuntimeAttemptOptionalEvidence(fields map[string]string, out *telemetryhttp.RuntimeAttempt) error {
	lease, err := optionalRuntimeInt(fields, "lease_exp", 1)
	if err != nil {
		return err
	}
	out.LeaseExpiresAtMs = lease
	measured, err := optionalRuntimeInt(fields, "measured_usage", 0)
	if err != nil {
		return err
	}
	out.MeasuredUsage = measured
	measuredDuration, err := optionalRuntimeInt(fields, "measured_duration_ms", 0)
	if err != nil {
		return err
	}
	out.MeasuredDurationMs = measuredDuration
	logComplete, err := optionalRuntimeBool(fields, "log_complete")
	if err != nil {
		return err
	}
	out.LogComplete = logComplete
	if digest := fields["executor_digest"]; digest != "" {
		if !domain.ValidSHA256Digest(digest) {
			return fmt.Errorf("telemetryapi: runtime attempt invalid executor_digest")
		}
		out.ExecutorDigest = &digest
	}
	return nil
}

func (s *Service) GetAttemptLogs(ctx context.Context, attemptID string, cursor *string) (page[telemetryhttp.LogRecord], error) {
	att, err := s.loadAttempt(ctx, attemptID)
	if err != nil {
		return page[telemetryhttp.LogRecord]{}, err
	}
	poolID, err := s.loadSystemPool(ctx, att.SystemID)
	if err != nil {
		return page[telemetryhttp.LogRecord]{}, err
	}
	after := int64(-1)
	if cursor != nil && *cursor != "" {
		after, err = strconv.ParseInt(*cursor, 10, 64)
		if err != nil || after < 0 {
			return page[telemetryhttp.LogRecord]{}, fmt.Errorf("%w: invalid log cursor", ErrBadRequest)
		}
	}
	items, hasMore, err := s.deps.Logs.AttemptLogsPage(ctx, poolID, attemptID, after, s.cfg.PageLimit)
	if err != nil {
		return page[telemetryhttp.LogRecord]{}, fmt.Errorf("telemetryapi: read logs: %w", err)
	}
	if hasMore && len(items) > 0 {
		next := strconv.FormatInt(int64(items[len(items)-1].Offset), 10)
		return page[telemetryhttp.LogRecord]{Items: items, Next: &next}, nil
	}
	return page[telemetryhttp.LogRecord]{Items: items}, nil
}

type jobFilterIndexCardinalityReader interface {
	JobFilterIndexCardinalities(ctx context.Context, indexes []redisstore.JobFilterIndex) ([]int64, error)
}

func (s *Service) scanCount(ctx context.Context, kind domain.EntityKind, match func(json.RawMessage) bool) (int, error) {
	count := 0
	cursor := ""
	pageLimit := max(s.cfg.PageLimit, 256)
	for {
		raws, next, err := s.deps.Entities.Scan(ctx, kind, cursor, pageLimit)
		if err != nil {
			return 0, err
		}
		for _, raw := range raws {
			if match == nil || match(raw) {
				count++
			}
		}
		if next == "" {
			return count, nil
		}
		cursor = next
	}
}

func (s *Service) countQueuedJobs(ctx context.Context) (int, error) {
	if reader, ok := s.deps.Entities.(jobFilterIndexCardinalityReader); ok {
		counts, err := reader.JobFilterIndexCardinalities(ctx, []redisstore.JobFilterIndex{
			{Kind: redisstore.JobFilterState, State: domain.JobQueued},
		})
		if err != nil {
			return 0, err
		}
		if len(counts) != 1 || counts[0] < 0 || counts[0] > math.MaxInt {
			return 0, fmt.Errorf("telemetryapi: invalid queued job cardinality response")
		}
		return int(counts[0]), nil
	}
	return s.scanCount(ctx, domain.KindJob, func(raw json.RawMessage) bool {
		var job domain.Job
		return json.Unmarshal(raw, &job) == nil && job.State == domain.JobQueued
	})
}

func (s *Service) Overview(ctx context.Context) (telemetryhttp.Overview, error) {
	systems, err := s.scanCount(ctx, domain.KindSystem, func(raw json.RawMessage) bool {
		var sys domain.System
		return json.Unmarshal(raw, &sys) == nil && sys.Status == domain.SystemOnline
	})
	if err != nil {
		return telemetryhttp.Overview{}, err
	}
	queued, err := s.countQueuedJobs(ctx)
	if err != nil {
		return telemetryhttp.Overview{}, err
	}
	return telemetryhttp.Overview{
		QueuedJobs:     queued,
		Systems:        systems,
		SnapshotCursor: strconv.FormatInt(s.deps.Clock.Now().UnixMilli(), 10),
	}, nil
}

func (s *Service) ListLedger(ctx context.Context, cursor *string) (page[telemetryhttp.LedgerRecord], error) {
	start := ""
	if cursor != nil {
		start = *cursor
	}
	raws, next, err := s.deps.Entities.Scan(ctx, domain.KindBudget, start, s.cfg.PageLimit)
	if err != nil {
		return page[telemetryhttp.LedgerRecord]{}, err
	}
	items := make([]telemetryhttp.LedgerRecord, 0)
	for _, raw := range raws {
		var budget domain.Budget
		if err := json.Unmarshal(raw, &budget); err != nil {
			return page[telemetryhttp.LedgerRecord]{}, fmt.Errorf("telemetryapi: decode budget: %w", err)
		}
		settled, err := s.deps.Ledger.Settled(ctx, budget.ID)
		if err != nil {
			return page[telemetryhttp.LedgerRecord]{}, fmt.Errorf("telemetryapi: read ledger: %w", err)
		}
		ids := make([]string, 0, len(settled))
		for id := range settled {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		for _, id := range ids {
			units, err := strconv.Atoi(settled[id])
			if err != nil {
				continue
			}
			items = append(items, telemetryhttp.LedgerRecord{BudgetId: budget.ID, ItemId: id, Units: units, OccurredAt: budget.UpdatedAt})
		}
	}
	var nextp *string
	if next != "" {
		nextp = &next
	}
	return page[telemetryhttp.LedgerRecord]{Items: items, Next: nextp}, nil
}

func translateError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, redisstore.ErrBadInput) || errors.Is(err, redisstore.ErrKey) {
		return fmt.Errorf("%w: %v", ErrBadRequest, err)
	}
	return err
}

func requestHash(parts ...string) string {
	h := sha256.New()
	for _, part := range parts {
		h.Write([]byte{0})
		h.Write([]byte(part))
	}
	return hex.EncodeToString(h.Sum(nil))
}

func (s *Service) beginIdem(ctx context.Context, scope, key, reqHash string) (redisstore.IdempotencyRecord, error) {
	return s.deps.Idempotency.Begin(ctx, s.cfg.TicketTenant, scope+"/"+key, reqHash, scope, "", s.cfg.TicketTTL)
}

func (s *Service) commitIdem(ctx context.Context, scope, key, reqHash string, status int, body []byte) error {
	return s.deps.Idempotency.Commit(ctx, s.cfg.TicketTenant, scope+"/"+key, reqHash, status, "", body, s.cfg.TicketTTL)
}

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
		return telemetryhttp.Ticket{}, 0, nil, translateError(err)
	}
	out := telemetryhttp.Ticket{Ticket: stored.Token, ExpiresAt: stored.ExpiresAt}
	body, err := json.Marshal(out)
	if err != nil {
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
