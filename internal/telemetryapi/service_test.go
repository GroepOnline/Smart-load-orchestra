package telemetryapi

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
	"github.com/redis/go-redis/v9"
)

type memEntities struct {
	items map[domain.EntityKind]map[string]json.RawMessage
}

func newMemEntities() *memEntities {
	return &memEntities{items: map[domain.EntityKind]map[string]json.RawMessage{}}
}
func (m *memEntities) put(t *testing.T, kind domain.EntityKind, v any) {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	var env domain.Envelope
	if err := json.Unmarshal(raw, &env); err != nil {
		t.Fatal(err)
	}
	if m.items[kind] == nil {
		m.items[kind] = map[string]json.RawMessage{}
	}
	m.items[kind][env.ID] = raw
}
func (m *memEntities) Load(ctx context.Context, kind domain.EntityKind, id string) (json.RawMessage, int64, error) {
	if raw, ok := m.items[kind][id]; ok {
		return raw, 1, nil
	}
	return nil, 0, redisstore.ErrNotFound
}
func (m *memEntities) LoadWithLifecycle(ctx context.Context, kind domain.EntityKind, id string) (json.RawMessage, int64, string, error) {
	raw, rev, err := m.Load(ctx, kind, id)
	return raw, rev, "active", err
}
func (m *memEntities) LoadLifecycle(ctx context.Context, kind domain.EntityKind, id string) (string, error) {
	return "active", nil
}
func (m *memEntities) Create(ctx context.Context, kind domain.EntityKind, payload json.RawMessage) error {
	var env domain.Envelope
	if err := json.Unmarshal(payload, &env); err != nil {
		return err
	}
	if m.items[kind] == nil {
		m.items[kind] = map[string]json.RawMessage{}
	}
	m.items[kind][env.ID] = append(json.RawMessage(nil), payload...)
	return nil
}
func (m *memEntities) Save(ctx context.Context, kind domain.EntityKind, payload json.RawMessage, ifMatch int64) (int64, error) {
	return 1, nil
}
func (m *memEntities) Remove(ctx context.Context, kind domain.EntityKind, id string, ifMatch int64) error {
	return nil
}
func (m *memEntities) Scan(ctx context.Context, kind domain.EntityKind, cursor string, limit int) ([]json.RawMessage, string, error) {
	ids := make([]string, 0, len(m.items[kind]))
	for id := range m.items[kind] {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	start := 0
	if cursor != "" {
		for i, id := range ids {
			if id == cursor {
				start = i + 1
				break
			}
		}
	}
	end := start + limit
	if end > len(ids) {
		end = len(ids)
	}
	out := make([]json.RawMessage, 0, end-start)
	for _, id := range ids[start:end] {
		out = append(out, m.items[kind][id])
	}
	next := ""
	if end < len(ids) && end > start {
		next = ids[end-1]
	}
	return out, next, nil
}

type memLogs map[string]map[string]string

func (m memLogs) AttemptRuntime(_ context.Context, poolID, attemptID string) (map[string]string, error) {
	return m[poolID+"/runtime/"+attemptID], nil
}

func (l memLogs) AttemptLogs(ctx context.Context, poolID, attemptID string) (map[string]string, error) {
	return l[poolID+"/"+attemptID], nil
}

func (l memLogs) AttemptLogsPage(ctx context.Context, poolID, attemptID string, after int64, limit int) ([]telemetryhttp.LogRecord, bool, error) {
	items, hasMore := paginateLogFields(l[poolID+"/"+attemptID], after, limit)
	return items, hasMore, nil
}

type memLedger map[string]map[string]string

func (l memLedger) Settled(ctx context.Context, budgetID string) (map[string]string, error) {
	return l[budgetID], nil
}

func (l memLedger) SettledPage(ctx context.Context, budgetID, afterMember string, limit int) ([]SettledEntry, bool, error) {
	afterID := strings.TrimPrefix(afterMember, legacySettledCursorPrefix)
	items, hasMore := paginateLegacySettled(l[budgetID], nil, afterID, limit)
	return items, hasMore, nil
}

type fixedClock struct{}

func (fixedClock) Now() time.Time { return time.UnixMilli(1700000000000).UTC() }

type memTickets struct {
	byToken map[string]TicketRecord
	next    int
}

func (m *memTickets) Issue(ctx context.Context, subject string, ttl time.Duration) (TicketRecord, error) {
	if m.byToken == nil {
		m.byToken = map[string]TicketRecord{}
	}
	m.next++
	rec := TicketRecord{Token: "tok-" + time.Duration(m.next).String(), Subject: subject, ExpiresAt: time.UnixMilli(1700000000000).Add(ttl)}
	m.byToken[rec.Token] = rec
	return rec, nil
}
func (m *memTickets) Consume(ctx context.Context, token string) (TicketRecord, error) {
	rec, ok := m.byToken[token]
	if !ok {
		return TicketRecord{}, ErrNotFound
	}
	delete(m.byToken, token)
	return rec, nil
}

type memIdemEntry struct {
	reqHash string
	record  redisstore.IdempotencyRecord
}

type memIdem struct {
	inflight map[string]string
	done     map[string]memIdemEntry
}

func memIdemKey(tenantID, scopedKey string) string {
	return tenantID + "\x00" + scopedKey
}

func (m *memIdem) Begin(ctx context.Context, tenantID, scopedKey, reqHash, resourceID, poolID string, ttl time.Duration) (redisstore.IdempotencyRecord, error) {
	if m.inflight == nil {
		m.inflight = map[string]string{}
	}
	if m.done == nil {
		m.done = map[string]memIdemEntry{}
	}
	k := memIdemKey(tenantID, scopedKey)
	if entry, ok := m.done[k]; ok {
		if entry.reqHash != reqHash {
			return redisstore.IdempotencyRecord{}, redisstore.ErrIdempotencyMismatch
		}
		return entry.record, nil
	}
	if inflightHash, ok := m.inflight[k]; ok {
		if inflightHash != reqHash {
			return redisstore.IdempotencyRecord{}, redisstore.ErrIdempotencyMismatch
		}
		return redisstore.IdempotencyRecord{}, redisstore.ErrIdempotencyInflight
	}
	m.inflight[k] = reqHash
	return redisstore.IdempotencyRecord{Outcome: redisstore.IdemStarted}, nil
}

func (m *memIdem) Commit(ctx context.Context, tenantID, scopedKey, reqHash string, status int, etag string, body []byte, ttl time.Duration) error {
	if m.done == nil {
		m.done = map[string]memIdemEntry{}
	}
	k := memIdemKey(tenantID, scopedKey)
	if inflightHash, ok := m.inflight[k]; ok && inflightHash != reqHash {
		return redisstore.ErrIdempotencyMismatch
	}
	delete(m.inflight, k)
	m.done[k] = memIdemEntry{
		reqHash: reqHash,
		record:  redisstore.IdempotencyRecord{Outcome: redisstore.IdemReplay, StatusCode: status, ETag: etag, Body: append([]byte(nil), body...)},
	}
	return nil
}

func (m *memIdem) Abort(ctx context.Context, tenantID, scopedKey, reqHash string) error {
	k := memIdemKey(tenantID, scopedKey)
	if inflightHash, ok := m.inflight[k]; ok && inflightHash == reqHash {
		delete(m.inflight, k)
	}
	return nil
}

func env(t *testing.T) (*Service, *memEntities) {
	t.Helper()
	entities := newMemEntities()
	svc, err := NewService(Config{PageLimit: 2, MaxFilteredEventScanBatches: 16, TicketTTL: time.Minute, TicketTenant: "telemetry", StreamPollInterval: time.Millisecond, MutationIdempotencyTTL: time.Minute, MaxBodyBytes: 1 << 20}, Dependencies{Entities: entities, Logs: memLogs{}, Ledger: memLedger{}, Tickets: &memTickets{}, Idempotency: &memIdem{}, Clock: fixedClock{}})
	if err != nil {
		t.Fatal(err)
	}
	return svc, entities
}

func envelope(id string) domain.Envelope {
	now := time.UnixMilli(1700000000000).UTC()
	return domain.Envelope{ID: id, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now}
}

func seed(t *testing.T, entities *memEntities) {
	t.Helper()
	entities.put(t, domain.KindEvent, domain.Event{Envelope: envelope("evt_1"), Type: "attempt.offered", Shard: 1, Data: map[string]any{"attempt_id": "att_1", "actor": "tester"}})
	entities.put(t, domain.KindEvent, domain.Event{Envelope: envelope("evt_2"), Type: "attempt.completed", Shard: 1, Data: map[string]any{"id": "att_1"}})
	entities.put(t, domain.KindEvent, domain.Event{Envelope: envelope("evt_3"), Type: "job.queued", Shard: 2, Data: map[string]any{"job_id": "job_1"}})
	entities.put(t, domain.KindDecisionTrace, domain.DecisionTrace{Envelope: envelope("trc_1"), JobID: "job_1"})
	entities.put(t, domain.KindSystem, domain.System{Envelope: envelope("sys_1"), PoolID: "pool_1", Status: domain.SystemOnline})
	entities.put(t, domain.KindJob, domain.Job{Envelope: envelope("job_1"), PoolID: "pool_1", State: domain.JobQueued})
	entities.put(t, domain.KindAttempt, domain.Attempt{Envelope: envelope("att_1"), JobID: "job_1", SystemID: "sys_1"})
	entities.put(t, domain.KindBudget, domain.Budget{Envelope: envelope("bud_1")})
}

func TestServiceReadModels(t *testing.T) {
	svc, entities := env(t)
	seed(t, entities)
	ctx := context.Background()
	events, err := svc.ListEvents(ctx, nil, EventFilter{})
	if err != nil || len(events.Items) != 2 || events.Next == nil {
		t.Fatalf("events %#v %v", events, err)
	}
	rest, err := svc.ListEvents(ctx, events.Next, EventFilter{})
	if err != nil || len(rest.Items) != 1 {
		t.Fatalf("events page2 %#v %v", rest, err)
	}
	audit, err := svc.ListAudit(ctx, nil)
	if err != nil || len(audit.Items) != 2 || audit.Items[0].Actor != "tester" || audit.Items[0].ResourceId != "att_1" {
		t.Fatalf("audit %#v %v", audit, err)
	}
	insights, err := svc.ListILBInsights(ctx, nil)
	if err != nil || len(insights.Items) != 1 || insights.Items[0].Id != "trc_1" {
		t.Fatalf("insights %#v %v", insights, err)
	}
	overview, err := svc.Overview(ctx)
	if err != nil || overview.Systems != 1 || overview.QueuedJobs != 1 || overview.SnapshotCursor == "" {
		t.Fatalf("overview %#v %v", overview, err)
	}
	ledger, err := svc.ListLedger(ctx, nil)
	if err != nil || len(ledger.Items) != 0 {
		t.Fatalf("ledger %#v %v", ledger, err)
	}
}

func TestAttemptLogsPaginationAndErrors(t *testing.T) {
	entities := newMemEntities()
	logs := memLogs{"pool_1/att_1": {"0": "zero", "2": "two", "1": "one"}}
	svc, err := NewService(Config{PageLimit: 2, MaxFilteredEventScanBatches: 16, TicketTTL: time.Minute, TicketTenant: "telemetry", StreamPollInterval: time.Millisecond, MutationIdempotencyTTL: time.Minute, MaxBodyBytes: 1 << 20}, Dependencies{Entities: entities, Logs: logs, Ledger: memLedger{}, Tickets: &memTickets{}, Idempotency: &memIdem{}, Clock: fixedClock{}})
	if err != nil {
		t.Fatal(err)
	}
	seed(t, entities)
	ctx := context.Background()
	page, err := svc.GetAttemptLogs(ctx, "att_1", nil)
	if err != nil || len(page.Items) != 2 || page.Items[0].Offset != 0 || page.Next == nil {
		t.Fatalf("logs %#v %v", page, err)
	}
	page, err = svc.GetAttemptLogs(ctx, "att_1", page.Next)
	if err != nil || len(page.Items) != 1 || page.Items[0].Offset != 2 {
		t.Fatalf("logs page2 %#v %v", page, err)
	}
	bad := "x"
	if _, err := svc.GetAttemptLogs(ctx, "att_1", &bad); !errors.Is(err, ErrBadRequest) {
		t.Fatalf("bad cursor=%v", err)
	}
	if _, err := svc.GetAttemptLogs(ctx, "att_missing", nil); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing=%v", err)
	}
}

func runtimeAttemptFields() map[string]string {
	return map[string]string{
		"state": "succeeded", "kind": "jit_ephemeral", "sys": "sys_1", "job": "job_1",
		"isolation": "container", "estimated_units": "2", "revision": "3",
		"created_ms": "1700000000000", "updated_ms": "1700000001000", "fence": "7", "measured_usage": "4", "measured_duration_ms": "4123", "log_complete": "true",
	}
}

func attemptRuntimeService(t *testing.T, fields map[string]string) *Service {
	t.Helper()
	entities := newMemEntities()
	logs := memLogs{"pool_1/runtime/att_1": fields}
	svc, err := NewService(Config{PageLimit: 2, MaxFilteredEventScanBatches: 16, TicketTTL: time.Minute, TicketTenant: "telemetry", StreamPollInterval: time.Millisecond, MutationIdempotencyTTL: time.Minute, MaxBodyBytes: 1 << 20}, Dependencies{Entities: entities, Logs: logs, Ledger: memLedger{}, Tickets: &memTickets{}, Idempotency: &memIdem{}, Clock: fixedClock{}})
	if err != nil {
		t.Fatal(err)
	}
	seed(t, entities)
	return svc
}

func TestGetAttemptRuntimeState(t *testing.T) {
	svc := attemptRuntimeService(t, runtimeAttemptFields())
	att, err := svc.GetAttempt(context.Background(), "att_1")
	if err != nil {
		t.Fatal(err)
	}
	if att.State != "succeeded" || att.MeasuredUsage == nil || *att.MeasuredUsage != 4 || att.MeasuredDurationMs == nil || *att.MeasuredDurationMs != 4123 || att.LogComplete == nil || !*att.LogComplete || att.LeaseExpiresAtMs != nil {
		t.Fatalf("attempt %#v", att)
	}
	if _, err := svc.GetAttempt(context.Background(), "att_missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing=%v", err)
	}
}

func TestGetAttemptExposesExplicitIncompleteLogEvidence(t *testing.T) {
	fields := runtimeAttemptFields()
	fields["log_complete"] = "false"
	svc := attemptRuntimeService(t, fields)
	att, err := svc.GetAttempt(context.Background(), "att_1")
	if err != nil {
		t.Fatal(err)
	}
	if att.LogComplete == nil || *att.LogComplete {
		t.Fatalf("log completeness=%v, want exact false", att.LogComplete)
	}
}

func TestGetAttemptOfferedLeaseState(t *testing.T) {
	fields := runtimeAttemptFields()
	fields["state"] = "offered"
	fields["revision"] = "0"
	fields["lease_exp"] = "1700000005000"
	delete(fields, "measured_usage")
	svc := attemptRuntimeService(t, fields)
	att, err := svc.GetAttempt(context.Background(), "att_1")
	if err != nil {
		t.Fatal(err)
	}
	if att.State != "offered" || att.Revision != 0 || att.LeaseExpiresAtMs == nil || *att.LeaseExpiresAtMs != 1700000005000 || att.MeasuredUsage != nil {
		t.Fatalf("attempt %#v", att)
	}
}

func TestGetAttemptUpdatedAtIncludesLifecycle(t *testing.T) {
	tests := []struct {
		name   string
		fields map[string]string
		wantMs int64
	}{
		{"legacy", nil, 1700000001000},
		{"claimed", map[string]string{"claimed_ms": "1700000002000"}, 1700000002000},
		{"renewed", map[string]string{"renewed_ms": "1700000003000"}, 1700000003000},
		{"completed", map[string]string{"completed_ms": "1700000004000"}, 1700000004000},
		{"reconciled", map[string]string{"reconciled_ms": "1700000005000"}, 1700000005000},
		{"latest regardless of field order", map[string]string{"completed_ms": "1700000006000", "reconciled_ms": "1700000005000"}, 1700000006000},
		{"does not regress", map[string]string{"claimed_ms": "1700000000000"}, 1700000001000},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			fields := runtimeAttemptFields()
			for name, value := range tc.fields {
				fields[name] = value
			}
			svc := attemptRuntimeService(t, fields)
			att, err := svc.GetAttempt(context.Background(), "att_1")
			if err != nil {
				t.Fatal(err)
			}
			if got := att.UpdatedAt.UnixMilli(); got != tc.wantMs {
				t.Fatalf("updated_at ms = %d; want %d", got, tc.wantMs)
			}
		})
	}
}

func TestGetAttemptRuntimeValidation(t *testing.T) {
	cases := map[string]func(map[string]string){
		"missing runtime":          func(fields map[string]string) {},
		"missing fence":            func(fields map[string]string) { delete(fields, "fence") },
		"zero fence":               func(fields map[string]string) { fields["fence"] = "0" },
		"zero units":               func(fields map[string]string) { fields["estimated_units"] = "0" },
		"invalid units":            func(fields map[string]string) { fields["estimated_units"] = "x" },
		"missing created":          func(fields map[string]string) { delete(fields, "created_ms") },
		"missing updated":          func(fields map[string]string) { delete(fields, "updated_ms") },
		"zero created":             func(fields map[string]string) { fields["created_ms"] = "0" },
		"invalid updated":          func(fields map[string]string) { fields["updated_ms"] = "9223372036854775807" },
		"job mismatch":             func(fields map[string]string) { fields["job"] = "job_other" },
		"sys mismatch":             func(fields map[string]string) { fields["sys"] = "sys_other" },
		"invalid state":            func(fields map[string]string) { fields["state"] = "bogus" },
		"invalid mode":             func(fields map[string]string) { fields["kind"] = "bogus" },
		"empty isolation":          func(fields map[string]string) { fields["isolation"] = "" },
		"invalid lease":            func(fields map[string]string) { fields["lease_exp"] = "0" },
		"invalid usage":            func(fields map[string]string) { fields["measured_usage"] = "-1" },
		"invalid duration":         func(fields map[string]string) { fields["measured_duration_ms"] = "-1" },
		"invalid log completeness": func(fields map[string]string) { fields["log_complete"] = "yes" },
		"invalid renewal":          func(fields map[string]string) { fields["renewed_ms"] = "x" },
		"invalid claim":            func(fields map[string]string) { fields["claimed_ms"] = "0" },
		"invalid completion": func(fields map[string]string) {
			fields["completed_ms"] = "9223372036854775807"
		},
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			fields := runtimeAttemptFields()
			if name == "missing runtime" {
				fields = nil
			} else {
				mutate(fields)
			}
			svc := attemptRuntimeService(t, fields)
			if _, err := svc.GetAttempt(context.Background(), "att_1"); err == nil {
				t.Fatal("invalid runtime state accepted")
			}
		})
	}
}

func TestValidationAndLedger(t *testing.T) {
	if _, err := NewService(Config{}, Dependencies{}); err == nil {
		t.Fatal("empty config accepted")
	}
	entities := newMemEntities()
	svc, err := NewService(Config{PageLimit: 1, MaxFilteredEventScanBatches: 16, TicketTTL: time.Minute, TicketTenant: "telemetry", StreamPollInterval: time.Millisecond, MutationIdempotencyTTL: time.Minute, MaxBodyBytes: 1 << 20}, Dependencies{Entities: entities, Logs: memLogs{}, Ledger: memLedger{"bud_1": {"att_1": "4"}}, Tickets: &memTickets{}, Idempotency: &memIdem{}, Clock: fixedClock{}})
	if err != nil {
		t.Fatal(err)
	}
	seed(t, entities)
	ledger, err := svc.ListLedger(context.Background(), nil)
	if err != nil || len(ledger.Items) != 1 || ledger.Items[0].Units != 4 || ledger.Items[0].ItemId != "att_1" {
		t.Fatalf("ledger %#v %v", ledger, err)
	}
}

type fakeRedisCounts struct {
	hGet        int
	hGetAll     int
	hGetAllKeys []string
	hMGet       int
	hLen        int
	zRangeArgs  int
	zCard       int
}

func (c *fakeRedisCounts) total() int {
	return c.hGet + c.hGetAll + c.hMGet + c.hLen + c.zRangeArgs + c.zCard
}

type fakeSlots struct {
	values        map[string]map[string]string
	zsets         map[string][]string
	counts        *fakeRedisCounts
	cmdableErr    error
	hgetErr       error
	hmgetErr      error
	hlenErr       error
	hgetallErr    error
	zrangeArgsErr error
	zcardErr      error
}

func (f fakeSlots) Run(ctx context.Context, script *redisstore.Script, keys []string, args []any, pin redisstore.Pin) (any, error) {
	return nil, errors.New("unused")
}

func (f fakeSlots) RangeByScore(ctx context.Context, key string, maxScore int64, limit int) ([]string, error) {
	return nil, nil
}

func (f fakeSlots) ScanSlot(ctx context.Context, slotKey, pattern string, count int64) ([]string, error) {
	return nil, nil
}

func (f fakeSlots) Cmdable(ctx context.Context, key string) (redis.Cmdable, error) {
	if f.cmdableErr != nil {
		return nil, f.cmdableErr
	}
	return fakeCmdable{
		values:        f.values,
		zsets:         f.zsets,
		counts:        f.counts,
		hgetErr:       f.hgetErr,
		hmgetErr:      f.hmgetErr,
		hlenErr:       f.hlenErr,
		hgetallErr:    f.hgetallErr,
		zrangeArgsErr: f.zrangeArgsErr,
		zcardErr:      f.zcardErr,
	}, nil
}

type fakeCmdable struct {
	redis.Cmdable
	values        map[string]map[string]string
	zsets         map[string][]string
	counts        *fakeRedisCounts
	hgetErr       error
	hmgetErr      error
	hlenErr       error
	hgetallErr    error
	zrangeArgsErr error
	zcardErr      error
}

func (f fakeCmdable) HGet(ctx context.Context, key, field string) *redis.StringCmd {
	if f.counts != nil {
		f.counts.hGet++
	}
	if f.hgetErr != nil {
		return redis.NewStringResult("", f.hgetErr)
	}
	v, ok := f.values[key][field]
	if !ok {
		return redis.NewStringResult("", redis.Nil)
	}
	return redis.NewStringResult(v, nil)
}

func (f fakeCmdable) HGetAll(ctx context.Context, key string) *redis.MapStringStringCmd {
	if f.counts != nil {
		f.counts.hGetAll++
		f.counts.hGetAllKeys = append(f.counts.hGetAllKeys, key)
	}
	if f.hgetallErr != nil {
		return redis.NewMapStringStringResult(nil, f.hgetallErr)
	}
	return redis.NewMapStringStringResult(f.values[key], nil)
}

func (f fakeCmdable) HMGet(ctx context.Context, key string, fields ...string) *redis.SliceCmd {
	if f.counts != nil {
		f.counts.hMGet++
	}
	if f.hmgetErr != nil {
		return redis.NewSliceResult(nil, f.hmgetErr)
	}
	h := f.values[key]
	res := make([]any, len(fields))
	for i, field := range fields {
		if v, ok := h[field]; ok {
			res[i] = v
		}
	}
	return redis.NewSliceResult(res, nil)
}

func (f fakeCmdable) HLen(ctx context.Context, key string) *redis.IntCmd {
	if f.counts != nil {
		f.counts.hLen++
	}
	if f.hlenErr != nil {
		return redis.NewIntResult(0, f.hlenErr)
	}
	return redis.NewIntResult(int64(len(f.values[key])), nil)
}

func (f fakeCmdable) ZCard(ctx context.Context, key string) *redis.IntCmd {
	if f.counts != nil {
		f.counts.zCard++
	}
	if f.zcardErr != nil {
		return redis.NewIntResult(0, f.zcardErr)
	}
	return redis.NewIntResult(int64(len(f.zsets[key])), nil)
}

func (f fakeCmdable) ZRangeArgs(ctx context.Context, z redis.ZRangeArgs) *redis.StringSliceCmd {
	if f.counts != nil {
		f.counts.zRangeArgs++
	}
	if f.zrangeArgsErr != nil {
		return redis.NewStringSliceResult(nil, f.zrangeArgsErr)
	}
	members := f.zsets[z.Key]
	if len(members) == 0 {
		return redis.NewStringSliceResult([]string{}, nil)
	}
	startIdx := 0
	if z.ByLex {
		if start, ok := z.Start.(string); ok && start != "-" {
			if after, exclusive := strings.CutPrefix(start, "("); exclusive {
				startIdx, _ = slices.BinarySearchFunc(members, after, func(elem, target string) int {
					if elem > target {
						return 1
					}
					return -1
				})
			} else if from, inclusive := strings.CutPrefix(start, "["); inclusive {
				startIdx, _ = slices.BinarySearch(members, from)
			}
		}
	}
	if z.Offset > 0 {
		startIdx += int(z.Offset)
	}
	if startIdx >= len(members) {
		return redis.NewStringSliceResult([]string{}, nil)
	}
	endIdx := len(members)
	if z.Count > 0 && startIdx+int(z.Count) < endIdx {
		endIdx = startIdx + int(z.Count)
	}
	out := make([]string, endIdx-startIdx)
	copy(out, members[startIdx:endIdx])
	return redis.NewStringSliceResult(out, nil)
}

func TestRedisReadModel(t *testing.T) {
	if _, _, err := NewRedisReadModel(nil); err == nil {
		t.Fatal("nil slots accepted")
	}
	key, err := redisstore.PoolAttemptKey("pool_1", "att_1")
	if err != nil {
		t.Fatal(err)
	}
	settledKey, err := redisstore.BudgetSettledKey("bud_1")
	if err != nil {
		t.Fatal(err)
	}
	slots := fakeSlots{values: map[string]map[string]string{
		key:           {"state": "running"},
		key + ":logs": {"0": "hello"},
		settledKey:    {"att_1": "3"},
	}}
	logs, ledger, err := NewRedisReadModel(slots)
	if err != nil {
		t.Fatal(err)
	}
	got, err := logs.AttemptLogs(context.Background(), "pool_1", "att_1")
	if err != nil || got["0"] != "hello" {
		t.Fatalf("logs %#v %v", got, err)
	}
	runtimeFields, err := logs.AttemptRuntime(context.Background(), "pool_1", "att_1")
	if err != nil || runtimeFields["state"] != "running" {
		t.Fatalf("runtime %#v %v", runtimeFields, err)
	}
	settled, err := ledger.Settled(context.Background(), "bud_1")
	if err != nil || settled["att_1"] != "3" {
		t.Fatalf("settled %#v %v", settled, err)
	}
}

func TestDependencyValidationBranches(t *testing.T) {
	entities := newMemEntities()
	base := Dependencies{Entities: entities, Logs: memLogs{}, Ledger: memLedger{}, Clock: fixedClock{}}
	for name, mutate := range map[string]func(*Dependencies){
		"entities": func(d *Dependencies) { d.Entities = nil },
		"logs":     func(d *Dependencies) { d.Logs = nil },
		"ledger":   func(d *Dependencies) { d.Ledger = nil },
		"clock":    func(d *Dependencies) { d.Clock = nil },
	} {
		deps := base
		mutate(&deps)
		if _, err := NewService(Config{PageLimit: 1}, deps); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
}

func TestTicketIssueReplayConsumeAndValidation(t *testing.T) {
	svc, _ := env(t)
	ctx := context.Background()
	ticket, status, body, err := svc.IssueTicket(ctx, "tester", "idem-1")
	if err != nil || status != 200 || ticket.Ticket == "" || len(body) == 0 {
		t.Fatalf("issue %#v %d %q %v", ticket, status, body, err)
	}
	again, status2, body2, err := svc.IssueTicket(ctx, "tester", "idem-1")
	if err != nil || status2 != 200 || string(body2) != string(body) || again.Ticket != "" {
		t.Fatalf("replay %#v %d %q %v", again, status2, body2, err)
	}
	if err := svc.ConsumeTicket(ctx, ticket.Ticket); err != nil {
		t.Fatalf("consume %v", err)
	}
	if err := svc.ConsumeTicket(ctx, ticket.Ticket); !errors.Is(err, ErrNotFound) {
		t.Fatalf("second consume %v", err)
	}
	if _, _, _, err := svc.IssueTicket(ctx, "", "x"); !errors.Is(err, ErrBadRequest) {
		t.Fatalf("empty subject %v", err)
	}
	if err := svc.ConsumeTicket(ctx, ""); !errors.Is(err, ErrBadRequest) {
		t.Fatalf("empty token %v", err)
	}
}

func TestConstructorDependencyValidation(t *testing.T) {
	entities := newMemEntities()
	good := Dependencies{Entities: entities, Logs: memLogs{}, Ledger: memLedger{}, Tickets: &memTickets{}, Idempotency: &memIdem{}, Clock: fixedClock{}}
	cfg := Config{PageLimit: 1, MaxFilteredEventScanBatches: 16, TicketTTL: time.Minute, TicketTenant: "telemetry", StreamPollInterval: time.Millisecond, MutationIdempotencyTTL: time.Minute, MaxBodyBytes: 1 << 20}
	cases := []func(*Dependencies){
		func(d *Dependencies) { d.Entities = nil },
		func(d *Dependencies) { d.Logs = nil },
		func(d *Dependencies) { d.Ledger = nil },
		func(d *Dependencies) { d.Tickets = nil },
		func(d *Dependencies) { d.Idempotency = nil },
		func(d *Dependencies) { d.Clock = nil },
	}
	for i, mutate := range cases {
		deps := good
		mutate(&deps)
		if _, err := NewService(cfg, deps); err == nil {
			t.Fatalf("case %d accepted", i)
		}
	}
	for _, badCfg := range []Config{{}, {PageLimit: 1}, {PageLimit: 1, TicketTTL: time.Minute}} {
		if _, err := NewService(badCfg, good); err == nil {
			t.Fatalf("bad config %#v accepted", badCfg)
		}
	}
}

func TestExpiredTicketRejected(t *testing.T) {
	tickets := &memTickets{byToken: map[string]TicketRecord{"old": {Token: "old", Subject: "tester", ExpiresAt: time.UnixMilli(1700000000000)}}}
	entities := newMemEntities()
	svc, err := NewService(Config{PageLimit: 1, MaxFilteredEventScanBatches: 16, TicketTTL: time.Minute, TicketTenant: "telemetry", StreamPollInterval: time.Millisecond, MutationIdempotencyTTL: time.Minute, MaxBodyBytes: 1 << 20}, Dependencies{Entities: entities, Logs: memLogs{}, Ledger: memLedger{}, Tickets: tickets, Idempotency: &memIdem{}, Clock: fixedClock{}})
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.ConsumeTicket(context.Background(), "old"); !errors.Is(err, ErrBadRequest) {
		t.Fatalf("expired=%v", err)
	}
}

type okReplayer struct {
	called    int
	lastSubID string
	lastID    string
}

func (r *okReplayer) ReplaySubscription(_ context.Context, subID, id string) webhook.Result {
	r.called++
	r.lastSubID = subID
	r.lastID = id
	return webhook.Result{DeliveryID: id, OK: true, StatusCode: 204}
}

type fakeDLQLister struct {
	bySub map[string][]webhook.DeadLetter
	err   error
}

func (f *fakeDLQLister) ReplaySubscription(_ context.Context, _, id string) webhook.Result {
	return webhook.Result{DeliveryID: id, OK: true, StatusCode: 204}
}

func (f *fakeDLQLister) ListSubscription(_ context.Context, subID string) ([]webhook.DeadLetter, error) {
	if f.err != nil {
		return nil, f.err
	}
	return f.bySub[subID], nil
}

func TestListDeadLettersPaginationSortingAndRedaction(t *testing.T) {
	svc, _ := env(t)
	ctx := context.Background()

	// Missing replayer returns ErrNotImplemented.
	if _, err := svc.ListDeadLetters(ctx, "sub_1", nil, nil); !errors.Is(err, ErrNotImplemented) {
		t.Fatalf("nil replayer err=%v, want ErrNotImplemented", err)
	}
	// Replayer without SubscriptionDeadLetterLister returns ErrNotImplemented.
	svc.deps.Replayer = &okReplayer{}
	if _, err := svc.ListDeadLetters(ctx, "sub_1", nil, nil); !errors.Is(err, ErrNotImplemented) {
		t.Fatalf("non-lister replayer err=%v, want ErrNotImplemented", err)
	}

	base := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	payloadA := []byte(`{"secret":"top-secret-value-a"}`)
	payloadB := []byte(`{"secret":"top-secret-value-b"}`)
	payloadC := []byte(`{"secret":"top-secret-value-c"}`)
	lister := &fakeDLQLister{
		bySub: map[string][]webhook.DeadLetter{
			"sub_1": {
				{ID: "evt_c", Endpoint: "https://hook.example/c", EventType: "job.failed", Payload: payloadC, SecretRefs: []string{"sec_c"}, StatusCode: 503, LastError: "503 unavailable", Attempts: 3, FirstFailedAt: base.Add(2 * time.Minute), LastFailedAt: base.Add(4 * time.Minute)},
				{ID: "evt_b", Endpoint: "https://hook.example/b", EventType: "job.failed", Payload: payloadB, SecretRefs: []string{"sec_b"}, StatusCode: 503, LastError: "503 unavailable", Attempts: 2, FirstFailedAt: base, LastFailedAt: base.Add(time.Minute)},
				{ID: "evt_a", Endpoint: "https://hook.example/a", EventType: "job.completed", Payload: payloadA, SecretRefs: []string{"sec_a"}, StatusCode: 502, LastError: "502 bad gateway", Attempts: 1, FirstFailedAt: base, LastFailedAt: base.Add(30 * time.Second)},
			},
		},
	}
	svc.deps.Replayer = lister

	// Limit exceeding PageLimit (2) is clamped to PageLimit.
	bigLimit := 50
	p1, err := svc.ListDeadLetters(ctx, "sub_1", nil, &bigLimit)
	if err != nil {
		t.Fatalf("page1: %v", err)
	}
	if p1.TotalDepth != 3 || len(p1.Items) != 2 || p1.Next == nil {
		t.Fatalf("page1=%+v", p1)
	}
	if p1.Items[0].EventId != "evt_a" || p1.Items[1].EventId != "evt_b" {
		t.Fatalf("page1 order=%+v, want evt_a then evt_b", p1.Items)
	}
	wantHashA := sha256.Sum256(payloadA)
	if p1.Items[0].PayloadSha256 != hex.EncodeToString(wantHashA[:]) || p1.Items[0].PayloadBytes != len(payloadA) {
		t.Fatalf("payload metadata=%+v", p1.Items[0])
	}

	// Page 2 with cursor returns remaining item and nil Next.
	p2, err := svc.ListDeadLetters(ctx, "sub_1", p1.Next, nil)
	if err != nil {
		t.Fatalf("page2: %v", err)
	}
	if p2.TotalDepth != 3 || len(p2.Items) != 1 || p2.Items[0].EventId != "evt_c" || p2.Next != nil {
		t.Fatalf("page2=%+v", p2)
	}

	// Explicit smaller limit returns 1 item.
	one := 1
	pSmall, err := svc.ListDeadLetters(ctx, "sub_1", nil, &one)
	if err != nil || len(pSmall.Items) != 1 || pSmall.Items[0].EventId != "evt_a" || pSmall.Next == nil {
		t.Fatalf("small page=%+v err=%v", pSmall, err)
	}

	// Empty subscription returns empty non-nil slice.
	empty, err := svc.ListDeadLetters(ctx, "sub_empty", nil, nil)
	if err != nil || empty.Items == nil || len(empty.Items) != 0 || empty.TotalDepth != 0 || empty.Next != nil {
		t.Fatalf("empty=%+v err=%v", empty, err)
	}

	// Validation errors.
	if _, err := svc.ListDeadLetters(ctx, "", nil, nil); !errors.Is(err, ErrBadRequest) {
		t.Fatalf("empty subID err=%v, want ErrBadRequest", err)
	}
	zero := 0
	if _, err := svc.ListDeadLetters(ctx, "sub_1", nil, &zero); !errors.Is(err, ErrBadRequest) {
		t.Fatalf("zero limit err=%v, want ErrBadRequest", err)
	}
	badCursor := "not-a-cursor"
	if _, err := svc.ListDeadLetters(ctx, "sub_1", &badCursor, nil); !errors.Is(err, ErrBadRequest) {
		t.Fatalf("bad cursor err=%v, want ErrBadRequest", err)
	}
	badCursorTS := "not-a-time|evt_1"
	if _, err := svc.ListDeadLetters(ctx, "sub_1", &badCursorTS, nil); !errors.Is(err, ErrBadRequest) {
		t.Fatalf("bad cursor timestamp err=%v, want ErrBadRequest", err)
	}
	lister.err = redisstore.ErrKey
	if _, err := svc.ListDeadLetters(ctx, "sub_1", nil, nil); !errors.Is(err, ErrBadRequest) {
		t.Fatalf("ErrKey translation err=%v, want ErrBadRequest", err)
	}
}

type fakeDLQPager struct {
	listCalls int
	pageCalls int
	lastCur   *webhook.DeadLetterCursor
	lastLimit int
	page      webhook.DeadLetterPage
	err       error
}

func (f *fakeDLQPager) ReplaySubscription(_ context.Context, _, id string) webhook.Result {
	return webhook.Result{DeliveryID: id, OK: true, StatusCode: 204}
}

func (f *fakeDLQPager) ListSubscription(_ context.Context, _ string) ([]webhook.DeadLetter, error) {
	f.listCalls++
	return nil, errors.New("ListSubscription should not be called when SubscriptionDeadLetterPager is implemented")
}

func (f *fakeDLQPager) ListSubscriptionPage(_ context.Context, _ string, cursor *webhook.DeadLetterCursor, limit int) (webhook.DeadLetterPage, error) {
	f.pageCalls++
	f.lastCur = cursor
	f.lastLimit = limit
	if f.err != nil {
		return webhook.DeadLetterPage{}, f.err
	}
	return f.page, nil
}

func TestListDeadLettersUsesPagerAndValidatesCursorBeforeValkey(t *testing.T) {
	svc, _ := env(t)
	ctx := context.Background()
	base := time.Date(2026, 12, 1, 9, 0, 0, 123456789, time.UTC)
	payload := []byte(`{"secret":"never-exposed"}`)
	pager := &fakeDLQPager{
		page: webhook.DeadLetterPage{
			Items: []webhook.DeadLetter{
				{
					ID:            "evt_1",
					Endpoint:      "https://hook.example/1",
					EventType:     "job.failed",
					Payload:       payload,
					SecretRefs:    []string{"sec_1"},
					StatusCode:    503,
					LastError:     "503 unavailable",
					Attempts:      2,
					FirstFailedAt: base,
					LastFailedAt:  base.Add(time.Second),
				},
			},
			HasMore:    true,
			TotalDepth: 42,
		},
	}
	svc.deps.Replayer = pager

	// Invalid cursor must fail before touching Valkey.
	bad := "not-a-cursor"
	if _, err := svc.ListDeadLetters(ctx, "sub_1", &bad, nil); !errors.Is(err, ErrBadRequest) {
		t.Fatalf("bad cursor err=%v, want ErrBadRequest", err)
	}
	if pager.pageCalls != 0 || pager.listCalls != 0 {
		t.Fatalf("invalid cursor touched Valkey: pageCalls=%d listCalls=%d", pager.pageCalls, pager.listCalls)
	}

	// Valid paged call uses ListSubscriptionPage, preserves redaction and RFC3339Nano|ID Next cursor.
	got, err := svc.ListDeadLetters(ctx, "sub_1", nil, nil)
	if err != nil {
		t.Fatalf("ListDeadLetters: %v", err)
	}
	if pager.pageCalls != 1 || pager.listCalls != 0 || pager.lastCur != nil || pager.lastLimit != svc.cfg.PageLimit {
		t.Fatalf("pager state: pageCalls=%d listCalls=%d lastCur=%v lastLimit=%d", pager.pageCalls, pager.listCalls, pager.lastCur, pager.lastLimit)
	}
	wantNext := base.UTC().Format(time.RFC3339Nano) + "|evt_1"
	wantHash := sha256.Sum256(payload)
	if got.TotalDepth != 42 || len(got.Items) != 1 || got.Next == nil || *got.Next != wantNext {
		t.Fatalf("got=%+v wantNext=%q", got, wantNext)
	}
	if got.Items[0].PayloadSha256 != hex.EncodeToString(wantHash[:]) || got.Items[0].PayloadBytes != len(payload) {
		t.Fatalf("redacted summary=%+v", got.Items[0])
	}

	// Passing Next cursor forwards parsed DeadLetterCursor to pager.
	if _, err := svc.ListDeadLetters(ctx, "sub_1", got.Next, nil); err != nil {
		t.Fatalf("ListDeadLetters with cursor: %v", err)
	}
	if pager.lastCur == nil || !pager.lastCur.FirstFailedAt.Equal(base) || pager.lastCur.ID != "evt_1" {
		t.Fatalf("forwarded cursor=%+v, want (%v, evt_1)", pager.lastCur, base)
	}

	// Error translation from pager.
	pager.err = redisstore.ErrKey
	if _, err := svc.ListDeadLetters(ctx, "sub_1", nil, nil); !errors.Is(err, ErrBadRequest) {
		t.Fatalf("pager ErrKey translation err=%v, want ErrBadRequest", err)
	}
}

func TestReplayDeadLetterIdempotentAndAudit(t *testing.T) {
	svc, entities := env(t)
	replayer := &okReplayer{}
	svc.deps.Replayer = replayer
	status, body, err := svc.ReplayDeadLetter(context.Background(), "sub_1", "evt_9", "replay-key", []byte(`{"event_id":"evt_9"}`))
	if err != nil || status != 202 || len(body) == 0 || replayer.called != 1 || replayer.lastSubID != "sub_1" || replayer.lastID != "evt_9" {
		t.Fatalf("replay status=%d body=%s err=%v calls=%d sub=%q id=%q", status, body, err, replayer.called, replayer.lastSubID, replayer.lastID)
	}
	status2, body2, err := svc.ReplayDeadLetter(context.Background(), "sub_1", "evt_9", "replay-key", []byte(`{"event_id":"evt_9"}`))
	if err != nil || status2 != 202 || string(body2) != string(body) || replayer.called != 1 {
		t.Fatalf("replay again status=%d err=%v calls=%d", status2, err, replayer.called)
	}
	auditID := dlqReplayAuditEventID("sub_1", "evt_9", "replay-key")
	raw, _, err := entities.Load(context.Background(), domain.KindEvent, auditID)
	if err != nil || len(raw) == 0 {
		t.Fatalf("audit missing id=%q raw=%s err=%v", auditID, raw, err)
	}
}

type funcReplayer struct {
	fn func(ctx context.Context, subID, id string) webhook.Result
}

func (f funcReplayer) ReplaySubscription(ctx context.Context, subID, id string) webhook.Result {
	return f.fn(ctx, subID, id)
}

type failOnceCreateEntities struct {
	*memEntities
	err    error
	failed bool
}

func (e *failOnceCreateEntities) Create(ctx context.Context, kind domain.EntityKind, payload json.RawMessage) error {
	if !e.failed && e.err != nil {
		e.failed = true
		return e.err
	}
	return e.memEntities.Create(ctx, kind, payload)
}

type failOnceTickets struct {
	*memTickets
	err    error
	failed bool
}

func (f *failOnceTickets) Issue(ctx context.Context, subject string, ttl time.Duration) (TicketRecord, error) {
	if !f.failed && f.err != nil {
		f.failed = true
		return TicketRecord{}, f.err
	}
	return f.memTickets.Issue(ctx, subject, ttl)
}

func TestReplayDeadLetterValidationAndCrossSubIsolation(t *testing.T) {
	svc, entities := env(t)
	replayer := &okReplayer{}
	svc.deps.Replayer = replayer
	ctx := context.Background()

	if _, _, err := svc.ReplayDeadLetter(ctx, "", "evt_9", "k1", []byte(`{"event_id":"evt_9"}`)); !errors.Is(err, ErrBadRequest) {
		t.Fatalf("empty subID err=%v, want ErrBadRequest", err)
	}
	if _, _, err := svc.ReplayDeadLetter(ctx, "sub_1", "", "k1", []byte(`{"event_id":""}`)); !errors.Is(err, ErrBadRequest) {
		t.Fatalf("empty eventID err=%v, want ErrBadRequest", err)
	}
	if _, _, err := svc.ReplayDeadLetter(ctx, "sub_1", "evt_9", "", []byte(`{"event_id":"evt_9"}`)); !errors.Is(err, ErrBadRequest) {
		t.Fatalf("empty idemKey err=%v, want ErrBadRequest", err)
	}

	rawBody := []byte(`{"event_id":"evt_9"}`)
	if status, _, err := svc.ReplayDeadLetter(ctx, "sub_1", "evt_9", "shared-key", rawBody); err != nil || status != 202 {
		t.Fatalf("sub_1 replay status=%d err=%v", status, err)
	}
	if status, _, err := svc.ReplayDeadLetter(ctx, "sub_2", "evt_9", "shared-key", rawBody); err != nil || status != 202 {
		t.Fatalf("sub_2 replay status=%d err=%v", status, err)
	}
	if replayer.called != 2 {
		t.Fatalf("expected 2 replay calls across subscriptions, got %d", replayer.called)
	}
	// Repeated replay for the same subscription with a new idempotency key writes a distinct audit event.
	if status, _, err := svc.ReplayDeadLetter(ctx, "sub_1", "evt_9", "second-key", rawBody); err != nil || status != 202 {
		t.Fatalf("sub_1 second replay status=%d err=%v", status, err)
	}
	if replayer.called != 3 {
		t.Fatalf("expected 3 replay calls, got %d", replayer.called)
	}

	id1 := dlqReplayAuditEventID("sub_1", "evt_9", "shared-key")
	id2 := dlqReplayAuditEventID("sub_2", "evt_9", "shared-key")
	id3 := dlqReplayAuditEventID("sub_1", "evt_9", "second-key")
	if id1 == id2 || id1 == id3 || id2 == id3 {
		t.Fatalf("audit IDs collided: %q %q %q", id1, id2, id3)
	}
	for _, tc := range []struct {
		id    string
		subID string
	}{
		{id1, "sub_1"},
		{id2, "sub_2"},
		{id3, "sub_1"},
	} {
		raw, _, err := entities.Load(ctx, domain.KindEvent, tc.id)
		if err != nil {
			t.Fatalf("load audit %q: %v", tc.id, err)
		}
		var ev domain.Event
		if err := json.Unmarshal(raw, &ev); err != nil {
			t.Fatalf("unmarshal audit %q: %v", tc.id, err)
		}
		if gotSub, _ := ev.Data["subscription_id"].(string); gotSub != tc.subID {
			t.Fatalf("audit %q subscription_id=%q, want %q", tc.id, gotSub, tc.subID)
		}
	}

	// Reusing an Idempotency-Key with a different eventID (even with identical rawBody) returns mismatch.
	if _, _, err := svc.ReplayDeadLetter(ctx, "sub_1", "evt_other", "shared-key", rawBody); !errors.Is(err, redisstore.ErrIdempotencyMismatch) {
		t.Fatalf("different eventID same body err=%v, want ErrIdempotencyMismatch", err)
	}
	// Reusing an Idempotency-Key with a different body on the same subscription returns mismatch.
	if _, _, err := svc.ReplayDeadLetter(ctx, "sub_1", "evt_other", "shared-key", []byte(`{"event_id":"evt_other"}`)); !errors.Is(err, redisstore.ErrIdempotencyMismatch) {
		t.Fatalf("mismatch err=%v, want ErrIdempotencyMismatch", err)
	}
}

func TestReplayDeadLetterErrorClassificationAndAbort(t *testing.T) {
	ctx := context.Background()
	errStore := errors.New("valkey connection refused")
	cases := []struct {
		name      string
		result    webhook.Result
		wantErr   error
		checkNone bool
	}{
		{
			name:    "not_found",
			result:  webhook.Result{DeliveryID: "evt_1", Err: fmt.Errorf("webhook: replay: %w", webhook.ErrNotFound)},
			wantErr: ErrNotFound,
		},
		{
			name:    "bad_input",
			result:  webhook.Result{DeliveryID: "evt_1", Err: fmt.Errorf("webhook: %w", redisstore.ErrBadInput)},
			wantErr: ErrBadRequest,
		},
		{
			name:    "bad_key",
			result:  webhook.Result{DeliveryID: "evt_1", Err: fmt.Errorf("webhook: %w", redisstore.ErrKey)},
			wantErr: ErrBadRequest,
		},
		{
			name:    "downstream_503",
			result:  webhook.Result{DeliveryID: "evt_1", StatusCode: 503, Retryable: true, Err: errors.New("endpoint returned 503")},
			wantErr: ErrBadGateway,
		},
		{
			name:    "downstream_400",
			result:  webhook.Result{DeliveryID: "evt_1", StatusCode: 400, Retryable: false, Err: errors.New("endpoint returned 400")},
			wantErr: ErrBadGateway,
		},
		{
			name:    "downstream_retryable_timeout",
			result:  webhook.Result{DeliveryID: "evt_1", StatusCode: 0, Retryable: true, Err: errors.New("dial timeout")},
			wantErr: ErrBadGateway,
		},
		{
			name:      "storage_error_preserved",
			result:    webhook.Result{DeliveryID: "evt_1", Err: errStore},
			wantErr:   errStore,
			checkNone: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			svc, _ := env(t)
			calls := 0
			svc.deps.Replayer = funcReplayer{fn: func(_ context.Context, _, id string) webhook.Result {
				calls++
				if calls == 1 {
					return tc.result
				}
				return webhook.Result{DeliveryID: id, OK: true, StatusCode: 204}
			}}
			raw := []byte(`{"event_id":"evt_1"}`)
			_, _, err := svc.ReplayDeadLetter(ctx, "sub_1", "evt_1", "k-"+tc.name, raw)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("err=%v, want %v", err, tc.wantErr)
			}
			if tc.checkNone && (errors.Is(err, ErrNotFound) || errors.Is(err, ErrBadRequest) || errors.Is(err, ErrBadGateway)) {
				t.Fatalf("storage error misclassified as %v", err)
			}
			// Inflight key was aborted, so retrying with the same Idempotency-Key succeeds.
			status, _, err := svc.ReplayDeadLetter(ctx, "sub_1", "evt_1", "k-"+tc.name, raw)
			if err != nil || status != 202 {
				t.Fatalf("retry after error status=%d err=%v, want 202 nil", status, err)
			}
		})
	}
}

func TestReplayDeadLetterKeepsIdempotencyKeyOnPostReplayAuditFailure(t *testing.T) {
	ctx := context.Background()
	errWriteTimeout := errors.New("valkey write timeout")
	svc, entities := env(t)
	svc.deps.Entities = &failOnceCreateEntities{memEntities: entities, err: errWriteTimeout}
	replayer := &okReplayer{}
	svc.deps.Replayer = replayer
	raw := []byte(`{"event_id":"evt_9"}`)
	if _, _, err := svc.ReplayDeadLetter(ctx, "sub_1", "evt_9", "audit-retry", raw); !errors.Is(err, errWriteTimeout) {
		t.Fatalf("first attempt err=%v, want %v", err, errWriteTimeout)
	}
	if replayer.called != 1 {
		t.Fatalf("first attempt replay calls=%d, want 1", replayer.called)
	}
	// ReplaySubscription already executed; the idempotency key must stay reserved so a retry
	// does not trigger a duplicate webhook replay.
	if _, _, err := svc.ReplayDeadLetter(ctx, "sub_1", "evt_9", "audit-retry", raw); !errors.Is(err, redisstore.ErrIdempotencyInflight) {
		t.Fatalf("retry err=%v, want ErrIdempotencyInflight", err)
	}
	if replayer.called != 1 {
		t.Fatalf("retry re-executed ReplaySubscription: calls=%d, want 1", replayer.called)
	}
}

func TestReplayDeadLetterToleratesExistingAuditEventOnRetry(t *testing.T) {
	ctx := context.Background()
	svc, entities := env(t)
	svc.deps.Replayer = &okReplayer{}
	raw := []byte(`{"event_id":"evt_9"}`)
	// Simulate a previous partial attempt where the audit event was created before Commit failed.
	existingAudit := domain.Event{
		Envelope: domain.Envelope{ID: dlqReplayAuditEventID("sub_1", "evt_9", "partial-retry"), SchemaVersion: domain.SchemaV1, Revision: 1},
		Type:     "webhook.deadletter.replayed",
		Data:     map[string]any{"event_id": "evt_9", "subscription_id": "sub_1", "actor": "telemetry"},
	}
	auditBytes, err := json.Marshal(existingAudit)
	if err != nil {
		t.Fatal(err)
	}
	if err := entities.Create(ctx, domain.KindEvent, auditBytes); err != nil {
		t.Fatal(err)
	}
	status, body, err := svc.ReplayDeadLetter(ctx, "sub_1", "evt_9", "partial-retry", raw)
	if err != nil || status != 202 || len(body) == 0 {
		t.Fatalf("retry with existing audit status=%d body=%s err=%v, want 202 nil", status, body, err)
	}
}

type ctxCheckingIdem struct {
	*memIdem
}

func (c *ctxCheckingIdem) Abort(ctx context.Context, tenantID, scopedKey, reqHash string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if _, ok := ctx.Deadline(); !ok {
		return errors.New("abort context missing bounded deadline")
	}
	return c.memIdem.Abort(ctx, tenantID, scopedKey, reqHash)
}

func TestAbortIdempotencySucceedsWhenCallerContextCancelled(t *testing.T) {
	t.Run("dlq_replay", func(t *testing.T) {
		svc, _ := env(t)
		svc.deps.Idempotency = &ctxCheckingIdem{memIdem: &memIdem{}}
		reqCtx, cancel := context.WithCancel(context.Background())
		calls := 0
		svc.deps.Replayer = funcReplayer{fn: func(_ context.Context, _, id string) webhook.Result {
			calls++
			if calls == 1 {
				cancel()
				return webhook.Result{DeliveryID: id, Retryable: true, Err: context.Canceled}
			}
			return webhook.Result{DeliveryID: id, OK: true, StatusCode: 204}
		}}
		raw := []byte(`{"event_id":"evt_cancel"}`)
		if _, _, err := svc.ReplayDeadLetter(reqCtx, "sub_1", "evt_cancel", "cancel-key", raw); !errors.Is(err, ErrBadGateway) {
			t.Fatalf("cancelled replay err=%v, want ErrBadGateway", err)
		}
		// Abort detached from cancelled reqCtx, so retry succeeds instead of ErrIdempotencyInflight.
		status, _, err := svc.ReplayDeadLetter(context.Background(), "sub_1", "evt_cancel", "cancel-key", raw)
		if err != nil || status != 202 {
			t.Fatalf("retry after cancelled replay status=%d err=%v, want 202 nil", status, err)
		}
	})

	t.Run("issue_ticket", func(t *testing.T) {
		svc, _ := env(t)
		svc.deps.Idempotency = &ctxCheckingIdem{memIdem: &memIdem{}}
		reqCtx, cancel := context.WithCancel(context.Background())
		base := &memTickets{}
		calls := 0
		svc.deps.Tickets = funcTickets{fn: func(ctx context.Context, subject string, ttl time.Duration) (TicketRecord, error) {
			calls++
			if calls == 1 {
				cancel()
				return TicketRecord{}, context.Canceled
			}
			return base.Issue(ctx, subject, ttl)
		}}
		if _, _, _, err := svc.IssueTicket(reqCtx, "tester", "cancel-ticket"); !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled IssueTicket err=%v, want context.Canceled", err)
		}
		ticket, status, body, err := svc.IssueTicket(context.Background(), "tester", "cancel-ticket")
		if err != nil || status != 200 || ticket.Ticket == "" || len(body) == 0 {
			t.Fatalf("retry after cancelled IssueTicket ticket=%+v status=%d body=%s err=%v", ticket, status, body, err)
		}
	})
}

type funcTickets struct {
	fn func(ctx context.Context, subject string, ttl time.Duration) (TicketRecord, error)
}

func (f funcTickets) Issue(ctx context.Context, subject string, ttl time.Duration) (TicketRecord, error) {
	return f.fn(ctx, subject, ttl)
}

func (f funcTickets) Consume(_ context.Context, _ string) (TicketRecord, error) {
	return TicketRecord{}, nil
}

func TestIssueTicketAbortsIdempotencyOnIssueFailure(t *testing.T) {
	svc, _ := env(t)
	errIssue := errors.New("valkey ticket store unavailable")
	svc.deps.Tickets = &failOnceTickets{memTickets: &memTickets{}, err: errIssue}
	ctx := context.Background()

	if _, _, _, err := svc.IssueTicket(ctx, "tester", "ticket-retry"); !errors.Is(err, errIssue) {
		t.Fatalf("first IssueTicket err=%v, want %v", err, errIssue)
	}
	// Because inflight idempotency was aborted, retrying with the same key succeeds instead of 409 conflict.
	ticket, status, body, err := svc.IssueTicket(ctx, "tester", "ticket-retry")
	if err != nil || status != 200 || ticket.Ticket == "" || len(body) == 0 {
		t.Fatalf("retry IssueTicket ticket=%+v status=%d body=%s err=%v", ticket, status, body, err)
	}
}

func TestMemIdemInflightAndMismatchSemantics(t *testing.T) {
	ctx := context.Background()
	m := &memIdem{}
	rec, err := m.Begin(ctx, "t1", "k1", "h1", "", "", time.Minute)
	if err != nil || rec.Outcome != redisstore.IdemStarted {
		t.Fatalf("first begin rec=%+v err=%v", rec, err)
	}
	if _, err := m.Begin(ctx, "t1", "k1", "h1", "", "", time.Minute); !errors.Is(err, redisstore.ErrIdempotencyInflight) {
		t.Fatalf("inflight duplicate err=%v, want ErrIdempotencyInflight", err)
	}
	if _, err := m.Begin(ctx, "t1", "k1", "h2", "", "", time.Minute); !errors.Is(err, redisstore.ErrIdempotencyMismatch) {
		t.Fatalf("inflight mismatch err=%v, want ErrIdempotencyMismatch", err)
	}
	if err := m.Abort(ctx, "t1", "k1", "h1"); err != nil {
		t.Fatalf("abort: %v", err)
	}
	rec, err = m.Begin(ctx, "t1", "k1", "h1", "", "", time.Minute)
	if err != nil || rec.Outcome != redisstore.IdemStarted {
		t.Fatalf("begin after abort rec=%+v err=%v", rec, err)
	}
	if err := m.Commit(ctx, "t1", "k1", "h1", 202, "", []byte(`{"ok":true}`), time.Minute); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if _, err := m.Begin(ctx, "t1", "k1", "h2", "", "", time.Minute); !errors.Is(err, redisstore.ErrIdempotencyMismatch) {
		t.Fatalf("done mismatch err=%v, want ErrIdempotencyMismatch", err)
	}
	rec, err = m.Begin(ctx, "t1", "k1", "h1", "", "", time.Minute)
	if err != nil || rec.Outcome != redisstore.IdemReplay || rec.StatusCode != 202 {
		t.Fatalf("replay rec=%+v err=%v", rec, err)
	}
}

func TestTelemetryConfigValidationBranches(t *testing.T) {
	valid := Config{PageLimit: 1, MaxFilteredEventScanBatches: 1, TicketTTL: time.Millisecond, TicketTenant: "x", StreamPollInterval: time.Millisecond, MutationIdempotencyTTL: time.Minute, MaxBodyBytes: 1 << 20}
	if err := valid.validate(); err != nil {
		t.Fatal(err)
	}
	for _, mutate := range []func(*Config){func(c *Config) { c.PageLimit = 0 }, func(c *Config) { c.MaxFilteredEventScanBatches = 0 }, func(c *Config) { c.TicketTTL = 0 }, func(c *Config) { c.TicketTenant = "" }, func(c *Config) { c.StreamPollInterval = 0 }} {
		bad := valid
		mutate(&bad)
		if err := bad.validate(); err == nil {
			t.Fatal("invalid config accepted")
		}
	}
}

func TestTelemetryDependencyValidationBranches(t *testing.T) {
	svc, _ := env(t)
	valid := svc.deps
	for _, mutate := range []func(*Dependencies){func(d *Dependencies) { d.Entities = nil }, func(d *Dependencies) { d.Logs = nil }, func(d *Dependencies) { d.Ledger = nil }, func(d *Dependencies) { d.Tickets = nil }, func(d *Dependencies) { d.Idempotency = nil }, func(d *Dependencies) { d.Clock = nil }} {
		bad := valid
		mutate(&bad)
		if err := bad.validate(); err == nil {
			t.Fatal("invalid dependencies accepted")
		}
	}
}

func TestGetAttemptExposesOnlyValidExecutorDigest(t *testing.T) {
	entities := newMemEntities()
	logs := memLogs{"pool_1/runtime/att_1": {
		"job":             "job_1",
		"sys":             "sys_1",
		"fence":           "1",
		"estimated_units": "1",
		"revision":        "1",
		"created_ms":      "1700000000000",
		"updated_ms":      "1700000000000",
		"kind":            "jit_ephemeral",
		"isolation":       "moby-rootless",
		"state":           "succeeded",
		"executor_digest": "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
	}}
	svc, err := NewService(Config{PageLimit: 2, MaxFilteredEventScanBatches: 16, TicketTTL: time.Minute, TicketTenant: "telemetry", StreamPollInterval: time.Millisecond, MutationIdempotencyTTL: time.Minute, MaxBodyBytes: 1 << 20}, Dependencies{Entities: entities, Logs: logs, Ledger: memLedger{}, Tickets: &memTickets{}, Idempotency: &memIdem{}, Clock: fixedClock{}})
	if err != nil {
		t.Fatal(err)
	}
	seed(t, entities)
	attempt, err := svc.GetAttempt(context.Background(), "att_1")
	if err != nil {
		t.Fatal(err)
	}
	if attempt.ExecutorDigest == nil || *attempt.ExecutorDigest != "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef" {
		t.Fatalf("executor digest=%v", attempt.ExecutorDigest)
	}
	logs["pool_1/runtime/att_1"]["executor_digest"] = "sha256:not-hex"
	if _, err := svc.GetAttempt(context.Background(), "att_1"); err == nil {
		t.Fatal("invalid executor digest accepted")
	}
}

func newRedisBackedLogService(t testing.TB, pageLimit int, logHash map[string]string) (*Service, *fakeRedisCounts) {
	t.Helper()
	return newRedisBackedLogServiceWithMeta(t, pageLimit, nil, logHash)
}

func newRedisBackedLogServiceWithMeta(t testing.TB, pageLimit int, attHash, logHash map[string]string) (*Service, *fakeRedisCounts) {
	t.Helper()
	key, err := redisstore.PoolAttemptKey("pool_1", "att_1")
	if err != nil {
		t.Fatal(err)
	}
	counts := &fakeRedisCounts{}
	values := map[string]map[string]string{
		key + ":logs": logHash,
	}
	if attHash != nil {
		values[key] = attHash
	}
	slots := fakeSlots{
		values: values,
		counts: counts,
	}
	logs, ledger, err := NewRedisReadModel(slots)
	if err != nil {
		t.Fatal(err)
	}
	entities := newMemEntities()
	if tt, ok := t.(*testing.T); ok {
		seed(tt, entities)
	} else {
		now := time.UnixMilli(1700000000000).UTC()
		env := domain.Envelope{SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now}
		sysEnv := env
		sysEnv.ID = "sys_1"
		jobEnv := env
		jobEnv.ID = "job_1"
		attEnv := env
		attEnv.ID = "att_1"
		sysRaw, _ := json.Marshal(domain.System{Envelope: sysEnv, PoolID: "pool_1", Status: domain.SystemOnline})
		jobRaw, _ := json.Marshal(domain.Job{Envelope: jobEnv, PoolID: "pool_1", State: domain.JobRunning})
		attRaw, _ := json.Marshal(domain.Attempt{Envelope: attEnv, JobID: "job_1", SystemID: "sys_1"})
		_ = entities.Create(context.Background(), domain.KindSystem, sysRaw)
		_ = entities.Create(context.Background(), domain.KindJob, jobRaw)
		_ = entities.Create(context.Background(), domain.KindAttempt, attRaw)
	}
	svc, err := NewService(Config{
		PageLimit:                   pageLimit,
		MaxFilteredEventScanBatches: 16,
		TicketTTL:                   time.Minute,
		TicketTenant:                "telemetry",
		StreamPollInterval:          time.Millisecond,
		MutationIdempotencyTTL:      time.Minute,
		MaxBodyBytes:                1 << 20,
	}, Dependencies{
		Entities:    entities,
		Logs:        logs,
		Ledger:      ledger,
		Tickets:     &memTickets{},
		Idempotency: &memIdem{},
		Clock:       fixedClock{},
	})
	if err != nil {
		t.Fatal(err)
	}
	return svc, counts
}

func TestAttemptLogsBoundedHMGETContiguousMultiPage(t *testing.T) {
	hash := map[string]string{}
	for i := range 7 {
		hash[strconv.Itoa(i)] = "line-" + strconv.Itoa(i)
	}
	svc, counts := newRedisBackedLogServiceWithMeta(t, 2, map[string]string{"log_max_offset": "6"}, hash)
	ctx := context.Background()

	var cursor *string
	var collected []telemetryhttp.LogRecord
	for pageNum := range 4 {
		p, err := svc.GetAttemptLogs(ctx, "att_1", cursor)
		if err != nil {
			t.Fatalf("page %d: %v", pageNum, err)
		}
		collected = append(collected, p.Items...)
		if pageNum < 3 {
			if len(p.Items) != 2 || p.Next == nil {
				t.Fatalf("page %d: got items=%d next=%v", pageNum, len(p.Items), p.Next)
			}
			if counts.hGet != 0 || counts.hGetAll != 0 || counts.hLen != 0 {
				t.Fatalf("page %d: expected zero HGet/HGetAll/HLen on non-terminal page, got %+v", pageNum, counts)
			}
		} else {
			if len(p.Items) != 1 || p.Next != nil {
				t.Fatalf("final page: got items=%d next=%v", len(p.Items), p.Next)
			}
			if counts.hGet != 1 || counts.hGetAll != 0 || counts.hLen != 0 {
				t.Fatalf("final page: expected single HGet and zero HGetAll/HLen, got %+v", counts)
			}
		}
		cursor = p.Next
	}
	if len(collected) != 7 {
		t.Fatalf("collected %d items, want 7", len(collected))
	}
	for i, rec := range collected {
		if rec.Offset != i || rec.Message != "line-"+strconv.Itoa(i) {
			t.Fatalf("item %d = %#v", i, rec)
		}
	}
	if counts.hMGet != 4 {
		t.Fatalf("hMGet=%d, want 4", counts.hMGet)
	}

	tailCursor := "6"
	for poll := range 2 {
		p, err := svc.GetAttemptLogs(ctx, "att_1", &tailCursor)
		if err != nil {
			t.Fatalf("tail poll %d: %v", poll, err)
		}
		if p.Items == nil || len(p.Items) != 0 || p.Next != nil {
			t.Fatalf("tail poll %d: got %#v", poll, p)
		}
		if counts.hGetAll != 0 || counts.hLen != 0 {
			t.Fatalf("tail poll %d: expected zero HGetAll/HLen, got %+v", poll, counts)
		}
	}
	if counts.hMGet != 6 || counts.hGet != 3 {
		t.Fatalf("after tail polls: got %+v, want hMGet=6 hGet=3", counts)
	}
}

func TestAttemptLogsBoundedHMGETEmptyAndSinglePage(t *testing.T) {
	ctx := context.Background()

	t.Run("empty", func(t *testing.T) {
		svc, counts := newRedisBackedLogService(t, 2, map[string]string{})
		p, err := svc.GetAttemptLogs(ctx, "att_1", nil)
		if err != nil {
			t.Fatal(err)
		}
		if p.Items == nil || len(p.Items) != 0 || p.Next != nil {
			t.Fatalf("empty page=%#v", p)
		}
		if counts.hGetAll != 0 || counts.hLen != 1 || counts.hMGet != 1 {
			t.Fatalf("counts=%+v", counts)
		}
	})

	t.Run("single partial page", func(t *testing.T) {
		svc, counts := newRedisBackedLogService(t, 3, map[string]string{"0": "a", "1": "b"})
		p, err := svc.GetAttemptLogs(ctx, "att_1", nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(p.Items) != 2 || p.Next != nil || p.Items[0].Message != "a" || p.Items[1].Message != "b" {
			t.Fatalf("single partial page=%#v", p)
		}
		if counts.hGetAll != 0 || counts.hLen != 1 || counts.hMGet != 1 {
			t.Fatalf("counts=%+v", counts)
		}
	})

	t.Run("single exact page", func(t *testing.T) {
		svc, counts := newRedisBackedLogService(t, 2, map[string]string{"0": "a", "1": "b"})
		p, err := svc.GetAttemptLogs(ctx, "att_1", nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(p.Items) != 2 || p.Next != nil || p.Items[0].Offset != 0 || p.Items[1].Offset != 1 {
			t.Fatalf("single exact page=%#v", p)
		}
		if counts.hGetAll != 0 || counts.hLen != 1 || counts.hMGet != 1 {
			t.Fatalf("counts=%+v", counts)
		}
	})
}

func TestAttemptLogsSparseAndNonNumericFallback(t *testing.T) {
	ctx := context.Background()
	hash := map[string]string{
		"0":     "zero",
		"2":     "two",
		"5":     "five",
		"10":    "ten",
		"meta":  "ignored",
		"-1":    "negative",
		"bogus": "nope",
	}

	for _, tc := range []struct {
		name             string
		attHash          map[string]string
		tailExpectHGetAl int
	}{
		{"without log_max_offset", nil, 3},
		{"with log_max_offset", map[string]string{"log_max_offset": "10"}, 2},
		{"with malformed log_max_offset", map[string]string{"log_max_offset": "not-an-int"}, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc, counts := newRedisBackedLogServiceWithMeta(t, 2, tc.attHash, hash)

			p1, err := svc.GetAttemptLogs(ctx, "att_1", nil)
			if err != nil || len(p1.Items) != 2 || p1.Next == nil || *p1.Next != "2" {
				t.Fatalf("page1=%#v err=%v", p1, err)
			}
			if p1.Items[0].Offset != 0 || p1.Items[1].Offset != 2 {
				t.Fatalf("page1 items=%#v", p1.Items)
			}

			p2, err := svc.GetAttemptLogs(ctx, "att_1", p1.Next)
			if err != nil || len(p2.Items) != 2 || p2.Next != nil {
				t.Fatalf("page2=%#v err=%v", p2, err)
			}
			if p2.Items[0].Offset != 5 || p2.Items[1].Offset != 10 {
				t.Fatalf("page2 items=%#v", p2.Items)
			}
			if counts.hGetAll != 2 {
				t.Fatalf("expected 2 fallback HGetAll calls for sparse log, got %d", counts.hGetAll)
			}

			tailCursor := "10"
			p3, err := svc.GetAttemptLogs(ctx, "att_1", &tailCursor)
			if err != nil || p3.Items == nil || len(p3.Items) != 0 || p3.Next != nil {
				t.Fatalf("tail=%#v err=%v", p3, err)
			}
			if counts.hGetAll != tc.tailExpectHGetAl {
				t.Fatalf("after tail poll: hGetAll=%d, want %d", counts.hGetAll, tc.tailExpectHGetAl)
			}
		})
	}

	t.Run("expired logs hash with log_max_offset", func(t *testing.T) {
		svc, counts := newRedisBackedLogServiceWithMeta(t, 2, map[string]string{"log_max_offset": "5"}, map[string]string{})
		pastCursor := "5"
		p, err := svc.GetAttemptLogs(ctx, "att_1", &pastCursor)
		if err != nil || p.Items == nil || len(p.Items) != 0 || p.Next != nil {
			t.Fatalf("past max=%#v err=%v", p, err)
		}
		if counts.hLen != 0 || counts.hGetAll != 0 {
			t.Fatalf("past max expected zero HLen/HGetAll, got %+v", counts)
		}
		beforeCursor := "2"
		p, err = svc.GetAttemptLogs(ctx, "att_1", &beforeCursor)
		if err != nil || p.Items == nil || len(p.Items) != 0 || p.Next != nil {
			t.Fatalf("before max=%#v err=%v", p, err)
		}
		if counts.hLen != 1 || counts.hGetAll != 0 {
			t.Fatalf("before max expected HLen=1 HGetAll=0, got %+v", counts)
		}
	})
}

func TestAttemptLogsCursorValidationAndOverflowGuards(t *testing.T) {
	ctx := context.Background()

	t.Run("invalid cursor fails fast without querying Valkey", func(t *testing.T) {
		svc, counts := newRedisBackedLogService(t, 2, map[string]string{"0": "zero"})
		for _, bad := range []string{"abc", "-1", "99999999999999999999999"} {
			c := bad
			if _, err := svc.GetAttemptLogs(ctx, "att_1", &c); !errors.Is(err, ErrBadRequest) {
				t.Fatalf("cursor=%q err=%v, want ErrBadRequest", bad, err)
			}
		}
		if counts.hMGet != 0 || counts.hLen != 0 || counts.hGetAll != 0 {
			t.Fatalf("expected zero Valkey calls on invalid cursor, got %+v", counts)
		}
	})

	t.Run("missing attempt keeps ErrNotFound precedence over bad cursor", func(t *testing.T) {
		svc, counts := newRedisBackedLogService(t, 2, map[string]string{"0": "zero"})
		bad := "not-a-number"
		if _, err := svc.GetAttemptLogs(ctx, "att_missing", &bad); !errors.Is(err, ErrNotFound) {
			t.Fatalf("err=%v, want ErrNotFound", err)
		}
		if counts.hMGet != 0 || counts.hLen != 0 || counts.hGetAll != 0 {
			t.Fatalf("expected zero Valkey calls on missing attempt, got %+v", counts)
		}
	})

	t.Run("MaxInt64 cursor returns empty without overflow", func(t *testing.T) {
		svc, counts := newRedisBackedLogService(t, 20, map[string]string{
			"0":                                  "zero",
			strconv.FormatInt(math.MaxInt64, 10): "max",
		})
		maxCursor := strconv.FormatInt(math.MaxInt64, 10)
		p, err := svc.GetAttemptLogs(ctx, "att_1", &maxCursor)
		if err != nil {
			t.Fatal(err)
		}
		if p.Items == nil || len(p.Items) != 0 || p.Next != nil {
			t.Fatalf("max cursor page=%#v", p)
		}
		if counts.hMGet != 0 || counts.hLen != 0 || counts.hGetAll != 0 {
			t.Fatalf("expected zero Valkey calls at MaxInt64, got %+v", counts)
		}
	})

	t.Run("near MaxInt cursor clamps HMGet range without wrapping negative", func(t *testing.T) {
		maxStr := strconv.Itoa(math.MaxInt)
		prevStr := strconv.Itoa(math.MaxInt - 1)
		svc, counts := newRedisBackedLogService(t, 20, map[string]string{
			prevStr: "almost",
			maxStr:  "last",
		})
		cursor := strconv.Itoa(math.MaxInt - 2)
		p, err := svc.GetAttemptLogs(ctx, "att_1", &cursor)
		if err != nil {
			t.Fatal(err)
		}
		if len(p.Items) != 2 || p.Next != nil {
			t.Fatalf("near-max page=%#v", p)
		}
		if p.Items[0].Offset != math.MaxInt-1 || p.Items[0].Message != "almost" ||
			p.Items[1].Offset != math.MaxInt || p.Items[1].Message != "last" {
			t.Fatalf("near-max items=%#v", p.Items)
		}
		if counts.hMGet != 1 || counts.hLen != 0 || counts.hGetAll != 0 {
			t.Fatalf("expected single HMGet and zero fallback, got %+v", counts)
		}
	})

	t.Run("offsets exceeding MaxInt are ignored without integer truncation", func(t *testing.T) {
		overflowStr := strconv.FormatUint(uint64(math.MaxInt)+1, 10)
		items, hasMore := paginateLogFields(map[string]string{
			"0":         "ok",
			overflowStr: "overflow",
		}, -1, 10)
		if hasMore || len(items) != 1 || items[0].Offset != 0 || items[0].Message != "ok" {
			t.Fatalf("items=%#v hasMore=%v, want single offset 0 item", items, hasMore)
		}
	})
}

func TestAttemptLogsPageErrorPropagation(t *testing.T) {
	ctx := context.Background()
	errBoom := errors.New("valkey down")
	key, err := redisstore.PoolAttemptKey("pool_1", "att_1")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name  string
		slots fakeSlots
	}{
		{"cmdable", fakeSlots{cmdableErr: errBoom}},
		{"hmget", fakeSlots{hmgetErr: errBoom}},
		{"hget", fakeSlots{values: map[string]map[string]string{key + ":logs": {}}, hgetErr: errBoom}},
		{"hlen", fakeSlots{values: map[string]map[string]string{key + ":logs": {}}, hlenErr: errBoom}},
		{"hgetall", fakeSlots{values: map[string]map[string]string{key + ":logs": {"5": "gap"}}, hgetallErr: errBoom}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logs, _, err := NewRedisReadModel(tc.slots)
			if err != nil {
				t.Fatal(err)
			}
			if _, _, err := logs.AttemptLogsPage(ctx, "pool_1", "att_1", -1, 2); !errors.Is(err, errBoom) {
				t.Fatalf("err=%v, want %v", err, errBoom)
			}
		})
	}
	logs, _, err := NewRedisReadModel(fakeSlots{})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := logs.AttemptLogsPage(ctx, "", "att_1", -1, 2); err == nil {
		t.Fatal("empty poolID accepted")
	}
}

func BenchmarkGetAttemptLogsPagination(b *testing.B) {
	const totalLines = 2000
	const pageLimit = 20
	hash := make(map[string]string, totalLines)
	for i := range totalLines {
		hash[strconv.Itoa(i)] = "log line payload for attempt execution"
	}
	ctx := context.Background()

	b.Run("BoundedHMGET", func(b *testing.B) {
		svc, _ := newRedisBackedLogServiceWithMeta(b, pageLimit, map[string]string{"log_max_offset": strconv.Itoa(totalLines - 1)}, hash)
		b.ResetTimer()
		for range b.N {
			var cursor *string
			read := 0
			for {
				p, err := svc.GetAttemptLogs(ctx, "att_1", cursor)
				if err != nil {
					b.Fatal(err)
				}
				read += len(p.Items)
				if p.Next == nil {
					break
				}
				cursor = p.Next
			}
			if read != totalLines {
				b.Fatalf("read %d, want %d", read, totalLines)
			}
		}
	})

	b.Run("TailPollSteadyState", func(b *testing.B) {
		lastCursor := strconv.Itoa(totalLines - 1)
		svc, counts := newRedisBackedLogServiceWithMeta(b, pageLimit, map[string]string{"log_max_offset": lastCursor}, hash)
		b.ResetTimer()
		for range b.N {
			p, err := svc.GetAttemptLogs(ctx, "att_1", &lastCursor)
			if err != nil {
				b.Fatal(err)
			}
			if len(p.Items) != 0 || p.Next != nil {
				b.Fatalf("unexpected tail page=%#v", p)
			}
		}
		if counts.hGetAll != 0 {
			b.Fatalf("expected zero HGetAll on steady-state tail poll, got %d", counts.hGetAll)
		}
	})

	b.Run("LegacyHGetAll", func(b *testing.B) {
		key, err := redisstore.PoolAttemptKey("pool_1", "att_1")
		if err != nil {
			b.Fatal(err)
		}
		slots := fakeSlots{values: map[string]map[string]string{key + ":logs": hash}}
		logs, _, err := NewRedisReadModel(slots)
		if err != nil {
			b.Fatal(err)
		}
		b.ResetTimer()
		for range b.N {
			after := int64(-1)
			read := 0
			for {
				fields, err := logs.AttemptLogs(ctx, "pool_1", "att_1")
				if err != nil {
					b.Fatal(err)
				}
				items, hasMore := paginateLogFields(fields, after, pageLimit)
				read += len(items)
				if !hasMore || len(items) == 0 {
					break
				}
				after = int64(items[len(items)-1].Offset)
			}
			if read != totalLines {
				b.Fatalf("read %d, want %d", read, totalLines)
			}
		}
	})
}

type indexedMemEntities struct {
	*memEntities
	failJobScan       bool
	recordScanLimits  bool
	scanCalls         map[domain.EntityKind]int
	scanLimits        map[domain.EntityKind][]int
	cardinalityCalls  int
	cardinalityResult []int64
	cardinalityErr    error
}

func newIndexedMemEntities(base *memEntities) *indexedMemEntities {
	return &indexedMemEntities{
		memEntities: base,
		scanCalls:   map[domain.EntityKind]int{},
		scanLimits:  map[domain.EntityKind][]int{},
	}
}

func (m *indexedMemEntities) Scan(ctx context.Context, kind domain.EntityKind, cursor string, limit int) ([]json.RawMessage, string, error) {
	m.scanCalls[kind]++
	if m.recordScanLimits {
		m.scanLimits[kind] = append(m.scanLimits[kind], limit)
	}
	if m.failJobScan && kind == domain.KindJob {
		return nil, "", errors.New("unexpected full scan of domain.KindJob when JobFilterIndexCardinalities is available")
	}
	return m.memEntities.Scan(ctx, kind, cursor, limit)
}

func (m *indexedMemEntities) JobFilterIndexCardinalities(_ context.Context, indexes []redisstore.JobFilterIndex) ([]int64, error) {
	m.cardinalityCalls++
	if m.cardinalityErr != nil {
		return nil, m.cardinalityErr
	}
	if m.cardinalityResult != nil {
		return m.cardinalityResult, nil
	}
	counts := make([]int64, len(indexes))
	for i, idx := range indexes {
		if idx.Kind != redisstore.JobFilterState {
			continue
		}
		var n int64
		for _, raw := range m.items[domain.KindJob] {
			var job domain.Job
			if json.Unmarshal(raw, &job) == nil && job.State == idx.State {
				n++
			}
		}
		counts[i] = n
	}
	return counts, nil
}

func newOverviewTestService(tb testing.TB, entities domain.EntityStore, pageLimit int) *Service {
	tb.Helper()
	svc, err := NewService(
		Config{
			PageLimit:                   pageLimit,
			MaxFilteredEventScanBatches: 16,
			TicketTTL:                   time.Minute,
			TicketTenant:                "telemetry",
			StreamPollInterval:          time.Millisecond,
			MutationIdempotencyTTL:      time.Minute,
			MaxBodyBytes:                1 << 20,
		},
		Dependencies{
			Entities:    entities,
			Logs:        memLogs{},
			Ledger:      memLedger{},
			Tickets:     &memTickets{},
			Idempotency: &memIdem{},
			Clock:       fixedClock{},
		},
	)
	if err != nil {
		tb.Fatal(err)
	}
	return svc
}

func TestOverviewQueuedJobsIndexParityAndFallback(t *testing.T) {
	ctx := context.Background()
	fallbackEntities := newMemEntities()
	for i, status := range []domain.SystemStatus{domain.SystemOnline, domain.SystemPaused, domain.SystemOnline} {
		fallbackEntities.put(t, domain.KindSystem, domain.System{
			Envelope: envelope("sys_" + strconv.Itoa(i+1)),
			PoolID:   "pool_1",
			Status:   status,
		})
	}
	for i, state := range []domain.JobState{
		domain.JobQueued,
		domain.JobSucceeded,
		domain.JobQueued,
		domain.JobRunning,
		domain.JobFailed,
	} {
		fallbackEntities.put(t, domain.KindJob, domain.Job{
			Envelope: envelope("job_" + strconv.Itoa(i+1)),
			State:    state,
		})
	}

	indexedEntities := newIndexedMemEntities(fallbackEntities)
	indexedEntities.failJobScan = true
	indexedEntities.recordScanLimits = true

	fallbackSvc := newOverviewTestService(t, fallbackEntities, 20)
	indexedSvc := newOverviewTestService(t, indexedEntities, 20)

	want, err := fallbackSvc.Overview(ctx)
	if err != nil {
		t.Fatalf("fallback Overview: %v", err)
	}
	got, err := indexedSvc.Overview(ctx)
	if err != nil {
		t.Fatalf("indexed Overview: %v", err)
	}
	if got != want {
		t.Fatalf("indexed Overview = %+v, want parity with fallback %+v", got, want)
	}
	if got.Systems != 2 || got.QueuedJobs != 2 {
		t.Fatalf("Overview = %+v, want Systems=2 QueuedJobs=2", got)
	}
	if indexedEntities.scanCalls[domain.KindJob] != 0 {
		t.Fatalf("indexed Overview scanned KindJob %d times, want 0", indexedEntities.scanCalls[domain.KindJob])
	}
	if indexedEntities.cardinalityCalls != 1 {
		t.Fatalf("cardinalityCalls = %d, want 1", indexedEntities.cardinalityCalls)
	}
	if len(indexedEntities.scanLimits[domain.KindSystem]) != 1 || indexedEntities.scanLimits[domain.KindSystem][0] < 256 {
		t.Fatalf("KindSystem scan limits = %v, want single scan with limit >= 256", indexedEntities.scanLimits[domain.KindSystem])
	}

	errBoom := errors.New("cardinality failed")
	cases := []struct {
		name   string
		result []int64
		err    error
	}{
		{name: "store error", err: errBoom},
		{name: "empty slice", result: []int64{}},
		{name: "too many elements", result: []int64{1, 2}},
		{name: "negative count", result: []int64{-1}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			bad := newIndexedMemEntities(fallbackEntities)
			bad.failJobScan = true
			bad.cardinalityResult = tc.result
			bad.cardinalityErr = tc.err
			svc := newOverviewTestService(t, bad, 20)
			if _, err := svc.Overview(ctx); err == nil {
				t.Fatalf("Overview(%s) succeeded, want error", tc.name)
			} else if tc.err != nil && !errors.Is(err, tc.err) {
				t.Fatalf("Overview(%s) err = %v, want %v", tc.name, err, tc.err)
			}
		})
	}
}

func seedOverviewBenchmarkEntities(tb testing.TB, totalJobs, queuedJobs, onlineSystems int) *memEntities {
	tb.Helper()
	entities := newMemEntities()
	for i := range onlineSystems + 2 {
		status := domain.SystemOnline
		if i >= onlineSystems {
			status = domain.SystemPaused
		}
		raw, err := json.Marshal(domain.System{
			Envelope: envelope("sys_" + strconv.Itoa(1000+i)),
			PoolID:   "pool_1",
			Status:   status,
		})
		if err != nil {
			tb.Fatal(err)
		}
		if err := entities.Create(context.Background(), domain.KindSystem, raw); err != nil {
			tb.Fatal(err)
		}
	}
	for i := range totalJobs {
		state := domain.JobSucceeded
		if i < queuedJobs {
			state = domain.JobQueued
		}
		raw, err := json.Marshal(domain.Job{
			Envelope: envelope("job_" + strconv.Itoa(10000+i)),
			State:    state,
		})
		if err != nil {
			tb.Fatal(err)
		}
		if err := entities.Create(context.Background(), domain.KindJob, raw); err != nil {
			tb.Fatal(err)
		}
	}
	return entities
}

func BenchmarkOverview_1000HistoricalJobs(b *testing.B) {
	const (
		totalJobs     = 1000
		queuedJobs    = 7
		onlineSystems = 10
	)
	ctx := context.Background()
	base := seedOverviewBenchmarkEntities(b, totalJobs, queuedJobs, onlineSystems)

	b.Run("IndexedZCard", func(b *testing.B) {
		indexed := newIndexedMemEntities(base)
		indexed.failJobScan = true
		indexed.cardinalityResult = []int64{queuedJobs}
		svc := newOverviewTestService(b, indexed, 20)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			ov, err := svc.Overview(ctx)
			if err != nil {
				b.Fatal(err)
			}
			if ov.Systems != onlineSystems || ov.QueuedJobs != queuedJobs {
				b.Fatalf("unexpected overview %+v", ov)
			}
		}
		b.ReportMetric(float64(indexed.scanCalls[domain.KindSystem]+indexed.scanCalls[domain.KindJob])/float64(b.N), "scans/op")
		b.ReportMetric(float64(indexed.cardinalityCalls)/float64(b.N), "zcard/op")
	})

	b.Run("FallbackScan", func(b *testing.B) {
		svc := newOverviewTestService(b, base, 20)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			ov, err := svc.Overview(ctx)
			if err != nil {
				b.Fatal(err)
			}
			if ov.Systems != onlineSystems || ov.QueuedJobs != queuedJobs {
				b.Fatalf("unexpected overview %+v", ov)
			}
		}
	})
}

func strPtr(v string) *string { return &v }
func intPtr(v int) *int       { return &v }

func TestListEventsFilteringPaginationAndValidation(t *testing.T) {
	svc, entities := env(t) // PageLimit = 2
	ctx := context.Background()

	entities.put(t, domain.KindEvent, domain.Event{Envelope: envelope("evt_01"), Type: "system.heartbeat", Shard: 0, Data: map[string]any{}})
	entities.put(t, domain.KindEvent, domain.Event{Envelope: envelope("evt_02"), Type: "job.queued", Shard: 1, Data: map[string]any{"job_id": "job_A"}})
	entities.put(t, domain.KindEvent, domain.Event{Envelope: envelope("evt_03"), Type: "attempt.started", Shard: 1, Data: map[string]any{"job_id": "job_A"}})
	entities.put(t, domain.KindEvent, domain.Event{Envelope: envelope("evt_04"), Type: "job.queued", Shard: 2, Data: map[string]any{"job_id": "job_B"}})
	entities.put(t, domain.KindEvent, domain.Event{Envelope: envelope("evt_05"), Type: "job.queued", Shard: 1, Data: map[string]any{"job_id": "job_A"}})
	entities.put(t, domain.KindEvent, domain.Event{Envelope: envelope("evt_06"), Type: "job.queued", Shard: 1, Data: map[string]any{"job_id": "job_A"}})

	// Filter by type only; limit > PageLimit is clamped to PageLimit (2).
	p1, err := svc.ListEvents(ctx, nil, EventFilter{Type: strPtr("job.queued"), Limit: intPtr(10)})
	if err != nil {
		t.Fatalf("filter by type: %v", err)
	}
	if len(p1.Items) != 2 || p1.Items[0].Id != "evt_02" || p1.Items[1].Id != "evt_04" {
		t.Fatalf("p1 items = %+v; want [evt_02, evt_04]", p1.Items)
	}
	if p1.Next == nil || *p1.Next != "evt_04" {
		t.Fatalf("p1.Next = %v; want evt_04", p1.Next)
	}

	// Next page with type filter continues from evt_04.
	p2, err := svc.ListEvents(ctx, p1.Next, EventFilter{Type: strPtr("job.queued")})
	if err != nil {
		t.Fatalf("filter by type page 2: %v", err)
	}
	if len(p2.Items) != 2 || p2.Items[0].Id != "evt_05" || p2.Items[1].Id != "evt_06" || p2.Next != nil {
		t.Fatalf("p2 = %+v; want [evt_05, evt_06] with nil Next", p2)
	}

	// Filter by job_id only with limit=1 (mid-batch cutoff sets Next to evt_02).
	j1, err := svc.ListEvents(ctx, nil, EventFilter{JobID: strPtr("job_A"), Limit: intPtr(1)})
	if err != nil {
		t.Fatalf("filter by job_id: %v", err)
	}
	if len(j1.Items) != 1 || j1.Items[0].Id != "evt_02" || j1.Next == nil || *j1.Next != "evt_02" {
		t.Fatalf("j1 = %+v; want [evt_02] with Next=evt_02", j1)
	}

	// Combined type + job_id filter across non-matching batches.
	c1, err := svc.ListEvents(ctx, nil, EventFilter{Type: strPtr("job.queued"), JobID: strPtr("job_A")})
	if err != nil {
		t.Fatalf("combined filter: %v", err)
	}
	if len(c1.Items) != 2 || c1.Items[0].Id != "evt_02" || c1.Items[1].Id != "evt_05" {
		t.Fatalf("c1 items = %+v; want [evt_02, evt_05]", c1.Items)
	}
	if c1.Next == nil || *c1.Next != "evt_05" {
		t.Fatalf("c1.Next = %v; want evt_05", c1.Next)
	}
	c2, err := svc.ListEvents(ctx, c1.Next, EventFilter{Type: strPtr("job.queued"), JobID: strPtr("job_A")})
	if err != nil {
		t.Fatalf("combined filter page 2: %v", err)
	}
	if len(c2.Items) != 1 || c2.Items[0].Id != "evt_06" || c2.Next != nil {
		t.Fatalf("c2 = %+v; want [evt_06] with nil Next", c2)
	}

	// Unfiltered limit=1 respects limit and sets Next.
	u1, err := svc.ListEvents(ctx, nil, EventFilter{Limit: intPtr(1)})
	if err != nil {
		t.Fatalf("unfiltered limit=1: %v", err)
	}
	if len(u1.Items) != 1 || u1.Items[0].Id != "evt_01" || u1.Next == nil || *u1.Next != "evt_01" {
		t.Fatalf("u1 = %+v; want [evt_01] with Next=evt_01", u1)
	}

	// Invalid filters return ErrBadRequest.
	for _, bad := range []EventFilter{
		{Limit: intPtr(0)},
		{Limit: intPtr(-5)},
		{Type: strPtr("")},
		{JobID: strPtr("")},
	} {
		if _, err := svc.ListEvents(ctx, nil, bad); !errors.Is(err, ErrBadRequest) {
			t.Fatalf("ListEvents(%+v) err = %v; want ErrBadRequest", bad, err)
		}
		if err := svc.ValidateEventFilter(bad); !errors.Is(err, ErrBadRequest) {
			t.Fatalf("ValidateEventFilter(%+v) err = %v; want ErrBadRequest", bad, err)
		}
	}
}

func TestListEventsSparseFilterAdvancesWatermarkAcrossScanBudget(t *testing.T) {
	svc, entities := env(t) // PageLimit = 2, MaxFilteredEventScanBatches = 16 -> 32 events per request
	ctx := context.Background()

	// Seed 40 non-matching events followed by 1 matching event.
	for i := range 40 {
		id := "evt_" + strconv.Itoa(100+i)
		entities.put(t, domain.KindEvent, domain.Event{
			Envelope: envelope(id),
			Type:     "system.heartbeat",
			Shard:    0,
			Data:     map[string]any{"job_id": "job_other"},
		})
	}
	entities.put(t, domain.KindEvent, domain.Event{
		Envelope: envelope("evt_140"),
		Type:     "job.completed",
		Shard:    1,
		Data:     map[string]any{"job_id": "job_target"},
	})

	// First call hits scan batch budget and returns empty items with a non-empty watermark cursor.
	p1, err := svc.ListEvents(ctx, nil, EventFilter{Type: strPtr("job.completed"), JobID: strPtr("job_target")})
	if err != nil {
		t.Fatalf("sparse filter page 1: %v", err)
	}
	if len(p1.Items) != 0 {
		t.Fatalf("p1.Items = %+v; want empty on first bounded scan", p1.Items)
	}
	if p1.Next == nil || *p1.Next != "evt_131" {
		t.Fatalf("p1.Next = %v; want evt_131 watermark", p1.Next)
	}

	// Second call resumes from watermark and finds evt_140.
	p2, err := svc.ListEvents(ctx, p1.Next, EventFilter{Type: strPtr("job.completed"), JobID: strPtr("job_target")})
	if err != nil {
		t.Fatalf("sparse filter page 2: %v", err)
	}
	if len(p2.Items) != 1 || p2.Items[0].Id != "evt_140" || p2.Next != nil {
		t.Fatalf("p2 = %+v; want [evt_140] with nil Next", p2)
	}

	// Custom scan batch budget (3 batches * PageLimit 2 = 6 events) stops at evt_105.
	smallSvc, err := NewService(Config{
		PageLimit:                   2,
		MaxFilteredEventScanBatches: 3,
		TicketTTL:                   time.Minute,
		TicketTenant:                "telemetry",
		StreamPollInterval:          time.Millisecond,
		MutationIdempotencyTTL:      time.Minute,
		MaxBodyBytes:                1 << 20,
	}, Dependencies{
		Entities:    entities,
		Logs:        memLogs{},
		Ledger:      memLedger{},
		Tickets:     &memTickets{},
		Idempotency: &memIdem{},
		Clock:       fixedClock{},
	})
	if err != nil {
		t.Fatal(err)
	}
	smallPage, err := smallSvc.ListEvents(ctx, nil, EventFilter{Type: strPtr("job.completed"), JobID: strPtr("job_target")})
	if err != nil {
		t.Fatalf("small scan budget page 1: %v", err)
	}
	if len(smallPage.Items) != 0 || smallPage.Next == nil || *smallPage.Next != "evt_105" {
		t.Fatalf("smallPage = %+v; want empty items with Next=evt_105", smallPage)
	}
}

type failingLoadEntities struct {
	*memEntities
	failKind domain.EntityKind
	failErr  error
	loads    map[domain.EntityKind]int
}

func (f *failingLoadEntities) Load(ctx context.Context, kind domain.EntityKind, id string) (json.RawMessage, int64, error) {
	if f.loads != nil {
		f.loads[kind]++
	}
	if f.failErr != nil && kind == f.failKind {
		return nil, 0, f.failErr
	}
	return f.memEntities.Load(ctx, kind, id)
}

func TestAttemptReadsSurviveSystemPoolReassignmentAndDeletion(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name   string
		mutate func(t *testing.T, entities *memEntities)
	}{
		{
			name: "system moved to new pool",
			mutate: func(t *testing.T, entities *memEntities) {
				entities.put(t, domain.KindSystem, domain.System{
					Envelope: envelope("sys_1"),
					PoolID:   "pool_2",
					Status:   domain.SystemOnline,
				})
			},
		},
		{
			name: "system deleted",
			mutate: func(_ *testing.T, entities *memEntities) {
				delete(entities.items[domain.KindSystem], "sys_1")
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			entities := newMemEntities()
			seed(t, entities)
			tc.mutate(t, entities)

			logs := memLogs{
				"pool_1/runtime/att_1": runtimeAttemptFields(),
				"pool_1/att_1":         {"0": "line-0", "1": "line-1"},
			}
			svc, err := NewService(Config{
				PageLimit:                   10,
				MaxFilteredEventScanBatches: 16,
				TicketTTL:                   time.Minute,
				TicketTenant:                "telemetry",
				StreamPollInterval:          time.Millisecond,
				MutationIdempotencyTTL:      time.Minute,
				MaxBodyBytes:                1 << 20,
			}, Dependencies{
				Entities:    entities,
				Logs:        logs,
				Ledger:      memLedger{},
				Tickets:     &memTickets{},
				Idempotency: &memIdem{},
				Clock:       fixedClock{},
			})
			if err != nil {
				t.Fatal(err)
			}

			att, err := svc.GetAttempt(ctx, "att_1")
			if err != nil {
				t.Fatalf("GetAttempt err=%v", err)
			}
			if att.Id != "att_1" || att.JobId != "job_1" || att.SystemId != "sys_1" || att.State != "succeeded" {
				t.Fatalf("unexpected attempt=%+v", att)
			}

			logPage, err := svc.GetAttemptLogs(ctx, "att_1", nil)
			if err != nil {
				t.Fatalf("GetAttemptLogs err=%v", err)
			}
			if len(logPage.Items) != 2 || logPage.Items[0].Message != "line-0" || logPage.Items[1].Message != "line-1" {
				t.Fatalf("unexpected logs=%+v", logPage.Items)
			}
		})
	}
}

func TestAttemptReadsClassifyValkeyLoadErrorsAndRejectEmptyJobPool(t *testing.T) {
	connErr := errors.New("dial tcp 127.0.0.1:6379: connection refused")
	cases := []struct {
		name       string
		kind       domain.EntityKind
		err        error
		wantStatus int
		wantCode   string
	}{
		{"attempt not found", domain.KindAttempt, redisstore.ErrNotFound, http.StatusNotFound, "ERR_NOT_FOUND"},
		{"job not found", domain.KindJob, redisstore.ErrNotFound, http.StatusNotFound, "ERR_NOT_FOUND"},
		{"attempt bad input", domain.KindAttempt, redisstore.ErrBadInput, http.StatusBadRequest, "ERR_BAD_REQUEST"},
		{"job bad key", domain.KindJob, redisstore.ErrKey, http.StatusBadRequest, "ERR_BAD_REQUEST"},
		{"attempt timeout", domain.KindAttempt, context.DeadlineExceeded, http.StatusInternalServerError, "ERR_INTERNAL"},
		{"job timeout", domain.KindJob, context.DeadlineExceeded, http.StatusInternalServerError, "ERR_INTERNAL"},
		{"attempt conn error", domain.KindAttempt, connErr, http.StatusInternalServerError, "ERR_INTERNAL"},
		{"job conn error", domain.KindJob, connErr, http.StatusInternalServerError, "ERR_INTERNAL"},
		{"attempt canceled", domain.KindAttempt, context.Canceled, http.StatusInternalServerError, "ERR_INTERNAL"},
		{"job canceled", domain.KindJob, context.Canceled, http.StatusInternalServerError, "ERR_INTERNAL"},
	}

	paths := []string{
		"/v1/telemetry/attempts/att_1",
		"/v1/telemetry/attempts/att_1/logs",
	}

	for _, tc := range cases {
		for _, path := range paths {
			t.Run(tc.name+" "+path, func(t *testing.T) {
				base := newMemEntities()
				seed(t, base)
				entities := &failingLoadEntities{
					memEntities: base,
					failKind:    tc.kind,
					failErr:     tc.err,
				}
				logs := memLogs{
					"pool_1/runtime/att_1": runtimeAttemptFields(),
					"pool_1/att_1":         {"0": "line-0"},
				}
				svc, err := NewService(Config{
					PageLimit:                   10,
					MaxFilteredEventScanBatches: 16,
					TicketTTL:                   time.Minute,
					TicketTenant:                "telemetry",
					StreamPollInterval:          time.Millisecond,
					MutationIdempotencyTTL:      time.Minute,
					MaxBodyBytes:                1 << 20,
				}, Dependencies{
					Entities:    entities,
					Logs:        logs,
					Ledger:      memLedger{},
					Tickets:     &memTickets{},
					Idempotency: &memIdem{},
					Clock:       fixedClock{},
				})
				if err != nil {
					t.Fatal(err)
				}
				h := authedHandler(t, svc)
				rec := get(t, h, path)
				if rec.Code != tc.wantStatus || !strings.Contains(rec.Body.String(), tc.wantCode) {
					t.Fatalf("GET %s status=%d body=%s, want %d %s", path, rec.Code, rec.Body.String(), tc.wantStatus, tc.wantCode)
				}
				if tc.wantStatus == http.StatusInternalServerError && strings.Contains(rec.Body.String(), "connection refused") {
					t.Fatalf("internal error detail leaked: %s", rec.Body.String())
				}
			})
		}
	}

	t.Run("empty job pool rejected without querying Valkey", func(t *testing.T) {
		entities := newMemEntities()
		seed(t, entities)
		entities.put(t, domain.KindJob, domain.Job{
			Envelope: envelope("job_1"),
			PoolID:   "",
			State:    domain.JobRunning,
		})
		counts := &fakeRedisCounts{}
		logs, ledger, err := NewRedisReadModel(fakeSlots{counts: counts})
		if err != nil {
			t.Fatal(err)
		}
		svc, err := NewService(Config{
			PageLimit:                   10,
			MaxFilteredEventScanBatches: 16,
			TicketTTL:                   time.Minute,
			TicketTenant:                "telemetry",
			StreamPollInterval:          time.Millisecond,
			MutationIdempotencyTTL:      time.Minute,
			MaxBodyBytes:                1 << 20,
		}, Dependencies{
			Entities:    entities,
			Logs:        logs,
			Ledger:      ledger,
			Tickets:     &memTickets{},
			Idempotency: &memIdem{},
			Clock:       fixedClock{},
		})
		if err != nil {
			t.Fatal(err)
		}
		h := authedHandler(t, svc)
		for _, path := range paths {
			rec := get(t, h, path)
			if rec.Code != http.StatusInternalServerError || !strings.Contains(rec.Body.String(), "ERR_INTERNAL") {
				t.Fatalf("GET %s status=%d body=%s, want 500 ERR_INTERNAL", path, rec.Code, rec.Body.String())
			}
		}
		if counts.total() != 0 {
			t.Fatalf("expected zero Valkey queries when job.PoolID is empty, got %+v", counts)
		}
	})
}
