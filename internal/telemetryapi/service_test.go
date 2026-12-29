package telemetryapi

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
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
