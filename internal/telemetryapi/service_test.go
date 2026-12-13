package telemetryapi

import (
	"context"
	"encoding/json"
	"errors"
	"sort"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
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
	return nil, 0, errors.New("missing")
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
	sort.Strings(ids)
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

type memLedger map[string]map[string]string

func (l memLedger) Settled(ctx context.Context, budgetID string) (map[string]string, error) {
	return l[budgetID], nil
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

type memIdem struct {
	done map[string]redisstore.IdempotencyRecord
}

func (m *memIdem) Begin(ctx context.Context, tenantID, scopedKey, reqHash, resourceID, poolID string, ttl time.Duration) (redisstore.IdempotencyRecord, error) {
	if m.done == nil {
		m.done = map[string]redisstore.IdempotencyRecord{}
	}
	if rec, ok := m.done[scopedKey]; ok {
		return rec, nil
	}
	return redisstore.IdempotencyRecord{Outcome: redisstore.IdemStarted}, nil
}
func (m *memIdem) Commit(ctx context.Context, tenantID, scopedKey, reqHash string, status int, etag string, body []byte, ttl time.Duration) error {
	if m.done == nil {
		m.done = map[string]redisstore.IdempotencyRecord{}
	}
	m.done[scopedKey] = redisstore.IdempotencyRecord{Outcome: redisstore.IdemReplay, StatusCode: status, Body: append([]byte(nil), body...)}
	return nil
}

func (m *memIdem) Abort(ctx context.Context, tenantID, scopedKey, reqHash string) error { return nil }

func env(t *testing.T) (*Service, *memEntities) {
	t.Helper()
	entities := newMemEntities()
	svc, err := NewService(Config{PageLimit: 2, TicketTTL: time.Minute, TicketTenant: "telemetry", StreamPollInterval: time.Millisecond, MutationIdempotencyTTL: time.Minute, MaxBodyBytes: 1 << 20}, Dependencies{Entities: entities, Logs: memLogs{}, Ledger: memLedger{}, Tickets: &memTickets{}, Idempotency: &memIdem{}, Clock: fixedClock{}})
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
	entities.put(t, domain.KindJob, domain.Job{Envelope: envelope("job_1"), State: domain.JobQueued})
	entities.put(t, domain.KindAttempt, domain.Attempt{Envelope: envelope("att_1"), JobID: "job_1", SystemID: "sys_1"})
	entities.put(t, domain.KindBudget, domain.Budget{Envelope: envelope("bud_1")})
}

func TestServiceReadModels(t *testing.T) {
	svc, entities := env(t)
	seed(t, entities)
	ctx := context.Background()
	events, err := svc.ListEvents(ctx, nil)
	if err != nil || len(events.Items) != 2 || events.Next == nil {
		t.Fatalf("events %#v %v", events, err)
	}
	rest, err := svc.ListEvents(ctx, events.Next)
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
	svc, err := NewService(Config{PageLimit: 2, TicketTTL: time.Minute, TicketTenant: "telemetry", StreamPollInterval: time.Millisecond, MutationIdempotencyTTL: time.Minute, MaxBodyBytes: 1 << 20}, Dependencies{Entities: entities, Logs: logs, Ledger: memLedger{}, Tickets: &memTickets{}, Idempotency: &memIdem{}, Clock: fixedClock{}})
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
	svc, err := NewService(Config{PageLimit: 2, TicketTTL: time.Minute, TicketTenant: "telemetry", StreamPollInterval: time.Millisecond, MutationIdempotencyTTL: time.Minute, MaxBodyBytes: 1 << 20}, Dependencies{Entities: entities, Logs: logs, Ledger: memLedger{}, Tickets: &memTickets{}, Idempotency: &memIdem{}, Clock: fixedClock{}})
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
	svc, err := NewService(Config{PageLimit: 1, TicketTTL: time.Minute, TicketTenant: "telemetry", StreamPollInterval: time.Millisecond, MutationIdempotencyTTL: time.Minute, MaxBodyBytes: 1 << 20}, Dependencies{Entities: entities, Logs: memLogs{}, Ledger: memLedger{"bud_1": {"att_1": "4"}}, Tickets: &memTickets{}, Idempotency: &memIdem{}, Clock: fixedClock{}})
	if err != nil {
		t.Fatal(err)
	}
	seed(t, entities)
	ledger, err := svc.ListLedger(context.Background(), nil)
	if err != nil || len(ledger.Items) != 1 || ledger.Items[0].Units != 4 || ledger.Items[0].ItemId != "att_1" {
		t.Fatalf("ledger %#v %v", ledger, err)
	}
}

type fakeSlots struct{ values map[string]map[string]string }

func (f fakeSlots) Run(ctx context.Context, script *redisstore.Script, keys []string, args []any, pin redisstore.Pin) (any, error) {
	return nil, errors.New("unused")
}

func (f fakeSlots) RangeByScore(ctx context.Context, key string, maxScore int64, limit int) ([]string, error) {
	return nil, nil
}

func (f fakeSlots) Cmdable(ctx context.Context, key string) (redis.Cmdable, error) {
	return fakeCmdable{values: f.values}, nil
}

type fakeCmdable struct {
	redis.Cmdable
	values map[string]map[string]string
}

func (f fakeCmdable) HGetAll(ctx context.Context, key string) *redis.MapStringStringCmd {
	return redis.NewMapStringStringResult(f.values[key], nil)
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
	cfg := Config{PageLimit: 1, TicketTTL: time.Minute, TicketTenant: "telemetry", StreamPollInterval: time.Millisecond, MutationIdempotencyTTL: time.Minute, MaxBodyBytes: 1 << 20}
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
	svc, err := NewService(Config{PageLimit: 1, TicketTTL: time.Minute, TicketTenant: "telemetry", StreamPollInterval: time.Millisecond, MutationIdempotencyTTL: time.Minute, MaxBodyBytes: 1 << 20}, Dependencies{Entities: entities, Logs: memLogs{}, Ledger: memLedger{}, Tickets: tickets, Idempotency: &memIdem{}, Clock: fixedClock{}})
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.ConsumeTicket(context.Background(), "old"); !errors.Is(err, ErrBadRequest) {
		t.Fatalf("expired=%v", err)
	}
}

type okReplayer struct {
	called int
	lastID string
}

func (r *okReplayer) Replay(ctx context.Context, id string) webhook.Result {
	r.called++
	r.lastID = id
	return webhook.Result{DeliveryID: id, OK: true, StatusCode: 204}
}

func TestReplayDeadLetterIdempotentAndAudit(t *testing.T) {
	svc, entities := env(t)
	replayer := &okReplayer{}
	svc.deps.Replayer = replayer
	if _, _, err := svc.ReplayDeadLetter(context.Background(), "", "evt_9", "replay-key", []byte(`{"event_id":"evt_9"}`)); !errors.Is(err, ErrBadRequest) {
		t.Fatalf("empty subID err=%v; want ErrBadRequest", err)
	}
	status, body, err := svc.ReplayDeadLetter(context.Background(), "sub_1", "evt_9", "replay-key", []byte(`{"event_id":"evt_9"}`))
	if err != nil || status != 202 || len(body) == 0 || replayer.called != 1 {
		t.Fatalf("replay status=%d body=%s err=%v calls=%d", status, body, err, replayer.called)
	}
	if replayer.lastID != webhook.DeliveryID("sub_1", "evt_9") {
		t.Fatalf("replayer id = %q; want %q", replayer.lastID, webhook.DeliveryID("sub_1", "evt_9"))
	}
	status2, body2, err := svc.ReplayDeadLetter(context.Background(), "sub_1", "evt_9", "replay-key", []byte(`{"event_id":"evt_9"}`))
	if err != nil || status2 != 202 || string(body2) != string(body) || replayer.called != 1 {
		t.Fatalf("replay again status=%d err=%v calls=%d", status2, err, replayer.called)
	}
	raw, _, err := entities.Load(context.Background(), domain.KindEvent, "evt_9_replay")
	if err != nil || len(raw) == 0 {
		t.Fatalf("audit missing raw=%s err=%v", raw, err)
	}
}

func TestTelemetryConfigValidationBranches(t *testing.T) {
	valid := Config{PageLimit: 1, TicketTTL: time.Millisecond, TicketTenant: "x", StreamPollInterval: time.Millisecond, MutationIdempotencyTTL: time.Minute, MaxBodyBytes: 1 << 20}
	if err := valid.validate(); err != nil {
		t.Fatal(err)
	}
	for _, mutate := range []func(*Config){func(c *Config) { c.PageLimit = 0 }, func(c *Config) { c.TicketTTL = 0 }, func(c *Config) { c.TicketTenant = "" }, func(c *Config) { c.StreamPollInterval = 0 }} {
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
	svc, err := NewService(Config{PageLimit: 2, TicketTTL: time.Minute, TicketTenant: "telemetry", StreamPollInterval: time.Millisecond, MutationIdempotencyTTL: time.Minute, MaxBodyBytes: 1 << 20}, Dependencies{Entities: entities, Logs: logs, Ledger: memLedger{}, Tickets: &memTickets{}, Idempotency: &memIdem{}, Clock: fixedClock{}})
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
