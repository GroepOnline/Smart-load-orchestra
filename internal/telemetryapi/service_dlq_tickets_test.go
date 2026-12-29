package telemetryapi

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
)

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
