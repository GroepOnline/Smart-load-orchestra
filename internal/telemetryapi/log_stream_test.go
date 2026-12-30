package telemetryapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/authz"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/telemetry"
)

type syncMemLogs struct {
	mu            sync.Mutex
	records       []telemetryhttp.LogRecord
	runtimeFields map[string]string
	failOnCall    int
	pageCalls     int
	pageErr       error
}

func (m *syncMemLogs) append(recs ...telemetryhttp.LogRecord) {
	m.mu.Lock()
	m.records = append(m.records, recs...)
	m.mu.Unlock()
}

func (m *syncMemLogs) AttemptLogs(_ context.Context, _, _ string) (map[string]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[string]string, len(m.records))
	for _, rec := range m.records {
		out[strconv.Itoa(rec.Offset)] = rec.Message
	}
	return out, nil
}

func (m *syncMemLogs) AttemptLogsPage(_ context.Context, _, _ string, after int64, limit int) ([]telemetryhttp.LogRecord, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.pageCalls++
	if m.failOnCall > 0 && m.pageCalls == m.failOnCall && m.pageErr != nil {
		return nil, false, m.pageErr
	}
	out := make([]telemetryhttp.LogRecord, 0, limit)
	for _, rec := range m.records {
		if int64(rec.Offset) <= after {
			continue
		}
		if len(out) == limit {
			return out, true, nil
		}
		out = append(out, rec)
	}
	return out, false, nil
}

func (m *syncMemLogs) AttemptRuntime(_ context.Context, _, _ string) (map[string]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.runtimeFields) == 0 {
		return map[string]string{}, nil
	}
	return maps.Clone(m.runtimeFields), nil
}

func TestStreamAttemptLogsPushResumeAndTerminal(t *testing.T) {
	t.Parallel()

	entities := newSyncMemEntities()
	now := time.UnixMilli(1700000000000).UTC()
	env := domain.Envelope{SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now}
	sysEnv, jobEnv, attEnv := env, env, env
	sysEnv.ID, jobEnv.ID, attEnv.ID = "sys_1", "job_1", "att_1"
	sysRaw, _ := json.Marshal(domain.System{Envelope: sysEnv, PoolID: "pool_1", Status: domain.SystemOnline})
	jobRaw, _ := json.Marshal(domain.Job{Envelope: jobEnv, PoolID: "pool_1", State: domain.JobRunning})
	attRaw, _ := json.Marshal(domain.Attempt{Envelope: attEnv, JobID: "job_1", SystemID: "sys_1", State: domain.AttemptRunning})
	_ = entities.Create(context.Background(), domain.KindSystem, sysRaw)
	_ = entities.Create(context.Background(), domain.KindJob, jobRaw)
	_ = entities.Create(context.Background(), domain.KindAttempt, attRaw)

	logs := &syncMemLogs{
		records: []telemetryhttp.LogRecord{
			{Offset: 0, Message: "line-0"},
			{Offset: 1, Message: "line-1"},
		},
	}
	push := redisstore.NewMemoryPushFabric(16)
	logCh, err := redisstore.PoolAttemptLogChannel("pool_1", "att_1")
	if err != nil {
		t.Fatal(err)
	}

	svc, err := NewService(Config{
		PageLimit:                   10,
		MaxFilteredEventScanBatches: 16,
		TicketTTL:                   time.Minute,
		TicketTenant:                "telemetry",
		StreamPollInterval:          10 * time.Second,
		MutationIdempotencyTTL:      time.Minute,
		MaxBodyBytes:                1 << 20,
	}, Dependencies{
		Entities:    entities,
		Logs:        logs,
		Ledger:      memLedger{},
		Tickets:     &syncMemTickets{},
		Idempotency: &memIdem{},
		Clock:       fixedClock{},
		Push:        push,
	})
	if err != nil {
		t.Fatal(err)
	}

	authenticator := auth.AuthenticatorFunc(func(_ context.Context, _ *http.Request, _ string) (*auth.Principal, error) {
		return &auth.Principal{Subject: "op_1", Method: auth.MethodIntrospection, Scopes: []string{"telemetry:read"}}, nil
	})
	handler, err := NewHandler(svc, authenticator, telemetry.Config{ShardCount: 1, SubscriberQueueSize: 4}, authz.ScopePolicy{
		Read:    []string{"telemetry:read"},
		Write:   []string{"telemetry:write"},
		Approve: []string{"telemetry:approve"},
	})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(handler)
	defer srv.Close()

	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL+"/v1/telemetry/attempts/att_1/logs/stream", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer ok")
	req.Header.Set("Last-Event-ID", "0")

	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("Content-Type = %q, want text/event-stream", ct)
	}

	reader := telemetry.NewSSEReader(resp.Body)

	// Initial catch-up after Last-Event-ID=0 yields offset 1.
	ev1, err := reader.Next()
	if err != nil {
		t.Fatalf("read catch-up event: %v", err)
	}
	if ev1.ID != "1" || ev1.Event != "log" || !strings.Contains(string(ev1.Data), `"line-1"`) {
		t.Fatalf("unexpected ev1: %+v", ev1)
	}

	// Wait until stream handler has subscribed to the attempt log channel.
	deadline := time.Now().Add(2 * time.Second)
	for push.ActiveSubscriptions() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}

	// Append offset 2 and publish live notification.
	logs.append(telemetryhttp.LogRecord{Offset: 2, Message: "line-2"})
	sig, _ := redisstore.EncodeAttemptLogPushSignal(redisstore.AttemptLogPushSignal{
		Type:      "logs",
		AttemptID: "att_1",
		MaxOffset: 2,
	})
	if err := push.Publish(context.Background(), logCh, sig); err != nil {
		t.Fatal(err)
	}

	ev2, err := reader.Next()
	if err != nil {
		t.Fatalf("read live pushed event: %v", err)
	}
	if ev2.ID != "2" || ev2.Event != "log" || !strings.Contains(string(ev2.Data), `"line-2"`) {
		t.Fatalf("unexpected ev2: %+v", ev2)
	}

	// Mark attempt succeeded and publish terminal signal.
	attDone := domain.Attempt{Envelope: attEnv, JobID: "job_1", SystemID: "sys_1", State: domain.AttemptSucceeded}
	entities.put(t, domain.KindAttempt, attDone)
	termSig, _ := redisstore.EncodeAttemptLogPushSignal(redisstore.AttemptLogPushSignal{
		Type:      "terminal",
		AttemptID: "att_1",
		State:     string(domain.AttemptSucceeded),
	})
	if err := push.Publish(context.Background(), logCh, termSig); err != nil {
		t.Fatal(err)
	}

	evTerm, err := reader.Next()
	if err != nil {
		t.Fatalf("read terminal event: %v", err)
	}
	if evTerm.Event != "terminal" || !strings.Contains(string(evTerm.Data), `"succeeded"`) {
		t.Fatalf("unexpected terminal event: %+v", evTerm)
	}
}

func TestStreamAttemptLogsTerminalFinalDrainErrorOmitsTerminalUntilReconnect(t *testing.T) {
	t.Parallel()

	entities := newSyncMemEntities()
	now := time.UnixMilli(1700000000000).UTC()
	env := domain.Envelope{SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now}
	sysEnv, jobEnv, attEnv := env, env, env
	sysEnv.ID, jobEnv.ID, attEnv.ID = "sys_1", "job_1", "att_term_err"
	sysRaw, _ := json.Marshal(domain.System{Envelope: sysEnv, PoolID: "pool_1", Status: domain.SystemOnline})
	jobRaw, _ := json.Marshal(domain.Job{Envelope: jobEnv, PoolID: "pool_1", State: domain.JobSucceeded})
	attRaw, _ := json.Marshal(domain.Attempt{Envelope: attEnv, JobID: "job_1", SystemID: "sys_1", State: domain.AttemptSucceeded})
	_ = entities.Create(context.Background(), domain.KindSystem, sysRaw)
	_ = entities.Create(context.Background(), domain.KindJob, jobRaw)
	_ = entities.Create(context.Background(), domain.KindAttempt, attRaw)

	// Call 1 (initial drainPages) succeeds with record 0; call 2 (final drainPages
	// inside finishIfTerminal) fails transiently; call 3 (after reconnect) succeeds
	// and delivers record 1 followed by terminal.
	logs := &syncMemLogs{
		records:       []telemetryhttp.LogRecord{{Offset: 0, Message: "line-0"}},
		runtimeFields: map[string]string{"state": string(domain.AttemptSucceeded)},
		failOnCall:    2,
		pageErr:       errors.New("transient valkey read error"),
	}

	svc, err := NewService(Config{
		PageLimit:                   10,
		MaxFilteredEventScanBatches: 16,
		TicketTTL:                   time.Minute,
		TicketTenant:                "telemetry",
		StreamPollInterval:          10 * time.Second,
		MutationIdempotencyTTL:      time.Minute,
		MaxBodyBytes:                1 << 20,
	}, Dependencies{
		Entities:    entities,
		Logs:        logs,
		Ledger:      memLedger{},
		Tickets:     &syncMemTickets{},
		Idempotency: &memIdem{},
		Clock:       fixedClock{},
	})
	if err != nil {
		t.Fatal(err)
	}

	authenticator := auth.AuthenticatorFunc(func(_ context.Context, _ *http.Request, _ string) (*auth.Principal, error) {
		return &auth.Principal{Subject: "op_1", Method: auth.MethodIntrospection, Scopes: []string{"telemetry:read"}}, nil
	})
	handler, err := NewHandler(svc, authenticator, telemetry.Config{ShardCount: 1, SubscriberQueueSize: 4}, authz.ScopePolicy{
		Read:    []string{"telemetry:read"},
		Write:   []string{"telemetry:write"},
		Approve: []string{"telemetry:approve"},
	})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(handler)
	defer srv.Close()

	// Connection 1: initial drain delivers offset 0, final drain in finishIfTerminal
	// errors -> stream emits read-failure comment and terminates WITHOUT terminal event.
	req1, err := http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL+"/v1/telemetry/attempts/att_term_err/logs/stream", nil)
	if err != nil {
		t.Fatal(err)
	}
	req1.Header.Set("Authorization", "Bearer ok")
	resp1, err := srv.Client().Do(req1)
	if err != nil {
		t.Fatal(err)
	}
	raw1, err := io.ReadAll(resp1.Body)
	_ = resp1.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	body1 := string(raw1)
	if !strings.Contains(body1, `"line-0"`) {
		t.Fatalf("conn1 missing initial log record: %q", body1)
	}
	if !strings.Contains(body1, ": log read failed") {
		t.Fatalf("conn1 missing read-failure comment: %q", body1)
	}
	if strings.Contains(body1, "event: terminal") {
		t.Fatalf("conn1 must NOT emit terminal event after failed final drain: %q", body1)
	}

	// Storage recovers with remaining unread record offset 1; client reconnects
	// with Last-Event-ID: 0 and receives remaining record + terminal event.
	logs.append(telemetryhttp.LogRecord{Offset: 1, Message: "line-1"})
	req2, err := http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL+"/v1/telemetry/attempts/att_term_err/logs/stream", nil)
	if err != nil {
		t.Fatal(err)
	}
	req2.Header.Set("Authorization", "Bearer ok")
	req2.Header.Set("Last-Event-ID", "0")
	resp2, err := srv.Client().Do(req2)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp2.Body.Close() }()

	reader := telemetry.NewSSEReader(resp2.Body)
	ev1, err := reader.Next()
	if err != nil {
		t.Fatalf("conn2 read remaining log: %v", err)
	}
	if ev1.ID != "1" || ev1.Event != "log" || !strings.Contains(string(ev1.Data), `"line-1"`) {
		t.Fatalf("conn2 unexpected ev1: %+v", ev1)
	}
	evTerm, err := reader.Next()
	if err != nil {
		t.Fatalf("conn2 read terminal event: %v", err)
	}
	if evTerm.Event != "terminal" || !strings.Contains(string(evTerm.Data), `"succeeded"`) {
		t.Fatalf("conn2 unexpected terminal event: %+v", evTerm)
	}
}
