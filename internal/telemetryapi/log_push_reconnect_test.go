package telemetryapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/authz"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/telemetry"
)

type scriptedLogPushSub struct {
	ch     chan redisstore.PushMessage
	errCh  chan error
	closed atomic.Bool
}

func newScriptedLogPushSub() *scriptedLogPushSub {
	return &scriptedLogPushSub{
		ch:    make(chan redisstore.PushMessage, 8),
		errCh: make(chan error, 1),
	}
}

func (s *scriptedLogPushSub) Channel() <-chan redisstore.PushMessage { return s.ch }
func (s *scriptedLogPushSub) Err() <-chan error                      { return s.errCh }
func (s *scriptedLogPushSub) Close() error {
	if s.closed.CompareAndSwap(false, true) {
		close(s.ch)
	}
	return nil
}

type scriptedLogPushSubscriber struct {
	mu         sync.Mutex
	attempts   int
	firstSub   *scriptedLogPushSub
	renewedSub *scriptedLogPushSub
	outageHit  chan struct{}
	allowRenew chan struct{}
	renewReady chan struct{}
}

func (p *scriptedLogPushSubscriber) Subscribe(ctx context.Context, _ ...string) (redisstore.PushSubscription, error) {
	p.mu.Lock()
	p.attempts++
	attempt := p.attempts
	p.mu.Unlock()

	switch attempt {
	case 1:
		return p.firstSub, nil
	case 2:
		close(p.outageHit)
		select {
		case <-p.allowRenew:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		return nil, errors.New("simulated valkey pubsub outage")
	default:
		close(p.renewReady)
		return p.renewedSub, nil
	}
}

func TestStreamAttemptLogsAutoReconnectsAfterPubSubDisconnect(t *testing.T) {
	t.Parallel()

	entities := newSyncMemEntities()
	now := time.UnixMilli(1700000000000).UTC()
	env := domain.Envelope{SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now}
	sysEnv, jobEnv, attEnv := env, env, env
	sysEnv.ID, jobEnv.ID, attEnv.ID = "sys_1", "job_1", "att_reconn"
	sysRaw, _ := json.Marshal(domain.System{Envelope: sysEnv, PoolID: "pool_1", Status: domain.SystemOnline})
	jobRaw, _ := json.Marshal(domain.Job{Envelope: jobEnv, PoolID: "pool_1", State: domain.JobRunning})
	attRaw, _ := json.Marshal(domain.Attempt{Envelope: attEnv, JobID: "job_1", SystemID: "sys_1", State: domain.AttemptRunning})
	_ = entities.Create(context.Background(), domain.KindSystem, sysRaw)
	_ = entities.Create(context.Background(), domain.KindJob, jobRaw)
	_ = entities.Create(context.Background(), domain.KindAttempt, attRaw)

	logs := &syncMemLogs{
		records: []telemetryhttp.LogRecord{{Offset: 0, Message: "line-0"}},
	}
	push := &scriptedLogPushSubscriber{
		firstSub:   newScriptedLogPushSub(),
		renewedSub: newScriptedLogPushSub(),
		outageHit:  make(chan struct{}),
		allowRenew: make(chan struct{}),
		renewReady: make(chan struct{}),
	}

	// Long 10s StreamPollInterval proves disconnect catch-up, post-resubscribe
	// catch-up, and post-reconnect live wakeups are all push/reconnect driven.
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

	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL+"/v1/telemetry/attempts/att_reconn/logs/stream", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer ok")
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()

	reader := telemetry.NewSSEReader(resp.Body)

	// 0. Initial catch-up record.
	ev0, err := reader.Next()
	if err != nil || ev0.ID != "0" || !strings.Contains(string(ev0.Data), `"line-0"`) {
		t.Fatalf("ev0 = %+v err=%v, want offset 0", ev0, err)
	}

	// 1. Live push on initial subscription.
	logs.append(telemetryhttp.LogRecord{Offset: 1, Message: "line-1"})
	sig1, _ := redisstore.EncodeAttemptLogPushSignal(redisstore.AttemptLogPushSignal{Type: "logs", AttemptID: "att_reconn", MaxOffset: 1})
	push.firstSub.ch <- redisstore.PushMessage{Payload: sig1}
	ev1, err := reader.Next()
	if err != nil || ev1.ID != "1" || !strings.Contains(string(ev1.Data), `"line-1"`) {
		t.Fatalf("ev1 = %+v err=%v, want offset 1", ev1, err)
	}

	// 2. Append offset 2 and simulate Pub/Sub disconnect; stream must drain immediately on disconnect.
	logs.append(telemetryhttp.LogRecord{Offset: 2, Message: "line-2-disconnect"})
	push.firstSub.errCh <- errors.New("simulated valkey disconnect")
	ev2, err := reader.Next()
	if err != nil || ev2.ID != "2" || !strings.Contains(string(ev2.Data), `"line-2-disconnect"`) {
		t.Fatalf("ev2 = %+v err=%v, want offset 2 drained after disconnect", ev2, err)
	}

	// 3. Wait for reconnect outage attempt, append offset 3 during outage, then allow resubscription.
	select {
	case <-push.outageHit:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for reconnect outage attempt")
	}
	logs.append(telemetryhttp.LogRecord{Offset: 3, Message: "line-3-resubscribe"})
	close(push.allowRenew)
	select {
	case <-push.renewReady:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for renewed log push subscription")
	}

	ev3, err := reader.Next()
	if err != nil || ev3.ID != "3" || !strings.Contains(string(ev3.Data), `"line-3-resubscribe"`) {
		t.Fatalf("ev3 = %+v err=%v, want offset 3 drained after resubscription", ev3, err)
	}

	// 4. Verify live push wakeups resume in sub-second time on the renewed subscription.
	start := time.Now()
	logs.append(telemetryhttp.LogRecord{Offset: 4, Message: "line-4-live-after-reconnect"})
	sig4, _ := redisstore.EncodeAttemptLogPushSignal(redisstore.AttemptLogPushSignal{Type: "logs", AttemptID: "att_reconn", MaxOffset: 4})
	push.renewedSub.ch <- redisstore.PushMessage{Payload: sig4}
	ev4, err := reader.Next()
	if err != nil || ev4.ID != "4" || !strings.Contains(string(ev4.Data), `"line-4-live-after-reconnect"`) {
		t.Fatalf("ev4 = %+v err=%v, want offset 4 via live push", ev4, err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("post-reconnect live push took %s, want sub-second", elapsed)
	}

	// 5. Terminal signal closes the stream cleanly.
	termSig, _ := redisstore.EncodeAttemptLogPushSignal(redisstore.AttemptLogPushSignal{
		Type:      "terminal",
		AttemptID: "att_reconn",
		State:     string(domain.AttemptSucceeded),
	})
	push.renewedSub.ch <- redisstore.PushMessage{Payload: termSig}
	evTerm, err := reader.Next()
	if err != nil || evTerm.Event != "terminal" {
		t.Fatalf("evTerm = %+v err=%v, want terminal event", evTerm, err)
	}
}
