package webhook

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type fakeEntityStore struct {
	items map[domain.EntityKind][]json.RawMessage
	err   error
}

func (s *fakeEntityStore) Load(context.Context, domain.EntityKind, string) (json.RawMessage, int64, error) {
	return nil, 0, errors.New("not implemented")
}

func (s *fakeEntityStore) LoadWithLifecycle(context.Context, domain.EntityKind, string) (json.RawMessage, int64, string, error) {
	return nil, 0, "", errors.New("not implemented")
}

func (s *fakeEntityStore) LoadLifecycle(context.Context, domain.EntityKind, string) (string, error) {
	return "", errors.New("not implemented")
}

func (s *fakeEntityStore) Create(context.Context, domain.EntityKind, json.RawMessage) error {
	return errors.New("not implemented")
}

func (s *fakeEntityStore) Save(context.Context, domain.EntityKind, json.RawMessage, int64) (int64, error) {
	return 0, errors.New("not implemented")
}

func (s *fakeEntityStore) Remove(context.Context, domain.EntityKind, string, int64) error {
	return errors.New("not implemented")
}

func (s *fakeEntityStore) Scan(_ context.Context, kind domain.EntityKind, cursor string, limit int) ([]json.RawMessage, string, error) {
	if s.err != nil {
		return nil, "", s.err
	}
	all := s.items[kind]
	start := 0
	if cursor != "" {
		parsed, err := strconv.Atoi(cursor)
		if err != nil {
			return nil, "", err
		}
		start = parsed
	}
	if start >= len(all) {
		return nil, "", nil
	}
	end := start + limit
	next := ""
	if end < len(all) {
		next = strconv.Itoa(end)
	} else {
		end = len(all)
	}
	return all[start:end], next, nil
}

func mustMarshalRaw(t *testing.T, v any) json.RawMessage {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal fixture: %v", err)
	}
	return b
}

func TestNewStatusSnapshotPublisherValidation(t *testing.T) {
	store := &fakeEntityStore{}
	disp := &SubscriptionDispatcher{}

	cases := []struct {
		name      string
		cfg       StatusSnapshotPublisherConfig
		entities  domain.EntityStore
		deliverer SnapshotDeliverer
	}{
		{
			name:      "empty scope_key",
			cfg:       StatusSnapshotPublisherConfig{ScanPageSize: 10, MaxAttempts: 1},
			entities:  store,
			deliverer: disp,
		},
		{
			name:      "non-positive scan page size",
			cfg:       StatusSnapshotPublisherConfig{ScopeKey: "prod", ScanPageSize: 0, MaxAttempts: 1},
			entities:  store,
			deliverer: disp,
		},
		{
			name:      "non-positive max attempts",
			cfg:       StatusSnapshotPublisherConfig{ScopeKey: "prod", ScanPageSize: 10, MaxAttempts: 0},
			entities:  store,
			deliverer: disp,
		},
		{
			name:      "negative freshness seconds",
			cfg:       StatusSnapshotPublisherConfig{ScopeKey: "prod", ScanPageSize: 10, MaxAttempts: 1, FreshnessSeconds: -5},
			entities:  store,
			deliverer: disp,
		},
		{
			name:      "nil entity store",
			cfg:       StatusSnapshotPublisherConfig{ScopeKey: "prod", ScanPageSize: 10, MaxAttempts: 1},
			entities:  nil,
			deliverer: disp,
		},
		{
			name:      "nil deliverer",
			cfg:       StatusSnapshotPublisherConfig{ScopeKey: "prod", ScanPageSize: 10, MaxAttempts: 1},
			entities:  store,
			deliverer: nil,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := NewStatusSnapshotPublisher(tc.cfg, tc.entities, tc.deliverer); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
		})
	}
}

func TestStatusSnapshotPublisherPublishesSignedSnapshot(t *testing.T) {
	fixedNow := time.Date(2026, 12, 22, 18, 0, 0, 0, time.UTC)

	var receivedHeaders http.Header
	var receivedBody []byte
	var hitCount int
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hitCount++
		receivedHeaders = r.Header.Clone()
		var err error
		receivedBody, err = io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read body: %v", err)
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()

	slots := &fakeSlotProvider{hashes: make(map[string]map[string]string)}
	dispatcher, err := NewSubscriptionDispatcherWithClient(
		srv.Client(),
		testSecrets,
		slots,
		testDLQWritePin,
		func() time.Time { return fixedNow },
	)
	if err != nil {
		t.Fatalf("new dispatcher: %v", err)
	}

	store := &fakeEntityStore{
		items: map[domain.EntityKind][]json.RawMessage{
			domain.KindSystem: {
				mustMarshalRaw(t, domain.System{
					Envelope:       domain.Envelope{ID: "sys_b"},
					PoolID:         "polp_main",
					Status:         domain.SystemDraining,
					Labels:         []string{"linux", "arm64"},
					MaxConcurrency: 2,
				}),
				mustMarshalRaw(t, domain.System{
					Envelope:       domain.Envelope{ID: "sys_a"},
					PoolID:         "polp_main",
					Status:         domain.SystemOnline,
					Labels:         []string{"linux", "amd64"},
					MaxConcurrency: 4,
				}),
			},
			domain.KindPool: {
				mustMarshalRaw(t, domain.Pool{
					Envelope: domain.Envelope{ID: "polp_main"},
					Name:     "main-pool",
				}),
			},
			domain.KindJob: {
				mustMarshalRaw(t, domain.Job{Envelope: domain.Envelope{ID: "job_1"}, State: domain.JobQueued}),
				mustMarshalRaw(t, domain.Job{Envelope: domain.Envelope{ID: "job_2"}, State: domain.JobRunning}),
				mustMarshalRaw(t, domain.Job{Envelope: domain.Envelope{ID: "job_3"}, State: domain.JobDispatching}),
				mustMarshalRaw(t, domain.Job{Envelope: domain.Envelope{ID: "job_4"}, State: domain.JobReconciling}),
				mustMarshalRaw(t, domain.Job{Envelope: domain.Envelope{ID: "job_5"}, State: domain.JobSucceeded}),
			},
			domain.KindWebhookDestination: {
				mustMarshalRaw(t, domain.WebhookDestination{
					Envelope:   domain.Envelope{ID: "sub_other"},
					Endpoint:   srv.URL + "/ignored",
					SecretRefs: []string{"sec_status"},
					EventTypes: []string{"job.completed"},
				}),
				mustMarshalRaw(t, domain.WebhookDestination{
					Envelope:   domain.Envelope{ID: "sub_status"},
					Endpoint:   srv.URL + "/v1/projects/proj_1/provider-snapshots",
					SecretRefs: []string{"sec_status"},
					EventTypes: []string{StatusSnapshotEventType},
				}),
			},
		},
	}

	pub, err := NewStatusSnapshotPublisher(StatusSnapshotPublisherConfig{
		ScopeKey:         "cluster-eu-1",
		ScanPageSize:     1, // exercises cursor pagination
		MaxAttempts:      2,
		FreshnessSeconds: 120,
		InitialSequence:  10,
		Now:              func() time.Time { return fixedNow },
	}, store, dispatcher)
	if err != nil {
		t.Fatalf("new publisher: %v", err)
	}

	results, err := pub.Publish(context.Background())
	if err != nil {
		t.Fatalf("publish: %v", err)
	}
	if hitCount != 1 {
		t.Fatalf("expected 1 webhook delivery (filtered by event type), got %d", hitCount)
	}
	if len(results) != 1 || !results[0].OK || results[0].StatusCode != http.StatusAccepted {
		t.Fatalf("unexpected delivery results: %+v", results)
	}

	// Verify Standard Webhooks v1 signature with the package's own Signer.
	verifier, err := NewSigner([]string{testSecret})
	if err != nil {
		t.Fatalf("new verifier: %v", err)
	}
	if err := verifier.Verify(receivedBody, receivedHeaders, fixedNow); err != nil {
		t.Fatalf("verify standard webhook signature: %v", err)
	}

	var env StatusSnapshotEnvelope
	if err := json.Unmarshal(receivedBody, &env); err != nil {
		t.Fatalf("unmarshal pushed envelope: %v", err)
	}
	if env.Provider != StatusProviderSlug || env.ScopeKey != "cluster-eu-1" {
		t.Fatalf("unexpected provider/scope: %+v", env)
	}
	if env.SequenceID != 11 {
		t.Fatalf("expected sequence_id 11, got %d", env.SequenceID)
	}
	if env.ObservedAt != "2026-12-22T18:00:00Z" || env.FreshnessSeconds != 120 {
		t.Fatalf("unexpected observed_at/freshness: %+v", env)
	}
	if len(env.Snapshot.Runners) != 2 || env.Snapshot.Runners[0].ID != "sys_a" || env.Snapshot.Runners[1].ID != "sys_b" {
		t.Fatalf("unexpected runners: %+v", env.Snapshot.Runners)
	}
	if len(env.Snapshot.Pools) != 1 || env.Snapshot.Pools[0].ActiveRunners != 1 || env.Snapshot.Pools[0].TotalRunners != 2 {
		t.Fatalf("unexpected pools: %+v", env.Snapshot.Pools)
	}
	wantQueue := StatusQueue{Queued: 1, Dispatching: 1, Running: 1, Reconciling: 1}
	if env.Snapshot.Queue != wantQueue {
		t.Fatalf("unexpected queue: got %+v, want %+v", env.Snapshot.Queue, wantQueue)
	}

	// Second publish increments sequence_id monotonically.
	if _, err := pub.Publish(context.Background()); err != nil {
		t.Fatalf("second publish: %v", err)
	}
	var env2 StatusSnapshotEnvelope
	if err := json.Unmarshal(receivedBody, &env2); err != nil {
		t.Fatalf("unmarshal second envelope: %v", err)
	}
	if env2.SequenceID != 12 {
		t.Fatalf("expected sequence_id 12, got %d", env2.SequenceID)
	}
}

func TestStatusSnapshotPublisherNoMatchingSubscriptions(t *testing.T) {
	store := &fakeEntityStore{
		items: map[domain.EntityKind][]json.RawMessage{
			domain.KindWebhookDestination: {
				mustMarshalRaw(t, domain.WebhookDestination{
					Envelope:   domain.Envelope{ID: "sub_other"},
					Endpoint:   "https://example.invalid/hook",
					EventTypes: []string{"job.failed"},
				}),
			},
		},
	}
	pub, err := NewStatusSnapshotPublisher(StatusSnapshotPublisherConfig{
		ScopeKey:     "cluster-eu-1",
		ScanPageSize: 10,
		MaxAttempts:  1,
	}, store, &SubscriptionDispatcher{})
	if err != nil {
		t.Fatalf("new publisher: %v", err)
	}
	results, err := pub.Publish(context.Background())
	if err != nil {
		t.Fatalf("publish: %v", err)
	}
	if len(results) != 0 {
		t.Fatalf("expected 0 results when no subscriptions match, got %d", len(results))
	}
}
