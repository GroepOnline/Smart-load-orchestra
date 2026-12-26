package evidencepublish

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type fakeLeaseAcquireRequest struct {
	key      string
	holderID string
	ttlMS    int64
}

type fakeLeaseRenewRequest struct {
	id    string
	ttlMS int64
	etag  string
}

type fakeLeaseReleaseRequest struct {
	id   string
	etag string
}

type fakeExclusiveLeaseClient struct {
	mu         sync.Mutex
	acquireErr error
	renewErr   error
	acquires   []fakeLeaseAcquireRequest
	renews     []fakeLeaseRenewRequest
	releases   []fakeLeaseReleaseRequest
	releaseErr error
	fence      int64
	revision   int64
	expiry     time.Time
	// renewHold makes a renewal block until its context ends and report that
	// context error, so a shutdown-aborted renewal is observable in tests.
	renewHold    bool
	renewStarted chan struct{}
}

func (f *fakeExclusiveLeaseClient) AcquireExclusiveLease(_ context.Context, key, holderID string, ttlMS int64) (domain.ExclusiveLease, string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.acquires = append(f.acquires, fakeLeaseAcquireRequest{key: key, holderID: holderID, ttlMS: ttlMS})
	if f.acquireErr != nil {
		return domain.ExclusiveLease{}, "", f.acquireErr
	}
	f.fence++
	f.revision = 1
	f.expiry = time.Now().UTC().Add(time.Duration(ttlMS) * time.Millisecond)
	lease := domain.ExclusiveLease{
		Envelope:   domain.Envelope{ID: "exl_01ARZ3NDEKTSV4RRFFQ69G5FAV", SchemaVersion: domain.SchemaV1, Revision: 1},
		Key:        key,
		HolderID:   holderID,
		FenceToken: f.fence,
		ExpiresAt:  f.expiry,
	}
	return lease, `"rev-1"`, nil
}

func (f *fakeExclusiveLeaseClient) RenewExclusiveLease(ctx context.Context, id string, ttlMS int64, etag string) (domain.ExclusiveLease, string, error) {
	f.mu.Lock()
	f.renews = append(f.renews, fakeLeaseRenewRequest{id: id, ttlMS: ttlMS, etag: etag})
	renewErr, hold, started := f.renewErr, f.renewHold, f.renewStarted
	f.mu.Unlock()
	if renewErr != nil {
		return domain.ExclusiveLease{}, "", renewErr
	}
	if hold {
		if started != nil {
			select {
			case started <- struct{}{}:
			default:
			}
		}
		if done := ctx.Done(); done != nil {
			<-done
			return domain.ExclusiveLease{}, "", ctx.Err()
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.revision++
	f.expiry = f.expiry.Add(time.Duration(ttlMS) * time.Millisecond / 2)
	lease := domain.ExclusiveLease{
		Envelope:   domain.Envelope{ID: id, SchemaVersion: domain.SchemaV1, Revision: f.revision},
		Key:        "worker:smart-ci-evidence:projection",
		HolderID:   "projector-1",
		FenceToken: f.fence,
		ExpiresAt:  f.expiry,
	}
	return lease, `"rev-2"`, nil
}

func (f *fakeExclusiveLeaseClient) ReleaseExclusiveLease(_ context.Context, id string, etag string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.releases = append(f.releases, fakeLeaseReleaseRequest{id: id, etag: etag})
	return f.releaseErr
}

func testLeaseConfig() SingletonLeaseConfig {
	return SingletonLeaseConfig{
		Key:           "worker:smart-ci-evidence:projection",
		HolderID:      "projector-1",
		TTL:           200 * time.Millisecond,
		RenewInterval: 100 * time.Millisecond,
	}
}

func TestAcquireSingletonLeaseUsesControlPlaneAtomicAcquisition(t *testing.T) {
	client := &fakeExclusiveLeaseClient{}
	guard, err := AcquireSingletonLease(context.Background(), client, testLeaseConfig())
	if err != nil {
		t.Fatal(err)
	}
	if len(client.acquires) != 1 {
		t.Fatalf("acquires=%#v", client.acquires)
	}
	got := client.acquires[0]
	if got.key != "worker:smart-ci-evidence:projection" || got.holderID != "projector-1" || got.ttlMS != 200 {
		t.Fatalf("acquire=%#v", got)
	}
	if guard.lease.FenceToken != 1 || guard.etag != `"rev-1"` {
		t.Fatalf("guard lease=%#v etag=%q", guard.lease, guard.etag)
	}
}

func TestAcquireSingletonLeaseContentionFailsClosed(t *testing.T) {
	client := &fakeExclusiveLeaseClient{acquireErr: &StatusError{
		Method: http.MethodPost,
		Path:   "/v1/control/exclusive-leases/acquire",
		Status: http.StatusConflict,
		Code:   "ERR_STATE_CONFLICT",
	}}
	_, err := AcquireSingletonLease(context.Background(), client, testLeaseConfig())
	if !errors.Is(err, ErrSingletonLeaseUnavailable) {
		t.Fatalf("err=%v, want ErrSingletonLeaseUnavailable", err)
	}
}

func TestAcquireSingletonLeaseRejectsInconsistentResponse(t *testing.T) {
	client := &fakeExclusiveLeaseClient{}
	cfg := testLeaseConfig()
	guard, err := AcquireSingletonLease(context.Background(), client, cfg)
	if err != nil {
		t.Fatal(err)
	}
	guard.lease.HolderID = "other"
	if err := guard.renew(context.Background()); err == nil {
		t.Fatal("inconsistent renewal identity accepted")
	}
}

func TestSingletonLeaseRenewalFailureCancelsBeforeFurtherMutation(t *testing.T) {
	cfg := testLeaseConfig()
	cfg.TTL = 80 * time.Millisecond
	cfg.RenewInterval = 20 * time.Millisecond
	client := &fakeExclusiveLeaseClient{renewErr: errors.New("lease lost")}
	guard, err := AcquireSingletonLease(context.Background(), client, cfg)
	if err != nil {
		t.Fatal(err)
	}
	var mutated atomic.Bool
	err = guard.Run(context.Background(), func(ctx context.Context) error {
		<-ctx.Done()
		if ctx.Err() == nil {
			mutated.Store(true)
		}
		return ctx.Err()
	})
	if err == nil || mutated.Load() {
		t.Fatalf("err=%v mutated=%v", err, mutated.Load())
	}
	if len(client.renews) == 0 || client.renews[0].etag != `"rev-1"` {
		t.Fatalf("renew requests=%#v", client.renews)
	}
}

func TestSingletonLeaseRunReleasesAfterSuccessfulWorkload(t *testing.T) {
	client := &fakeExclusiveLeaseClient{}
	guard, err := AcquireSingletonLease(context.Background(), client, testLeaseConfig())
	if err != nil {
		t.Fatal(err)
	}
	called := false
	if err := guard.Run(context.Background(), func(context.Context) error {
		called = true
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if !called || len(client.releases) != 1 || client.releases[0].etag != `"rev-1"` {
		t.Fatalf("called=%v releases=%#v", called, client.releases)
	}
}

func TestSingletonLeaseRunIgnoresRenewalAbortedByShutdown(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cfg := testLeaseConfig()
	cfg.RenewInterval = time.Millisecond
	client := &fakeExclusiveLeaseClient{renewHold: true, renewStarted: make(chan struct{}, 1)}
	guard, err := AcquireSingletonLease(ctx, client, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := guard.Run(ctx, func(context.Context) error {
		<-client.renewStarted
		// Cancel the parent context shortly after the workload returns so the
		// in-flight renewal is genuinely pending when shutdown begins and then
		// aborts with context.Canceled after stop has closed.
		go func() {
			time.Sleep(15 * time.Millisecond)
			cancel()
		}()
		return nil
	}); err != nil {
		t.Fatalf("in-flight renewal during shutdown reported as failure: %v", err)
	}
	if len(client.releases) != 1 || client.releases[0].etag != `"rev-1"` {
		t.Fatalf("releases=%#v, want rev-1 after aborted in-flight renewal", client.releases)
	}
}

func TestRenewUntilStopDoesNotStartNewRenewalAfterStopClosed(t *testing.T) {
	cfg := testLeaseConfig()
	cfg.RenewInterval = time.Millisecond
	client := &fakeExclusiveLeaseClient{}
	guard, err := AcquireSingletonLease(context.Background(), client, cfg)
	if err != nil {
		t.Fatal(err)
	}
	stop := make(chan struct{})
	close(stop)
	renewErr := make(chan error, 1)
	for range 20 {
		guard.renewUntilStop(context.Background(), stop, renewErr, func() {})
	}
	if len(client.renews) != 0 {
		t.Fatalf("started %d renewals after stop closed, want 0", len(client.renews))
	}
}

func TestSingletonLeaseRunDrainsInFlightRenewalBeforeRelease(t *testing.T) {
	var (
		mu             sync.Mutex
		rev            int64
		renewCommitted = make(chan struct{}, 1)
		allowReply     = make(chan struct{})
	)
	now := time.Now().UTC()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/control/exclusive-leases/acquire":
			mu.Lock()
			rev = 1
			mu.Unlock()
			w.Header().Set("ETag", `"rev-1"`)
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(domain.ExclusiveLease{
				Envelope:   domain.Envelope{ID: "exl_01ARZ3NDEKTSV4RRFFQ69G5FAV", SchemaVersion: domain.SchemaV1, Revision: 1},
				Key:        "worker:smart-ci-evidence:projection",
				HolderID:   "projector-1",
				FenceToken: 1,
				ExpiresAt:  now.Add(2 * time.Second),
			})
		case "/v1/control/exclusive-leases/exl_01ARZ3NDEKTSV4RRFFQ69G5FAV/renew":
			// Simulate Valkey committing rev 1 -> 2 before WAITAOF completes.
			mu.Lock()
			rev = 2
			mu.Unlock()
			select {
			case renewCommitted <- struct{}{}:
			default:
			}
			select {
			case <-r.Context().Done():
				w.WriteHeader(http.StatusInternalServerError)
				return
			case <-allowReply:
			}
			w.Header().Set("ETag", `"rev-2"`)
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(domain.ExclusiveLease{
				Envelope:   domain.Envelope{ID: "exl_01ARZ3NDEKTSV4RRFFQ69G5FAV", SchemaVersion: domain.SchemaV1, Revision: 2},
				Key:        "worker:smart-ci-evidence:projection",
				HolderID:   "projector-1",
				FenceToken: 1,
				ExpiresAt:  now.Add(4 * time.Second),
			})
		case "/v1/control/exclusive-leases/exl_01ARZ3NDEKTSV4RRFFQ69G5FAV/release":
			mu.Lock()
			cur := rev
			mu.Unlock()
			want := `"rev-1"`
			if cur == 2 {
				want = `"rev-2"`
			}
			if got := r.Header.Get("If-Match"); got != want {
				w.WriteHeader(http.StatusPreconditionFailed)
				_, _ = w.Write([]byte(`{"type":"about:blank","title":"Precondition Failed","status":412,"detail":"revision mismatch: expected 2, got 1","code":"ERR_PRECONDITION_FAILED"}`))
				return
			}
			w.WriteHeader(http.StatusNoContent)
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	client, err := NewAPIClient(server.URL, "test-token", "test", 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	cfg := SingletonLeaseConfig{
		Key:           "worker:smart-ci-evidence:projection",
		HolderID:      "projector-1",
		TTL:           2 * time.Second,
		RenewInterval: time.Millisecond,
	}
	guard, err := AcquireSingletonLease(context.Background(), client, cfg)
	if err != nil {
		t.Fatal(err)
	}
	err = guard.Run(context.Background(), func(context.Context) error {
		<-renewCommitted
		// Let the server reply shortly after workload returns.
		go func() {
			time.Sleep(15 * time.Millisecond)
			close(allowReply)
		}()
		return nil
	})
	if err != nil {
		t.Fatalf("guard.Run failed when renewal committed before shutdown: %v", err)
	}
}

func TestAPIClientWorkerLeaseAcquireRenewExactRequests(t *testing.T) {
	now := time.Now().UTC()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/control/exclusive-leases/acquire":
			if r.Method != http.MethodPost {
				t.Errorf("acquire method=%s", r.Method)
			}
			if got := r.Header.Get("Idempotency-Key"); got != "" {
				t.Errorf("unsafe idempotency key on lock acquisition: %q", got)
			}
			var body map[string]any
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Errorf("decode acquire: %v", err)
			}
			if body["key"] != "worker:smart-ci-evidence:projection" || body["holder_id"] != "projector-1" || body["ttl_ms"] != float64(2000) {
				t.Errorf("acquire body=%#v", body)
			}
			w.Header().Set("ETag", `"rev-1"`)
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(domain.ExclusiveLease{
				Envelope:   domain.Envelope{ID: "exl_01ARZ3NDEKTSV4RRFFQ69G5FAV", SchemaVersion: domain.SchemaV1, Revision: 1},
				Key:        "worker:smart-ci-evidence:projection",
				HolderID:   "projector-1",
				FenceToken: 1,
				ExpiresAt:  now.Add(2 * time.Second),
			})
		case "/v1/control/exclusive-leases/exl_01ARZ3NDEKTSV4RRFFQ69G5FAV/renew":
			if r.Method != http.MethodPost {
				t.Errorf("renew method=%s", r.Method)
			}
			if got := r.Header.Get("If-Match"); got != `"rev-1"` {
				t.Errorf("renew If-Match=%q", got)
			}
			var body map[string]any
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Errorf("decode renew: %v", err)
			}
			if body["ttl_ms"] != float64(2000) || len(body) != 1 {
				t.Errorf("renew body=%#v", body)
			}
			w.Header().Set("ETag", `"rev-2"`)
			_ = json.NewEncoder(w).Encode(domain.ExclusiveLease{
				Envelope:   domain.Envelope{ID: "exl_01ARZ3NDEKTSV4RRFFQ69G5FAV", SchemaVersion: domain.SchemaV1, Revision: 2},
				Key:        "worker:smart-ci-evidence:projection",
				HolderID:   "projector-1",
				FenceToken: 1,
				ExpiresAt:  now.Add(4 * time.Second),
			})
		case "/v1/control/exclusive-leases/exl_01ARZ3NDEKTSV4RRFFQ69G5FAV/release":
			if r.Method != http.MethodPost {
				t.Errorf("release method=%s", r.Method)
			}
			if got := r.Header.Get("If-Match"); got != `"rev-2"` {
				t.Errorf("release If-Match=%q", got)
			}
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	client, err := NewAPIClient(server.URL, "secret-token", "test-version", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	acquired, etag, err := client.AcquireExclusiveLease(context.Background(), "worker:smart-ci-evidence:projection", "projector-1", 2000)
	if err != nil || etag != `"rev-1"` || acquired.FenceToken != 1 {
		t.Fatalf("acquire lease=%#v etag=%q err=%v", acquired, etag, err)
	}
	renewed, etag, err := client.RenewExclusiveLease(context.Background(), acquired.ID, 2000, etag)
	if err != nil || etag != `"rev-2"` || renewed.Revision != 2 {
		t.Fatalf("renew lease=%#v etag=%q err=%v", renewed, etag, err)
	}
	if err := client.ReleaseExclusiveLease(context.Background(), acquired.ID, etag); err != nil {
		t.Fatalf("release err=%v", err)
	}
}

func TestAPIClientWorkerLeaseReleaseConvergesNotFound(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()
	client, err := NewAPIClient(server.URL, "secret-token", "test-version", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.ReleaseExclusiveLease(context.Background(), "exl_01ARZ3NDEKTSV4RRFFQ69G5FAV", `"rev-2"`); err != nil {
		t.Fatalf("release 404 did not converge: %v", err)
	}
}

func TestSingletonLeaseRejectsSubMillisecondTTL(t *testing.T) {
	cfg := testLeaseConfig()
	cfg.TTL = 1500 * time.Nanosecond
	cfg.RenewInterval = time.Nanosecond
	if _, err := AcquireSingletonLease(context.Background(), &fakeExclusiveLeaseClient{}, cfg); err == nil {
		t.Fatal("sub-millisecond ttl accepted")
	}
}
