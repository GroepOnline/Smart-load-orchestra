package relay

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestDestinationCacheLeaderCancellationDoesNotPoisonWaiter(t *testing.T) {
	now := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	var scans atomic.Int32

	cache := newDestinationCache(5*time.Second, func(ctx context.Context) ([]domain.WebhookDestination, error) {
		scans.Add(1)
		started <- struct{}{}
		select {
		case <-release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		return []domain.WebhookDestination{{
			Envelope:   domain.Envelope{ID: "sub_01ARZ3NDEKTSV4RRFFQ69G5FA9", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
			Endpoint:   "https://live.example/hook",
			SecretRefs: []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FA1"},
			EventTypes: []string{"job.completed"},
		}}, nil
	}, func() time.Time { return now })

	waiterAttached := make(chan struct{})
	cache.onWaiterAttached = func() {
		close(waiterAttached)
	}

	leaderCtx, leaderCancel := context.WithCancel(context.Background())
	defer leaderCancel()

	leaderErrCh := make(chan error, 1)
	go func() {
		_, err := cache.Get(leaderCtx)
		leaderErrCh <- err
	}()

	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for leader scan to start")
	}

	type waiterResult struct {
		dests []domain.WebhookDestination
		err   error
	}
	waiterResCh := make(chan waiterResult, 1)
	go func() {
		got, err := cache.Get(context.Background())
		waiterResCh <- waiterResult{dests: got, err: err}
	}()

	select {
	case <-waiterAttached:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for waiter to attach to inflight refresh")
	}

	// Cancel the leader while the shared scan is still in flight.
	leaderCancel()
	select {
	case err := <-leaderErrCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("leader err=%v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for cancelled leader to return")
	}

	// Release the shared scan; the live waiter must still receive the refreshed destinations.
	close(release)
	select {
	case res := <-waiterResCh:
		if res.err != nil {
			t.Fatalf("waiter err=%v, want nil", res.err)
		}
		if len(res.dests) != 1 || res.dests[0].ID != "sub_01ARZ3NDEKTSV4RRFFQ69G5FA9" {
			t.Fatalf("waiter dests=%+v, want sub_01ARZ3NDEKTSV4RRFFQ69G5FA9", res.dests)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for live waiter to receive refreshed destinations")
	}

	if got := scans.Load(); got != 1 {
		t.Fatalf("scans=%d, want 1", got)
	}
	// Cache should also be populated for subsequent callers.
	cached, err := cache.Get(context.Background())
	if err != nil || len(cached) != 1 || cached[0].ID != "sub_01ARZ3NDEKTSV4RRFFQ69G5FA9" {
		t.Fatalf("subsequent cache hit err=%v cached=%+v", err, cached)
	}
	if got := scans.Load(); got != 1 {
		t.Fatalf("scans after cache hit=%d, want 1", got)
	}
}

func TestDestinationCacheClonesReturnedSlices(t *testing.T) {
	now := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	cache := newDestinationCache(5*time.Second, func(_ context.Context) ([]domain.WebhookDestination, error) {
		return []domain.WebhookDestination{{
			Envelope:   domain.Envelope{ID: "sub_01ARZ3NDEKTSV4RRFFQ69G5FB1", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
			Endpoint:   "https://original.example/hook",
			SecretRefs: []string{"sec_orig_1", "sec_orig_2"},
			EventTypes: []string{"job.completed", "job.failed"},
		}}, nil
	}, func() time.Time { return now })

	// Mutate the cold-load result in place (outer slice + nested slices).
	first, err := cache.Get(context.Background())
	if err != nil {
		t.Fatalf("first Get: %v", err)
	}
	first[0].Endpoint = "https://corrupted.example/hook"
	first[0].SecretRefs[0] = "sec_corrupted"
	first[0].EventTypes[0] = "job.corrupted"
	first[0] = domain.WebhookDestination{Envelope: domain.Envelope{ID: "sub_corrupted"}}

	// Cache hit must still see the unmutated values; mutate it too to verify cache-hit cloning.
	second, err := cache.Get(context.Background())
	if err != nil {
		t.Fatalf("second Get: %v", err)
	}
	assertOriginalDestination(t, second)
	second[0].SecretRefs[1] = "sec_corrupted_2"
	second[0].EventTypes[1] = "job.corrupted_2"
	second[0].Endpoint = "https://corrupted-hit.example/hook"

	third, err := cache.Get(context.Background())
	if err != nil {
		t.Fatalf("third Get: %v", err)
	}
	assertOriginalDestination(t, third)
}

func assertOriginalDestination(t *testing.T, got []domain.WebhookDestination) {
	t.Helper()
	if len(got) != 1 {
		t.Fatalf("len(got)=%d, want 1", len(got))
	}
	if got[0].ID != "sub_01ARZ3NDEKTSV4RRFFQ69G5FB1" || got[0].Endpoint != "https://original.example/hook" {
		t.Fatalf("cached entry mutated: %+v", got[0])
	}
	if len(got[0].SecretRefs) != 2 || got[0].SecretRefs[0] != "sec_orig_1" || got[0].SecretRefs[1] != "sec_orig_2" {
		t.Fatalf("cached SecretRefs mutated: %+v", got[0].SecretRefs)
	}
	if len(got[0].EventTypes) != 2 || got[0].EventTypes[0] != "job.completed" || got[0].EventTypes[1] != "job.failed" {
		t.Fatalf("cached EventTypes mutated: %+v", got[0].EventTypes)
	}
}
