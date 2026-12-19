package webhook

import (
	"errors"
	"io"
	"net/http"
	"os"
	"strconv"
	"sync/atomic"
	"testing"
	"time"
)

// TestM7UnavailableReceiverChaos proves a retryable minute-long outage and
// signed recovery. The default advances the fixture clock instead of slowing
// every PR. Set CHEF_M7_REAL_OUTAGE=1 to use a real 60 s loopback outage.
func TestM7UnavailableReceiverChaos(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	var clock atomic.Int64
	clock.Store(start.Unix())
	now := func() time.Time { return time.Unix(clock.Load(), 0) }
	signer, err := NewSigner([]string{testSecret2})
	if err != nil {
		t.Fatal(err)
	}
	type capture struct {
		id     string
		ts     string
		sig    string
		body   string
		status int
	}
	const subID = "sub_chaos_503"
	got := make(chan capture, 8)
	d, server, dlq := newTestSubscriptionDispatcher(t, subID, func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil || signer.Verify(body, r.Header, now()) != nil {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		code := http.StatusServiceUnavailable
		if !now().Before(start.Add(time.Minute)) {
			code = http.StatusNoContent
		}
		got <- capture{r.Header.Get("webhook-id"), r.Header.Get("webhook-timestamp"),
			r.Header.Get("webhook-signature"), string(body), code}
		w.WriteHeader(code)
	})
	d.now = now
	del := testDelivery(server)
	ctx := t.Context()
	wall := time.Now()
	advance := func(sec int64) {
		if os.Getenv("CHEF_M7_REAL_OUTAGE") == "1" {
			timer := time.NewTimer(time.Until(wall.Add(time.Duration(sec) * time.Second)))
			defer timer.Stop()
			select {
			case <-timer.C:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		}
		clock.Store(start.Unix() + sec)
	}
	var unavailable []capture
	for i, sec := range []int64{0, 30, 59} {
		advance(sec)
		var result Result
		if i == 0 {
			var dlqErr error
			result, dlqErr = d.DeliverWithRetries(ctx, subID, del, 1)
			if dlqErr != nil {
				t.Fatalf("dlqErr at +%ds: %v", sec, dlqErr)
			}
		} else {
			result = d.ReplaySubscription(ctx, subID, del.ID)
		}
		if result.OK || !result.Retryable || result.StatusCode != http.StatusServiceUnavailable || result.Err == nil {
			t.Fatalf("outage at +%ds: %+v", sec, result)
		}
		select {
		case hit := <-got:
			unavailable = append(unavailable, hit)
		default:
			t.Fatal("receiver did not see 503 attempt")
		}
		items, err := dlq.List(ctx)
		if err != nil || len(items) != 1 || items[0].ID != del.ID || items[0].Attempts != i+1 ||
			!items[0].FirstFailedAt.Equal(start) || !items[0].LastFailedAt.Equal(now()) {
			t.Fatalf("unexpected DLQ after attempt %d: %v %v", i+1, items, err)
		}
	}
	advance(60)
	result := d.ReplaySubscription(ctx, subID, del.ID)
	if !result.OK || result.StatusCode != http.StatusNoContent || result.Err != nil {
		t.Fatalf("recovery: %+v", result)
	}
	var fresh capture
	select {
	case fresh = <-got:
	default:
		t.Fatal("receiver did not see successful replay")
	}
	for i, hit := range append(unavailable, fresh) {
		if hit.id != del.ID || hit.body != string(del.Payload) {
			t.Fatalf("attempt %d changed delivery identity or payload", i+1)
		}
		if hit.sig == "" || (i > 0 && hit.sig == unavailable[i-1].sig) {
			t.Fatalf("attempt %d did not get a fresh signature", i+1)
		}
	}
	if fresh.ts != strconv.FormatInt(start.Unix()+60, 10) || fresh.status != http.StatusNoContent {
		t.Fatal("wrong recovery timestamp or status")
	}
	items, err := dlq.List(ctx)
	if err != nil || len(items) != 0 {
		t.Fatalf("recovered DLQ still contains an entry: %v %v", items, err)
	}
	if err := d.ReplaySubscription(ctx, subID, del.ID).Err; !errors.Is(err, ErrNotFound) {
		t.Fatalf("replay after acknowledgement = %v", err)
	}
	select {
	case <-got:
		t.Fatal("already acknowledged delivery was sent again")
	default:
	}
}
