package webhook

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

type snapshotFixtureDoer func(*http.Request) (*http.Response, error)

func (f snapshotFixtureDoer) Do(r *http.Request) (*http.Response, error) { return f(r) }

func TestSnapshotDeliveryPermanentPolicyErrorIsNeverRetried(t *testing.T) {
	t.Parallel()
	for _, denied := range []error{ErrInvalidEndpoint, ErrBlockedAddress} {
		t.Run(denied.Error(), func(t *testing.T) {
			calls := 0
			e, err := NewSnapshotEmitter(SnapshotEmitterConfig{Enabled: true, Endpoint: "https://status.example.test/snapshot", Provider: "orchestra", ScopeKey: "fixture", Secrets: []string{testSigningSecret("0123456789abcdef0123456789abcdef")}, Timeout: time.Second, MaxAttempts: 3, RetryPolicy: RetryPolicy{InitialBackoff: time.Millisecond, MaxBackoff: time.Millisecond, MaxRetryAfter: time.Millisecond}, Client: snapshotFixtureDoer(func(r *http.Request) (*http.Response, error) {
				calls++
				return nil, fmt.Errorf("synthetic transport decision: %w", denied)
			})})
			if err != nil {
				t.Fatal(err)
			}
			got, err := e.Push(context.Background(), map[string]any{"items": []any{}})
			if !errors.Is(err, denied) || calls != 1 || got.Attempts != 1 || got.MessageID == "" || got.OK {
				t.Fatalf("calls=%d result=%+v err=%v", calls, got, err)
			}
		})
	}
}

func TestSnapshotDeliveryCorrelationAcrossTransientRetry(t *testing.T) {
	t.Parallel()
	var ids []string
	e, err := NewSnapshotEmitter(SnapshotEmitterConfig{Enabled: true, Endpoint: "https://status.example.test/snapshot", Provider: "orchestra", ScopeKey: "fixture", Secrets: []string{testSigningSecret("0123456789abcdef0123456789abcdef")}, Timeout: time.Second, MaxAttempts: 2, RetryPolicy: RetryPolicy{InitialBackoff: time.Millisecond, MaxBackoff: time.Millisecond, MaxRetryAfter: time.Millisecond}, Client: snapshotFixtureDoer(func(r *http.Request) (*http.Response, error) {
		ids = append(ids, r.Header.Get("Webhook-Id"))
		code := http.StatusServiceUnavailable
		if len(ids) == 2 {
			code = http.StatusAccepted
		}
		return &http.Response{StatusCode: code, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(""))}, nil
	})})
	if err != nil {
		t.Fatal(err)
	}
	got, err := e.Push(context.Background(), map[string]any{"items": []any{}})
	if err != nil || !got.OK || got.Attempts != 2 || len(ids) != 2 || ids[0] == "" || ids[0] != ids[1] || got.MessageID != ids[0] {
		t.Fatalf("ids=%v result=%+v err=%v", ids, got, err)
	}
}
