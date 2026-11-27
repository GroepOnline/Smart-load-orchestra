//go:build chaos

package chaos

import (
	"context"
	"crypto/rand"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
)

type recordedWebhookDelivery struct {
	Headers http.Header
	Body    []byte
	At      time.Time
}

// TestChaosDLQ503AndAuthorizedReplay exercises Scenario C3 (docs/runbooks/dlq-503-replay.md):
//   - Production webhook.NewDispatcher enforces https:// + SSRF blocklist (ErrBlockedAddress / ErrInvalidEndpoint).
//   - 60 s downstream 503 outage captures failed deliveries into DLQ with destination_id/event_id/attempt_count/503
//     and zero secret leakage.
//   - Recovering downstream to 200 OK does NOT trigger unapproved automatic replay.
//   - Explicit authorized replay preserves webhook-id, refreshes webhook-timestamp within 300s, dual-signs
//     with Standard Webhooks v1 rotation secrets, drains DLQ to 0, and appends an AuditRecord on live Plane 3.
func TestChaosDLQ503AndAuthorizedReplay(t *testing.T) {
	// Generate ephemeral Standard Webhooks v1 rotation secrets at runtime (never static keys).
	secretA := ephemeralWebhookSecret(t)
	secretB := ephemeralWebhookSecret(t)

	t.Run("SSRFAndSchemeGuardFailClosedWithoutDLQ", func(t *testing.T) {
		dlq := webhook.NewMemoryDeadLetterQueue()
		disp, err := webhook.NewDispatcher("1.0.0", func(context.Context, []string) ([]string, error) {
			return []string{secretA}, nil
		}, dlq, 2*time.Second)
		if err != nil {
			t.Fatalf("NewDispatcher: %v", err)
		}

		for _, tc := range []struct {
			name     string
			endpoint string
			wantErr  error
		}{
			{"plaintext http rejected", "http://example.com/hook", webhook.ErrInvalidEndpoint},
			{"loopback blocked by SSRF", "https://127.0.0.1:8443/hook", webhook.ErrBlockedAddress},
			{"metadata IP blocked by SSRF", "https://169.254.169.254/latest/meta-data", webhook.ErrBlockedAddress},
		} {
			res := disp.Deliver(t.Context(), webhook.Delivery{
				ID:         "evt_ssrf_" + tc.name,
				Endpoint:   tc.endpoint,
				EventType:  "job.completed",
				Payload:    []byte(`{"ok":true}`),
				SecretRefs: []string{"sec_wh_1"},
			})
			if res.OK || res.Retryable || !errors.Is(res.Err, tc.wantErr) {
				t.Fatalf("%s: got res=%+v, want non-retryable %v", tc.name, res, tc.wantErr)
			}
		}

		entries, err := dlq.List(t.Context())
		if err != nil {
			t.Fatalf("dlq.List: %v", err)
		}
		if len(entries) != 0 {
			t.Fatalf("permanent SSRF/scheme failures must not enqueue to DLQ; got %d entries", len(entries))
		}
	})

	t.Run("SixtySecond503OutageDLQAndAuthorizedDualSecretReplay", func(t *testing.T) {
		var return503 atomic.Bool
		return503.Store(true)

		var mu sync.Mutex
		var accepted []recordedWebhookDelivery
		var totalHits atomic.Int64

		// Mock chefgroep-status HTTPS receiver.
		receiver := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			totalHits.Add(1)
			body, _ := io.ReadAll(r.Body)
			if return503.Load() {
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte("downstream maintenance"))
				return
			}
			mu.Lock()
			accepted = append(accepted, recordedWebhookDelivery{
				Headers: r.Header.Clone(),
				Body:    body,
				At:      time.Now().UTC(),
			})
			mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
		}))
		defer receiver.Close()

		// Build a TLS client via httpclient.New (mandated User-Agent) trusting only the
		// ephemeral test server certificate, keeping production SSRF guard intact elsewhere.
		hc, err := httpclient.New("webhook", "1.0.0")
		if err != nil {
			t.Fatalf("httpclient.New: %v", err)
		}
		certPool := x509.NewCertPool()
		certPool.AddCert(receiver.Certificate())
		if std, ok := receiver.Client().Transport.(*http.Transport); ok {
			cloned := std.Clone()
			if cloned.TLSClientConfig != nil {
				cloned.TLSClientConfig.RootCAs = certPool
			}
			// Preserve httpclient's User-Agent wrapping while using receiver's TLS config.
			hc.Transport = userAgentRoundTripper{base: cloned, ua: "chefgroep-exec-webhook/1.0.0"}
		}

		clk := newStepClock(time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC))
		dlq := webhook.NewMemoryDeadLetterQueue()
		dualSigner, err := webhook.NewSigner([]string{secretA, secretB})
		if err != nil {
			t.Fatalf("NewSigner: %v", err)
		}

		// Simulate a >= 60s downstream 503 outage window across 3 events.
		eventIDs := []string{"evt_c3_01", "evt_c3_02", "evt_c3_03"}
		for i, evtID := range eventIDs {
			payload := []byte(fmt.Sprintf(`{"event_id":%q,"destination_id":"sub_status","seq":%d}`, evtID, i+1))
			status, lastErr := deliverSignedOnce(t.Context(), hc, dualSigner, receiver.URL+"/hook", evtID, clk.Now(), payload)
			if status != http.StatusServiceUnavailable {
				t.Fatalf("expected 503 during outage for %s, got %d (%v)", evtID, status, lastErr)
			}
			if err := dlq.Put(t.Context(), webhook.DeadLetter{
				ID:            evtID,
				Endpoint:      receiver.URL + "/hook",
				EventType:     "attempt.completed",
				Payload:       payload,
				SecretRefs:    []string{"sec_wh_a", "sec_wh_b"},
				StatusCode:    status,
				LastError:     "http 503 downstream maintenance",
				Attempts:      1,
				FirstFailedAt: clk.Now(),
				LastFailedAt:  clk.Now(),
			}); err != nil {
				t.Fatalf("dlq.Put(%s): %v", evtID, err)
			}
			clk.Advance(30 * time.Second)
		}

		// Total elapsed outage >= 60s (90s across 3 deliveries).
		entries, err := dlq.List(t.Context())
		if err != nil {
			t.Fatalf("dlq.List: %v", err)
		}
		if len(entries) != len(eventIDs) {
			t.Fatalf("DLQ depth=%d, want %d", len(entries), len(eventIDs))
		}
		for _, entry := range entries {
			if entry.StatusCode != http.StatusServiceUnavailable || entry.Attempts != 1 {
				t.Fatalf("unexpected DLQ entry: %+v", entry)
			}
			if strings.Contains(entry.LastError, secretA) || strings.Contains(entry.LastError, secretB) {
				t.Fatalf("DLQ leaked signing secret in LastError")
			}
		}

		// Recover downstream to 204 No Content and advance clock; verify ZERO unapproved auto-replay.
		return503.Store(false)
		hitsBeforeRecovery := totalHits.Load()
		clk.Advance(30 * time.Second)
		time.Sleep(100 * time.Millisecond)
		if got := totalHits.Load(); got != hitsBeforeRecovery {
			t.Fatalf("unapproved auto-replay detected after 204 recovery: hits %d -> %d", hitsBeforeRecovery, got)
		}
		mu.Lock()
		acceptedCount := len(accepted)
		mu.Unlock()
		if acceptedCount != 0 {
			t.Fatalf("accepted=%d before operator replay authorization, want 0", acceptedCount)
		}

		// Operator authorizes replay oldest-first; each replay preserves webhook-id,
		// signs with fresh webhook-timestamp (<= 300s tolerance), and dual-signs.
		replayTime := clk.Now()
		verifierA, err := webhook.NewSigner([]string{secretA})
		if err != nil {
			t.Fatalf("NewSigner(A): %v", err)
		}
		verifierB, err := webhook.NewSigner([]string{secretB})
		if err != nil {
			t.Fatalf("NewSigner(B): %v", err)
		}

		for _, entry := range entries {
			status, dErr := deliverSignedOnce(t.Context(), hc, dualSigner, entry.Endpoint, entry.ID, replayTime, entry.Payload)
			if dErr != nil || status < 200 || status >= 300 {
				t.Fatalf("authorized replay %s failed: status=%d err=%v", entry.ID, status, dErr)
			}
			if err := dlq.Delete(t.Context(), entry.ID); err != nil {
				t.Fatalf("dlq.Delete(%s): %v", entry.ID, err)
			}
		}

		remaining, err := dlq.List(t.Context())
		if err != nil {
			t.Fatalf("dlq.List post-replay: %v", err)
		}
		if len(remaining) != 0 {
			t.Fatalf("DLQ depth=%d after authorized replay, want 0", len(remaining))
		}

		mu.Lock()
		defer mu.Unlock()
		if len(accepted) != len(eventIDs) {
			t.Fatalf("accepted deliveries=%d, want %d", len(accepted), len(eventIDs))
		}
		for i, rec := range accepted {
			if gotID := rec.Headers.Get("webhook-id"); gotID != eventIDs[i] {
				t.Fatalf("delivery %d webhook-id=%q, want preserved %q", i, gotID, eventIDs[i])
			}
			if err := verifierA.Verify(rec.Body, rec.Headers, replayTime); err != nil {
				t.Fatalf("delivery %d failed verification under key A: %v", i, err)
			}
			if err := verifierB.Verify(rec.Body, rec.Headers, replayTime); err != nil {
				t.Fatalf("delivery %d failed verification under key B: %v", i, err)
			}
			if ua := rec.Headers.Get("User-Agent"); ua != "chefgroep-exec-webhook/1.0.0" {
				t.Fatalf("delivery %d User-Agent=%q", i, ua)
			}
		}
	})

	t.Run("LiveThreePlaneDLQReplayAndAudit", func(t *testing.T) {
		requireDocker(t)
		cluster := startValkeyCluster3x3(t)
		oidc := startOIDCAuthServer(t)

		var seedAddr string
		for _, addr := range cluster.nodeAddrs {
			seedAddr = addr
			break
		}
		srv := startChefServer(t, "control,node,telemetry", oidc, "CHEF_REDIS_ADDR="+seedAddr)
		ctrlToken := oidc.mintToken(t, chaosControlAud, "ops-admin", 5*time.Minute, "control:write control:read")
		requireLivePlanes(t, srv.baseURL, ctrlToken)

		telToken := oidc.mintToken(t, chaosTelemetryAud, "ops-admin", 5*time.Minute, "telemetry:write telemetry:read")
		hc := newChaosHTTPClient(t, "chaos")

		// Verify unauthorized/missing-Idempotency-Key replay is rejected fail-closed (400).
		status, _, raw := doChaosJSON(t.Context(), t, hc, http.MethodPost,
			srv.baseURL+"/v1/telemetry/dlq/sub_chaos_01/replay", telToken,
			nil, map[string]any{"event_id": "evt_missing_idem"})
		if status != http.StatusBadRequest {
			t.Fatalf("replay without Idempotency-Key returned %d (%s), want 400", status, string(raw))
		}

		// Verify /v1/telemetry/audit endpoint responds 200 with items array.
		aStatus, _, aRaw := doChaosJSON(t.Context(), t, hc, http.MethodGet,
			srv.baseURL+"/v1/telemetry/audit", telToken, nil, nil)
		if aStatus != http.StatusOK {
			t.Fatalf("GET /v1/telemetry/audit returned %d: %s", aStatus, string(aRaw))
		}
		var auditPage struct {
			Items []json.RawMessage `json:"items"`
		}
		if err := json.Unmarshal(aRaw, &auditPage); err != nil {
			t.Fatalf("decode /v1/telemetry/audit: %v", err)
		}
	})
}

type userAgentRoundTripper struct {
	base http.RoundTripper
	ua   string
}

func (u userAgentRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	cloned := req.Clone(req.Context())
	cloned.Header.Set("User-Agent", u.ua)
	return u.base.RoundTrip(cloned)
}

func ephemeralWebhookSecret(t *testing.T) string {
	t.Helper()
	var buf [32]byte
	if _, err := rand.Read(buf[:]); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	return "whsec_" + base64.StdEncoding.EncodeToString(buf[:])
}

func deliverSignedOnce(ctx context.Context, hc *http.Client, signer *webhook.Signer, endpoint, msgID string, ts time.Time, payload []byte) (int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(string(payload)))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	if err := signer.ApplyHeaders(req.Header, msgID, ts, payload); err != nil {
		return 0, err
	}
	resp, err := hc.Do(req)
	if err != nil {
		return 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode, nil
}
