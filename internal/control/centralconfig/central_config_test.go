package centralconfig

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	statussdk "github.com/GroepOnline/chefgroep-status/sdk/go"
)

func signCentralWebhook(secret, msgID, ts string, body []byte) string {
	rawKey, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(secret, "whsec_"))
	if err != nil {
		panic(err)
	}
	mac := hmac.New(sha256.New, rawKey)
	mac.Write([]byte(msgID + "." + ts + "."))
	mac.Write(body)
	return "v1," + base64.StdEncoding.EncodeToString(mac.Sum(nil))
}

func TestParseCentralConfigBindingsFailClosedWithoutLeakingToken(t *testing.T) {
	t.Parallel()
	const leaked = "orch-super-secret-token"
	env := map[string]string{
		"CHEF_CENTRAL_CONFIG_URL":   "https://status.chefgroep.online",
		"CHEF_CENTRAL_CONFIG_TOKEN": leaked,
	}
	_, err := ParseCentralConfigBindings(func(k string) string { return env[k] })
	if err == nil {
		t.Fatal("expected error for partial central-config bindings")
	}
	if strings.Contains(err.Error(), leaked) {
		t.Fatalf("error message leaked bearer token: %v", err)
	}
}

func TestParseCentralConfigBindingsRejectsQueryOrFragmentURL(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		url  string
	}{
		{"query string", "https://status.chefgroep.online?env=prod"},
		{"empty query", "https://status.chefgroep.online?"},
		{"fragment", "https://status.chefgroep.online#section"},
		{"query and fragment", "https://status.chefgroep.online/api?foo=bar#frag"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			env := map[string]string{
				"CHEF_CENTRAL_CONFIG_URL":         tc.url,
				"CHEF_CENTRAL_CONFIG_APP":         "smart-load-orchestra",
				"CHEF_CENTRAL_CONFIG_ENVIRONMENT": "production",
				"CHEF_CENTRAL_CONFIG_TOKEN":       "orch-test-token",
			}
			_, err := ParseCentralConfigBindings(func(k string) string { return env[k] })
			if err == nil {
				t.Fatalf("expected error for %s (%q), got nil", tc.name, tc.url)
			}
			if !strings.Contains(err.Error(), "query string or fragment") {
				t.Fatalf("unexpected error for %s: %v", tc.name, err)
			}
		})
	}
}

func TestCentralConfigSyncResolveWebhookRefreshAndLKG(t *testing.T) {
	t.Parallel()

	var revision atomic.Int32
	revision.Store(1)
	var failServer atomic.Bool

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/extensions/central-config/apps/smart-load-orchestra/resolved" {
			http.NotFound(w, r)
			return
		}
		if r.Header.Get("Authorization") != "Bearer orch-test-token" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if failServer.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		rev := int(revision.Load())
		etag := fmt.Sprintf(`"smart-load-orchestra:production:%d"`, rev)
		if r.Header.Get("If-None-Match") == etag {
			w.Header().Set("ETag", etag)
			w.WriteHeader(http.StatusNotModified)
			return
		}
		hb := 5000
		if rev == 2 {
			hb = 6000
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("ETag", etag)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"app":         "smart-load-orchestra",
			"displayName": "Smart Load Orchestra",
			"environment": "production",
			"revision":    rev,
			"updatedAt":   "2026-12-31T16:30:00Z",
			"values": map[string]any{
				"policy.heartbeat_interval_ms": hb,
				"policy.accept_ttl_ms":         26000,
				"policy.running_lease_ttl_ms":  40000,
				"policy.failover_budget_ms":    20000,
				"runtime.log_level":            "warn",
			},
		})
	}))
	defer srv.Close()

	webhookSecret := "whsec_" + base64.StdEncoding.EncodeToString([]byte("0123456789abcdef0123456789abcdef"))
	syncer, err := NewCentralConfigSync(CentralConfigBindings{
		Enabled:       true,
		BaseURL:       srv.URL,
		App:           "smart-load-orchestra",
		Environment:   "production",
		BearerToken:   "orch-test-token",
		WebhookSecret: webhookSecret,
		TTL:           time.Minute,
	}, srv.Client())
	if err != nil {
		t.Fatalf("NewCentralConfigSync: %v", err)
	}

	patch1, err := syncer.ResolvePatch(context.Background())
	if err != nil {
		t.Fatalf("ResolvePatch initial: %v", err)
	}
	if patch1.HeartbeatIntervalMS != 5000 || patch1.LogLevel != "warn" {
		t.Fatalf("unexpected initial patch: %+v", patch1)
	}

	policy := &domain.PlatformPolicy{HeartbeatIntervalMs: 4000}
	ApplyCentralConfigPolicyPatch(policy, patch1)
	if policy.HeartbeatIntervalMs != 5000 || policy.RunningLeaseTTLMs != 40000 {
		t.Fatalf("unexpected overlaid policy: %+v", policy)
	}

	// Webhook invalidates cache and refreshes to revision 2
	revision.Store(2)
	now := time.Unix(1776000000, 0)
	ts := strconv.FormatInt(now.Unix(), 10)
	body := []byte(`{"type":"central_config.updated","app":"smart-load-orchestra","environment":"production","revision":2}`)
	sig := signCentralWebhook(webhookSecret, "msg_orch_1", ts, body)
	ev, refreshed, err := syncer.HandleWebhook(context.Background(), "msg_orch_1", ts, sig, body, now)
	if err != nil {
		t.Fatalf("HandleWebhook: %v", err)
	}
	if !refreshed || ev.Revision != 2 {
		t.Fatalf("expected refreshed revision 2, got refreshed=%v ev=%+v", refreshed, ev)
	}
	patch2, err := syncer.ResolvePatch(context.Background())
	if err != nil {
		t.Fatalf("ResolvePatch after webhook: %v", err)
	}
	if patch2.HeartbeatIntervalMS != 6000 || patch2.Revision != 2 {
		t.Fatalf("expected heartbeat 6000 rev 2, got %+v", patch2)
	}

	// Transient outage serves last-known-good snapshot
	failServer.Store(true)
	syncer.cache.Invalidate()
	patchLKG, err := syncer.ResolvePatch(context.Background())
	if err != nil {
		t.Fatalf("ResolvePatch during outage should use LKG: %v", err)
	}
	if patchLKG.HeartbeatIntervalMS != 6000 {
		t.Fatalf("expected LKG heartbeat 6000, got %+v", patchLKG)
	}
}

func TestNewCentralConfigSyncDefaultHTTPClientAndDisabled(t *testing.T) {
	t.Parallel()
	if _, err := NewCentralConfigSync(CentralConfigBindings{Enabled: false}, nil); err == nil {
		t.Fatal("expected error for disabled bindings")
	}
	syncer, err := NewCentralConfigSync(CentralConfigBindings{
		Enabled:     true,
		BaseURL:     "https://status.chefgroep.online",
		App:         "smart-load-orchestra",
		Environment: "production",
		BearerToken: "orch-test-token",
	}, nil)
	if err != nil {
		t.Fatalf("NewCentralConfigSync with nil httpClient: %v", err)
	}
	if _, _, err := syncer.HandleWebhook(context.Background(), "m1", "1700000000", "v1,AAAA", []byte(`{}`), time.Unix(1700000000, 0)); err == nil {
		t.Fatal("expected error when webhook secret is not configured")
	}
}

func TestExtractCentralConfigPolicyPatchRejectsInvalidNumericValues(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		val  any
	}{
		{"zero float64", float64(0)},
		{"negative float64", float64(-500)},
		{"fractional float64", float64(12.5)},
		{"zero int", 0},
		{"negative int64", int64(-1)},
		{"non-numeric string", "5000"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := ExtractCentralConfigPolicyPatch(&statussdk.CentralConfigResolved{
				App:         "smart-load-orchestra",
				DisplayName: "Smart Load Orchestra",
				Environment: "production",
				Revision:    2,
				UpdatedAt:   "2026-12-31T16:30:00Z",
				Values: map[string]any{
					"policy.heartbeat_interval_ms": tc.val,
				},
			})
			if err == nil {
				t.Fatalf("expected error for %s (%v), got nil", tc.name, tc.val)
			}
			if !strings.Contains(err.Error(), "policy.heartbeat_interval_ms") {
				t.Fatalf("expected error to name key, got %v", err)
			}
		})
	}
}

func TestCentralConfigSyncHandleWebhookFailsWhenRefreshStaysStale(t *testing.T) {
	t.Parallel()

	var revision atomic.Int32
	revision.Store(1)
	var failServer atomic.Bool

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if failServer.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		rev := int(revision.Load())
		hb := 5000
		if rev == 2 {
			hb = 6000
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("ETag", fmt.Sprintf(`"smart-load-orchestra:production:%d"`, rev))
		_ = json.NewEncoder(w).Encode(map[string]any{
			"app":         "smart-load-orchestra",
			"displayName": "Smart Load Orchestra",
			"environment": "production",
			"revision":    rev,
			"updatedAt":   "2026-12-31T16:30:00Z",
			"values": map[string]any{
				"policy.heartbeat_interval_ms": hb,
			},
		})
	}))
	defer srv.Close()

	webhookSecret := "whsec_" + base64.StdEncoding.EncodeToString([]byte("0123456789abcdef0123456789abcdef"))
	syncer, err := NewCentralConfigSync(CentralConfigBindings{
		Enabled:       true,
		BaseURL:       srv.URL,
		App:           "smart-load-orchestra",
		Environment:   "production",
		BearerToken:   "orch-test-token",
		WebhookSecret: webhookSecret,
		TTL:           time.Minute,
	}, srv.Client())
	if err != nil {
		t.Fatalf("NewCentralConfigSync: %v", err)
	}

	// Prime cache with revision 1.
	patch1, err := syncer.ResolvePatch(context.Background())
	if err != nil || patch1.Revision != 1 {
		t.Fatalf("initial ResolvePatch failed: patch=%+v err=%v", patch1, err)
	}

	// API outage during webhook for revision 2: cache retains LKG rev 1, so
	// HandleWebhook must report refreshed=false and return an error.
	failServer.Store(true)
	now := time.Unix(1776000000, 0)
	ts := strconv.FormatInt(now.Unix(), 10)
	body := []byte(`{"type":"central_config.updated","app":"smart-load-orchestra","environment":"production","revision":2}`)
	sig := signCentralWebhook(webhookSecret, "msg_orch_outage", ts, body)
	ev, refreshed, err := syncer.HandleWebhook(context.Background(), "msg_orch_outage", ts, sig, body, now)
	if err == nil {
		t.Fatal("expected error when webhook refresh keeps stale LKG revision during outage")
	}
	if refreshed {
		t.Fatal("expected refreshed=false when webhook refresh keeps stale revision")
	}
	if ev == nil || ev.Revision != 2 {
		t.Fatalf("expected verified event rev 2, got %+v", ev)
	}

	// LKG revision 1 remains available for ResolvePatch during outage.
	lkg, err := syncer.ResolvePatch(context.Background())
	if err != nil || lkg.Revision != 1 || lkg.HeartbeatIntervalMS != 5000 {
		t.Fatalf("expected LKG rev 1 during outage, got patch=%+v err=%v", lkg, err)
	}

	// Once API recovers with revision 2, retry webhook succeeds.
	failServer.Store(false)
	revision.Store(2)
	sig2 := signCentralWebhook(webhookSecret, "msg_orch_recover", ts, body)
	_, refreshed, err = syncer.HandleWebhook(context.Background(), "msg_orch_recover", ts, sig2, body, now)
	if err != nil || !refreshed {
		t.Fatalf("expected webhook refresh to succeed after recovery, got refreshed=%v err=%v", refreshed, err)
	}
}

func TestResolveCentralConfigPatchFromEnvAndApply(t *testing.T) {
	t.Parallel()

	// Disabled when env is empty.
	_, ok, err := ResolveCentralConfigPatchFromEnv(context.Background(), func(string) string { return "" })
	if err != nil || ok {
		t.Fatalf("expected disabled with empty env, got ok=%v err=%v", ok, err)
	}

	// Partial bindings fail closed.
	_, _, err = ResolveCentralConfigPatchFromEnv(context.Background(), func(k string) string {
		if k == "CHEF_CENTRAL_CONFIG_URL" {
			return "https://status.chefgroep.online"
		}
		return ""
	})
	if err == nil {
		t.Fatal("expected error for partial env bindings")
	}

	// Apply positive values and reject negative values.
	var hb, lease int64 = 1000, 2000
	err = (CentralConfigPolicyPatch{HeartbeatIntervalMS: 5000}).Apply(PolicyPatchTargets{
		HeartbeatIntervalMS: &hb,
		RunningLeaseTTLMS:   &lease,
	})
	if err != nil || hb != 5000 || lease != 2000 {
		t.Fatalf("unexpected Apply result: hb=%d lease=%d err=%v", hb, lease, err)
	}
	if err := (CentralConfigPolicyPatch{RunningLeaseTTLMS: -1}).Apply(PolicyPatchTargets{
		RunningLeaseTTLMS: &lease,
	}); err == nil {
		t.Fatal("expected error for negative patch field")
	}
}
