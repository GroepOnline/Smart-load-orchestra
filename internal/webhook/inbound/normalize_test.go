package inbound

import (
	"errors"
	"net/http"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestNormalizeWebhook_VendorProviders(t *testing.T) {
	t.Parallel()

	t.Run("linear", func(t *testing.T) {
		t.Parallel()
		src := domain.Source{
			ID:              "src_01ARZ3NDEKTSV4RRFFQ69G5FAV",
			TenantID:        "tenant-a",
			SignatureScheme: domain.WebhookSignatureLinear,
			LabelMapping:    map[string]string{"ENG": "p0"},
		}
		body := []byte(`{"action":"create","type":"Issue","createdAt":"2027-01-01T12:00:00Z","data":{"id":"iss-1","identifier":"ENG-42","title":"Fix webhook ingest","priorityLabel":"Urgent","team":{"key":"ENG"},"state":{"name":"Todo"}}}`)
		hdr := http.Header{}
		hdr.Set(HeaderLinearDelivery, "lin-1")
		res, err := NormalizeWebhook(src, body, hdr)
		if err != nil {
			t.Fatalf("NormalizeWebhook(linear): %v", err)
		}
		if res.Provider != domain.SourceIngestProviderLinear || res.CanonicalType != "linear.issue.create" {
			t.Fatalf("provider=%q canonical=%q", res.Provider, res.CanonicalType)
		}
		if res.Event.Subject != "ENG-42" || res.Event.Label != "p0" || res.Event.Message != "Fix webhook ingest" {
			t.Fatalf("unexpected event fields: %+v", res.Event)
		}
		if res.OutboxData["webhook_id"] != "lin-1" || res.OutboxData["source_id"] != src.ID {
			t.Fatalf("unexpected outbox metadata: %+v", res.OutboxData)
		}
	})

	t.Run("github", func(t *testing.T) {
		t.Parallel()
		src := domain.Source{ID: "src_01ARZ3NDEKTSV4RRFFQ69G5FAV", TenantID: "tenant-a", SignatureScheme: domain.WebhookSignatureGitHub}
		body := []byte(`{"action":"opened","repository":{"full_name":"GroepOnline/Smart-load-orchestra"},"sender":{"login":"octocat"},"pull_request":{"number":42,"title":"Add dynamic ingest","base":{"ref":"main"}}}`)
		hdr := http.Header{}
		hdr.Set(HeaderGitHubEvent, "pull_request")
		hdr.Set(HeaderGitHubDelivery, "gh-1")
		res, err := NormalizeWebhook(src, body, hdr)
		if err != nil {
			t.Fatalf("NormalizeWebhook(github): %v", err)
		}
		if res.CanonicalType != "github.pull_request.opened" || res.Event.Subject != "GroepOnline/Smart-load-orchestra" || res.Event.Label != "main" {
			t.Fatalf("unexpected github result: %+v", res)
		}
	})

	t.Run("composio", func(t *testing.T) {
		t.Parallel()
		src := domain.Source{ID: "src_01ARZ3NDEKTSV4RRFFQ69G5FAV", TenantID: "tenant-a", SignatureScheme: domain.WebhookSignatureComposio}
		body := []byte(`{"type":"GITHUB_COMMIT_EVENT","timestamp":"2027-01-01T12:00:00Z","data":{"connection_id":"conn_1","user_id":"usr_1","app_name":"github"}}`)
		res, err := NormalizeWebhook(src, body, http.Header{})
		if err != nil {
			t.Fatalf("NormalizeWebhook(composio): %v", err)
		}
		if res.CanonicalType != "composio.github_commit_event" || res.Event.Subject != "conn_1" || res.Event.Label != "github" {
			t.Fatalf("unexpected composio result: %+v", res)
		}
	})

	t.Run("chefgroep_status", func(t *testing.T) {
		t.Parallel()
		src := domain.Source{ID: "src_01ARZ3NDEKTSV4RRFFQ69G5FAV", TenantID: "tenant-a", SignatureScheme: domain.WebhookSignatureChefGroepStatus}
		body := []byte(`{"event_type":"incident.created","timestamp":"2027-01-01T12:00:00Z","incident":{"id":"inc_9","title":"API latency","impact":"major"}}`)
		res, err := NormalizeWebhook(src, body, http.Header{})
		if err != nil {
			t.Fatalf("NormalizeWebhook(chefgroep_status): %v", err)
		}
		if res.CanonicalType != "chefgroep_status.incident.created" || res.Event.Subject != "inc_9" || res.Event.Label != "major" {
			t.Fatalf("unexpected status result: %+v", res)
		}
	})
}

func TestNormalizeWebhook_CustomDeclarativeMapping(t *testing.T) {
	t.Parallel()
	src := domain.Source{
		ID:       "src_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		TenantID: "tenant-b",
		IngestMapping: &domain.SourceIngestMapping{
			Provider:        domain.SourceIngestProviderCustom,
			DefaultSource:   "pagerduty",
			EventTypeHeader: "X-Vendor-Event",
			EventTypeMap:    map[string]string{"incident.triggered": "alert.fired"},
			SubjectPath:     "items.0.service",
			LabelPath:       "severity",
			MessagePath:     "summary",
			TimestampPath:   "occurred_at",
			DetailFields:    map[string]string{"incident_id": "items.0.id"},
		},
	}
	body := []byte(`{"severity":"critical","summary":"Disk full","occurred_at":"2027-01-01T12:00:00Z","items":[{"id":"pd_1","service":"valkey-1"}]}`)
	hdr := http.Header{}
	hdr.Set("X-Vendor-Event", "incident.triggered")
	res, err := PreviewWebhook(src, body, hdr)
	if err != nil {
		t.Fatalf("PreviewWebhook(custom): %v", err)
	}
	if res.CanonicalType != "pagerduty.alert.fired" || res.Event.Subject != "valkey-1" || res.Event.Label != "critical" {
		t.Fatalf("unexpected custom preview: %+v", res)
	}
	if res.Event.Detail["incident_id"] != "pd_1" {
		t.Fatalf("detail = %+v; want incident_id=pd_1", res.Event.Detail)
	}
}

func TestNormalizeWebhook_SecurityInvariants(t *testing.T) {
	t.Parallel()
	src := domain.Source{ID: "src_01ARZ3NDEKTSV4RRFFQ69G5FAV", TenantID: "tenant-a"}

	t.Run("cross-tenant payload rejected", func(t *testing.T) {
		t.Parallel()
		_, err := NormalizeWebhook(src, []byte(`{"source":"spoor","type":"alert","tenant_id":"tenant-b"}`), http.Header{})
		if !errors.Is(err, ErrCrossTenantPayload) {
			t.Fatalf("err = %v; want ErrCrossTenantPayload", err)
		}
		_, err = NormalizeWebhook(src, []byte(`{"source":"spoor","type":"alert","detail":{"tenant_id":"tenant-b"}}`), http.Header{})
		if !errors.Is(err, ErrCrossTenantPayload) {
			t.Fatalf("detail.tenant_id err = %v; want ErrCrossTenantPayload", err)
		}
	})

	t.Run("matching tenant stripped and detail sanitized", func(t *testing.T) {
		t.Parallel()
		res, err := NormalizeWebhook(src, []byte(`{"source":"spoor","type":"alert","tenant_id":"tenant-a","detail":{"job_id":"spoof","tenant_id":"tenant-a","_chef_webhook_trigger":"spoof","ok":"yes"}}`), http.Header{})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if res.Event.TenantID != "" {
			t.Fatalf("Event.TenantID = %q; want empty", res.Event.TenantID)
		}
		if _, hasJob := res.Event.Detail["job_id"]; hasJob {
			t.Fatal("job_id was not stripped from detail")
		}
		if res.Event.Detail["ok"] != "yes" {
			t.Fatalf("expected detail.ok=yes, got %+v", res.Event.Detail)
		}
	})

	t.Run("reserved internal namespace rejected", func(t *testing.T) {
		t.Parallel()
		if _, err := NormalizeWebhook(src, []byte(`{"source":"job","type":"succeeded"}`), http.Header{}); err == nil {
			t.Fatal("expected reserved namespace error")
		}
	})

	t.Run("max json nesting depth enforced", func(t *testing.T) {
		t.Parallel()
		deep := strings.Repeat(`{"a":`, maxIngestJSONDepth+2) + `1` + strings.Repeat(`}`, maxIngestJSONDepth+2)
		if _, err := NormalizeWebhook(src, []byte(deep), http.Header{}); err == nil {
			t.Fatal("expected json nesting depth error")
		}
	})

	t.Run("duplicate case-colliding keys rejected", func(t *testing.T) {
		t.Parallel()
		if _, err := NormalizeWebhook(src, []byte(`{"source":"spoor","Source":"evil","type":"alert"}`), http.Header{}); err == nil {
			t.Fatal("expected duplicate key error")
		}
	})
}
