package inbound_test

import (
	"errors"
	"net/http"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook/inbound"
)

func TestNormalizeInboundWebhookVendors(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name          string
		src           domain.Source
		headers       map[string]string
		body          string
		wantType      string
		wantSubject   string
		wantCanonical string
		wantDetailKey string
		wantDetailVal string
	}{
		{
			name: "linear issue create",
			src: domain.Source{
				Envelope:        domain.Envelope{ID: "src_01h2xcejqtf2nbrexx3vqjhp41"},
				TenantID:        "ten_01h2xcejqtf2nbrexx3vqjhp41",
				SignatureScheme: domain.WebhookSignatureLinear,
			},
			body:          `{"action":"create","type":"Issue","data":{"identifier":"CHE-42","team":{"key":"CHE"},"state":{"name":"Todo"}}}`,
			wantType:      "issue.create",
			wantSubject:   "CHE-42",
			wantCanonical: "linear.issue.create",
			wantDetailKey: "team_key",
			wantDetailVal: "CHE",
		},
		{
			name: "github pull_request opened",
			src: domain.Source{
				Envelope:        domain.Envelope{ID: "src_01h2xcejqtf2nbrexx3vqjhp41"},
				SignatureScheme: domain.WebhookSignatureGitHub,
			},
			headers:       map[string]string{inbound.HeaderGitHubEvent: "pull_request"},
			body:          `{"action":"opened","repository":{"full_name":"GroepOnline/Smart-load-orchestra"},"sender":{"login":"jan"}}`,
			wantType:      "pull_request.opened",
			wantSubject:   "GroepOnline/Smart-load-orchestra",
			wantCanonical: "github.pull_request.opened",
			wantDetailKey: "sender",
			wantDetailVal: "jan",
		},
		{
			name: "composio trigger event",
			src: domain.Source{
				Envelope:        domain.Envelope{ID: "src_01h2xcejqtf2nbrexx3vqjhp41"},
				SignatureScheme: domain.WebhookSignatureComposio,
			},
			body:          `{"type":"GITHUB_ISSUE_CREATED","data":{"connection_id":"conn_99","app_name":"github"}}`,
			wantType:      "github_issue_created",
			wantSubject:   "conn_99",
			wantCanonical: "composio.github_issue_created",
			wantDetailKey: "app_name",
			wantDetailVal: "github",
		},
		{
			name: "chefgroep status incident",
			src: domain.Source{
				Envelope:        domain.Envelope{ID: "src_01h2xcejqtf2nbrexx3vqjhp41"},
				SignatureScheme: domain.WebhookSignatureStandardWebhooks,
				IngestMapping:   &domain.SourceIngestMapping{Vendor: domain.WebhookVendorChefGroepStatus},
			},
			body:          `{"event_type":"incident.opened","service":"api-gateway","severity":"major"}`,
			wantType:      "incident.opened",
			wantSubject:   "api-gateway",
			wantCanonical: "chefgroep_status.incident.opened",
			wantDetailKey: "impact",
			wantDetailVal: "major",
		},
		{
			name: "declarative custom mapping overrides",
			src: domain.Source{
				Envelope:        domain.Envelope{ID: "src_01h2xcejqtf2nbrexx3vqjhp41"},
				SignatureScheme: domain.WebhookSignatureBearer,
				IngestMapping: &domain.SourceIngestMapping{
					Vendor:        domain.WebhookVendorGeneric,
					SourceName:    "billing",
					EventTypePath: "meta.kind",
					SubjectPath:   "invoice.id",
					DetailFields:  map[string]string{"plan": "customer.plan"},
					StaticLabels:  map[string]string{"tier": "enterprise"},
				},
			},
			body:          `{"meta":{"kind":"InvoicePaid"},"invoice":{"id":"inv_7"},"customer":{"plan":"pro"}}`,
			wantType:      "InvoicePaid",
			wantSubject:   "inv_7",
			wantCanonical: "billing.invoicepaid",
			wantDetailKey: "plan",
			wantDetailVal: "pro",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			hdr := make(http.Header)
			for k, v := range tc.headers {
				hdr.Set(k, v)
			}
			ev, canonical, err := inbound.NormalizeInboundWebhook(tc.src, hdr, []byte(tc.body))
			if err != nil {
				t.Fatalf("NormalizeInboundWebhook: %v", err)
			}
			if ev.Type != tc.wantType {
				t.Fatalf("type = %q, want %q", ev.Type, tc.wantType)
			}
			if ev.Subject != tc.wantSubject {
				t.Fatalf("subject = %q, want %q", ev.Subject, tc.wantSubject)
			}
			if canonical != tc.wantCanonical {
				t.Fatalf("canonical = %q, want %q", canonical, tc.wantCanonical)
			}
			if tc.wantDetailKey != "" && ev.Detail[tc.wantDetailKey] != tc.wantDetailVal {
				t.Fatalf("detail[%q] = %v, want %q (all=%v)", tc.wantDetailKey, ev.Detail[tc.wantDetailKey], tc.wantDetailVal, ev.Detail)
			}
		})
	}
}

func TestNormalizeInboundWebhookGuards(t *testing.T) {
	t.Parallel()
	src := domain.Source{
		ID:              "src_01h2xcejqtf2nbrexx3vqjhp41",
		TenantID:        "ten_01h2xcejqtf2nbrexx3vqjhp41",
		SignatureScheme: domain.WebhookSignatureBearer,
	}

	t.Run("cross-tenant payload rejected fail-closed", func(t *testing.T) {
		t.Parallel()
		_, _, err := inbound.NormalizeInboundWebhook(src, make(http.Header), []byte(`{"type":"deploy","tenant_id":"ten_other"}`))
		if !errors.Is(err, inbound.ErrPayloadTenantMismatch) {
			t.Fatalf("expected ErrPayloadTenantMismatch, got %v", err)
		}
	})

	t.Run("reserved namespace rejected", func(t *testing.T) {
		t.Parallel()
		_, _, err := inbound.NormalizeInboundWebhook(src, make(http.Header), []byte(`{"source":"job","type":"completed"}`))
		if err == nil {
			t.Fatal("expected reserved namespace error")
		}
	})

	t.Run("excessive JSON nesting rejected", func(t *testing.T) {
		t.Parallel()
		deep := strings.Repeat(`{"a":`, 35) + `1` + strings.Repeat(`}`, 35)
		_, _, err := inbound.NormalizeInboundWebhook(src, make(http.Header), []byte(deep))
		if err == nil {
			t.Fatal("expected depth limit error")
		}
	})
}

func TestPreviewInboundWebhookAndOutboxData(t *testing.T) {
	t.Parallel()
	src := domain.Source{
		ID:              "src_01h2xcejqtf2nbrexx3vqjhp41",
		TenantID:        "ten_01h2xcejqtf2nbrexx3vqjhp41",
		SignatureScheme: domain.WebhookSignatureLinear,
	}
	preview, err := inbound.PreviewInboundWebhook(src, make(http.Header), []byte(`{"action":"update","type":"Issue","data":{"identifier":"CHE-99"}}`))
	if err != nil {
		t.Fatalf("PreviewInboundWebhook: %v", err)
	}
	if preview.Vendor != domain.WebhookVendorLinear || preview.CanonicalEventType != "linear.issue.update" {
		t.Fatalf("unexpected preview: %+v", preview)
	}
	if preview.TriggerMetadata == nil || preview.TriggerMetadata.AuthorizedTenantID != src.TenantID {
		t.Fatalf("expected tenant-bound trigger metadata, got %+v", preview.TriggerMetadata)
	}

	outboxData := inbound.BuildInboundOutboxData(src.ID, preview.NormalizedEvent, "deliv-1", "evt_1", src.TenantID)
	meta, ok := outboxData[webhook.OutboxTriggerMetaKey].(webhook.OutboxTriggerMetadata)
	if !ok || meta.AuthorizedTenantID != src.TenantID || meta.RawType != "issue.update" {
		t.Fatalf("unexpected outbox trigger meta: %#v", outboxData[webhook.OutboxTriggerMetaKey])
	}
}

func TestExtractNumericPriorityAndDeclarativeEdgeCases(t *testing.T) {
	t.Parallel()
	if p, ok, err := inbound.ExtractNumericPriority([]byte(`{"priority":7,"tags":["a","b"],"active":true}`)); err != nil || !ok || p != 7 {
		t.Fatalf("ExtractNumericPriority = (%v, %v, %v), want (7, true, nil)", p, ok, err)
	}
	if _, ok, err := inbound.ExtractNumericPriority([]byte(`{"priority":"high"}`)); err != nil || ok {
		t.Fatalf("non-numeric priority should return ok=false, got (%v, %v)", ok, err)
	}
	if _, _, err := inbound.ExtractNumericPriority([]byte(`not-json`)); err == nil {
		t.Fatal("expected error for invalid JSON")
	}

	src := domain.Source{
		ID:              "src_01H2XCEJQTF2NBREXX3VQJHP41",
		SignatureScheme: domain.WebhookSignatureBearer,
		IngestMapping: &domain.SourceIngestMapping{
			Vendor:          domain.WebhookVendorGeneric,
			SourceName:      "ops",
			EventTypeHeader: "X-Custom-Event",
			DetailFields:    map[string]string{"count": "meta.count", "ok": "meta.ok"},
		},
	}
	hdr := http.Header{}
	hdr.Set("X-Custom-Event", "alert")
	body := []byte(`{"id":"sub-1","items":[1,2,3],"meta":{"count":42,"ok":true}}`)
	ev, canonical, err := inbound.NormalizeInboundWebhook(src, hdr, body)
	if err != nil {
		t.Fatalf("NormalizeInboundWebhook: %v", err)
	}
	if canonical != "ops.alert" || ev.Detail["count"] != "42" || ev.Detail["ok"] != "true" {
		t.Fatalf("unexpected normalized event: %+v (canonical=%q)", ev, canonical)
	}
	if got := inbound.CanonicalEventType("  GitHub ", " Push "); got != "github.push" {
		t.Fatalf("CanonicalEventType = %q", got)
	}
	if got := inbound.CanonicalEventType("", "push"); got != "push" {
		t.Fatalf("CanonicalEventType empty source = %q", got)
	}
}
