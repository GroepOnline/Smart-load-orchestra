package webhook

import (
	"context"
	"encoding/json"
	"io"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestRenderConnectorPayloadAndSignedRequest(t *testing.T) {
	t.Parallel()
	rawEvent := []byte(`{"id":"evt_1","type":"job.failed","data":{"job_id":"job_99","reason":"oom"}}`)

	// Generic / nil connector preserves payload verbatim.
	unchanged, err := renderConnectorPayload(Delivery{
		ID:        "evt_1",
		EventType: "job.failed",
		Payload:   rawEvent,
	})
	if err != nil {
		t.Fatalf("renderConnectorPayload(nil): %v", err)
	}
	if string(unchanged) != string(rawEvent) {
		t.Fatalf("expected raw payload unchanged, got %s", unchanged)
	}

	// Linear/Composio connector renders declarative routing envelope and signs exact bytes.
	del := Delivery{
		ID:         "evt_1",
		Endpoint:   "https://connector.example/hook",
		EventType:  "job.failed",
		Payload:    rawEvent,
		SecretRefs: []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FAV"},
		Connector: &domain.WebhookConnectorTemplate{
			Kind:      domain.WebhookConnectorKindLinear,
			Action:    "issue.upsert",
			Target:    map[string]string{"team_id": "team-ops"},
			FieldMap:  map[string]string{"title": "{{event.type}}: {{data.job_id}}", "reason": "{{data.reason}}"},
			DedupeKey: "job:{{data.job_id}}",
		},
	}
	req, err := signedRequest(
		context.Background(),
		func(_ context.Context, _ []string) ([]string, error) {
			return []string{"whsec_dGVzdC1zZWNyZXQtMTIzNDU2Nzg5MDEyMzQ1Njc4OTA="}, nil
		},
		func() time.Time { return time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC) },
		del,
		nil,
		"",
	)
	if err != nil {
		t.Fatalf("signedRequest: %v", err)
	}
	body, err := io.ReadAll(req.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	var env connectorEnvelope
	if err := json.Unmarshal(body, &env); err != nil {
		t.Fatalf("unmarshal connector envelope: %v", err)
	}
	if env.Connector != "linear" || env.Action != "issue.upsert" || env.DedupeKey != "job:job_99" {
		t.Fatalf("unexpected connector envelope header: %+v", env)
	}
	if env.Target["team_id"] != "team-ops" {
		t.Fatalf("unexpected target: %+v", env.Target)
	}
	if env.Fields["title"] != "job.failed: job_99" || env.Fields["reason"] != "oom" {
		t.Fatalf("unexpected rendered fields: %+v", env.Fields)
	}
	if req.Header.Get("webhook-signature") == "" {
		t.Fatal("expected webhook-signature header over rendered connector payload")
	}
}

func TestConnectorTemplateHelpers(t *testing.T) {
	t.Parallel()

	if got := cloneWebhookConnector(nil); got != nil {
		t.Fatalf("expected nil clone, got %+v", got)
	}
	orig := &domain.WebhookConnectorTemplate{
		Kind:      domain.WebhookConnectorKindComposio,
		Action:    "LINEAR_CREATE_ISSUE",
		Target:    map[string]string{"team_id": "t1"},
		FieldMap:  map[string]string{"title": "{{data.title}}"},
		DedupeKey: "k1",
	}
	cloned := cloneWebhookConnector(orig)
	cloned.Target["team_id"] = "mutated"
	cloned.FieldMap["title"] = "mutated"
	if orig.Target["team_id"] != "t1" || orig.FieldMap["title"] != "{{data.title}}" {
		t.Fatalf("clone mutated original: %+v", orig)
	}

	if got := string(rawOrEmptyObject(nil)); got != `{}` {
		t.Fatalf("expected empty object for nil raw, got %s", got)
	}
	if got := string(rawOrEmptyObject([]byte(`{not-json`))); got != `{}` {
		t.Fatalf("expected empty object for invalid json, got %s", got)
	}
	if got := string(rawOrEmptyObject([]byte(`{"ok":true}`))); got != `{"ok":true}` {
		t.Fatalf("expected valid json preserved, got %s", got)
	}

	fields := flattenEventPayload("evt_2", "job.done", []byte(`{"id":"","type":"","ok":true,"fail":false,"count":1500000,"nested":{"x":1},"data":{"retries":3,"active":true,"bytes":1000000000}}`))
	if fields["event.id"] != "evt_2" || fields["event.type"] != "job.done" {
		t.Fatalf("expected empty payload id/type not to overwrite delivery metadata, got %+v", fields)
	}
	if fields["event.ok"] != "true" || fields["event.fail"] != "false" || fields["event.count"] != "1500000" {
		t.Fatalf("unexpected flattened scalars: %+v", fields)
	}
	if _, exists := fields["event.nested"]; exists {
		t.Fatalf("expected non-scalar nested object skipped: %+v", fields)
	}
	if fields["data.retries"] != "3" || fields["data.active"] != "true" || fields["data.bytes"] != "1000000000" {
		t.Fatalf("unexpected flattened data scalars: %+v", fields)
	}
	if got := renderTemplateString("unclosed {{data.retries", fields); got != "unclosed {{data.retries" {
		t.Fatalf("expected unclosed template literal preserved, got %q", got)
	}
	if got := renderTemplateString("missing {{data.unknown}}!", fields); got != "missing !" {
		t.Fatalf("expected missing key replaced with empty string, got %q", got)
	}
}
