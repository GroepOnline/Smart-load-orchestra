package webhook

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestRenderConnectorPayloadPassThrough(t *testing.T) {
	t.Parallel()
	raw := []byte(`{"id":"evt_1","type":"job.failed","summary":"runner timeout"}`)
	out, err := RenderConnectorPayload(nil, "job.failed", raw)
	if err != nil {
		t.Fatalf("RenderConnectorPayload(nil): %v", err)
	}
	if string(out) != string(raw) {
		t.Fatalf("expected verbatim Standard Webhooks v1 payload, got %s", out)
	}
	out2, err := RenderConnectorPayload(&domain.WebhookConnectorRoute{Kind: domain.WebhookConnectorKindWebhook}, "job.failed", raw)
	if err != nil || string(out2) != string(raw) {
		t.Fatalf("expected verbatim payload for kind=webhook, got %s (err=%v)", out2, err)
	}
}

func TestRenderConnectorPayloadLinearAndComposio(t *testing.T) {
	t.Parallel()
	raw := []byte(`{"id":"evt_42","type":"job.failed","summary":"build worker OOM"}`)

	linBody, err := RenderConnectorPayload(&domain.WebhookConnectorRoute{
		Kind:          domain.WebhookConnectorKindLinear,
		TeamID:        "team-ops-1",
		ProjectID:     "proj-7",
		TitleTemplate: "[{{event_type}}] {{summary}}",
	}, "job.failed", raw)
	if err != nil {
		t.Fatalf("RenderConnectorPayload(linear): %v", err)
	}
	var linDecoded struct {
		Query     string `json:"query"`
		Variables struct {
			Input map[string]string `json:"input"`
		} `json:"variables"`
	}
	if err := json.Unmarshal(linBody, &linDecoded); err != nil {
		t.Fatalf("unmarshal linear payload: %v", err)
	}
	if !strings.Contains(linDecoded.Query, "issueCreate") {
		t.Fatalf("expected issueCreate mutation, got %q", linDecoded.Query)
	}
	if linDecoded.Variables.Input["teamId"] != "team-ops-1" || linDecoded.Variables.Input["projectId"] != "proj-7" {
		t.Fatalf("unexpected linear input: %+v", linDecoded.Variables.Input)
	}
	if linDecoded.Variables.Input["title"] != "[job.failed] build worker OOM" {
		t.Fatalf("unexpected linear title: %q", linDecoded.Variables.Input["title"])
	}

	cmpBody, err := RenderConnectorPayload(&domain.WebhookConnectorRoute{
		Kind:         domain.WebhookConnectorKindComposio,
		Toolkit:      "slack",
		Action:       "SLACK_POST_MESSAGE",
		EntityID:     "ent-ops",
		StaticInputs: map[string]string{"channel": "#ops-alerts"},
	}, "job.failed", raw)
	if err != nil {
		t.Fatalf("RenderConnectorPayload(composio): %v", err)
	}
	var cmpDecoded struct {
		Action   string         `json:"action"`
		Toolkit  string         `json:"toolkit"`
		EntityID string         `json:"entityId"`
		Input    map[string]any `json:"input"`
	}
	if err := json.Unmarshal(cmpBody, &cmpDecoded); err != nil {
		t.Fatalf("unmarshal composio payload: %v", err)
	}
	if cmpDecoded.Action != "SLACK_POST_MESSAGE" || cmpDecoded.Toolkit != "slack" || cmpDecoded.EntityID != "ent-ops" {
		t.Fatalf("unexpected composio envelope: %+v", cmpDecoded)
	}
	if cmpDecoded.Input["channel"] != "#ops-alerts" || cmpDecoded.Input["event_id"] != "evt_42" {
		t.Fatalf("unexpected composio input: %+v", cmpDecoded.Input)
	}
}

func TestWebhookDestinationConnectorValidation(t *testing.T) {
	t.Parallel()
	now := time.Now().UTC()
	base := func(c *domain.WebhookConnectorRoute) *domain.WebhookDestination {
		return &domain.WebhookDestination{
			ID:            "sub_01ARZ3NDEKTSV4RRFFQ69G5FAV",
			SchemaVersion: "1.0",
			Revision:      1,
			CreatedAt:     now,
			UpdatedAt:     now,
			Endpoint:      "https://connector.example.test/hook",
			SecretRefs:    []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FAV"},
			EventTypes:    []string{"job.failed"},
			Connector:     c,
		}
	}
	if err := base(&domain.WebhookConnectorRoute{Kind: domain.WebhookConnectorKindLinear, TeamID: "team-1"}).Validate(); err != nil {
		t.Fatalf("expected valid linear route, got %v", err)
	}
	if err := base(&domain.WebhookConnectorRoute{Kind: domain.WebhookConnectorKindLinear}).Validate(); err == nil {
		t.Fatal("expected error when linear route omits team_id")
	}
	if err := base(&domain.WebhookConnectorRoute{
		Kind:         domain.WebhookConnectorKindComposio,
		Action:       "LINEAR_CREATE_ISSUE",
		StaticInputs: map[string]string{"api_token": "raw-secret"},
	}).Validate(); err == nil {
		t.Fatal("expected error when static_inputs carries raw secret key")
	}
}

func TestRenderConnectorPayloadSinglePassAndReservedStaticInputs(t *testing.T) {
	t.Parallel()
	raw := []byte(`{"id":"evt_99","type":"job.failed","summary":"literal {{event_type}} and {{event_id}}"}`)
	route := &domain.WebhookConnectorRoute{
		Kind:         domain.WebhookConnectorKindLinear,
		TeamID:       "team-ops-1",
		BodyTemplate: "event={{event_type}} payload={{payload}}",
	}
	var baseline string
	for i := range 20 {
		out, err := RenderConnectorPayload(route, "job.failed", raw)
		if err != nil {
			t.Fatalf("iteration %d: RenderConnectorPayload: %v", i, err)
		}
		var decoded struct {
			Variables struct {
				Input map[string]string `json:"input"`
			} `json:"variables"`
		}
		if err := json.Unmarshal(out, &decoded); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		desc := decoded.Variables.Input["description"]
		if !strings.Contains(desc, "literal {{event_type}} and {{event_id}}") {
			t.Fatalf("payload placeholders were rewritten in iteration %d: %q", i, desc)
		}
		if i == 0 {
			baseline = desc
		} else if desc != baseline {
			t.Fatalf("non-deterministic template render: %q vs %q", desc, baseline)
		}
	}

	for _, key := range []string{"event_type", "event_id"} {
		_, err := RenderConnectorPayload(&domain.WebhookConnectorRoute{
			Kind:         domain.WebhookConnectorKindComposio,
			Action:       "SLACK_POST_MESSAGE",
			StaticInputs: map[string]string{key: "override"},
		}, "job.failed", raw)
		if err == nil || !strings.Contains(err.Error(), "reserved key") {
			t.Fatalf("expected reserved key error for %q, got %v", key, err)
		}
	}
}
