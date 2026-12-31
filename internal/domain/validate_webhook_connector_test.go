package domain_test

import (
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/santhosh-tekuri/jsonschema/v6"
)

func TestWebhookDestinationValidateConnectorTemplates(t *testing.T) {
	t.Parallel()

	t.Run("valid_linear_and_composio_and_generic", func(t *testing.T) {
		t.Parallel()
		for _, conn := range []*domain.WebhookConnectorTemplate{
			{Kind: domain.WebhookConnectorKindGeneric},
			{
				Kind:      domain.WebhookConnectorKindLinear,
				Action:    "issue.upsert",
				Target:    map[string]string{"team_id": "team-1"},
				FieldMap:  map[string]string{"title": "{{event.type}}", "summary": "{{data.message}}"},
				DedupeKey: "orchestra:{{event.id}}",
			},
			{
				Kind:      domain.WebhookConnectorKindComposio,
				Action:    "tracker_create_issue",
				Target:    map[string]string{"connected_account_id": "acct-1"},
				FieldMap:  map[string]string{"title": "{{event.type}}"},
				DedupeKey: "{{event.type}}:{{data.job_id}}",
			},
		} {
			d := baseWebhookDestination()
			d.Connector = conn
			if err := d.Validate(); err != nil {
				t.Fatalf("expected valid connector %+v, got %v", conn, err)
			}
		}
	})

	invalidCases := []struct {
		name string
		conn *domain.WebhookConnectorTemplate
	}{
		{name: "unknown_kind", conn: &domain.WebhookConnectorTemplate{Kind: "slack", Action: "post"}},
		{name: "linear_missing_action", conn: &domain.WebhookConnectorTemplate{Kind: domain.WebhookConnectorKindLinear}},
		{name: "composio_missing_action", conn: &domain.WebhookConnectorTemplate{Kind: domain.WebhookConnectorKindComposio}},
		{name: "invalid_action_chars", conn: &domain.WebhookConnectorTemplate{Kind: domain.WebhookConnectorKindLinear, Action: "mutation { deleteAll }"}},
		{name: "dedupe_key_crlf", conn: &domain.WebhookConnectorTemplate{Kind: domain.WebhookConnectorKindLinear, Action: "issue.upsert", DedupeKey: "a\nb"}},
		{name: "target_invalid_key", conn: &domain.WebhookConnectorTemplate{Kind: domain.WebhookConnectorKindLinear, Action: "issue.upsert", Target: map[string]string{"bad key": "1"}}},
		{name: "field_map_crlf", conn: &domain.WebhookConnectorTemplate{Kind: domain.WebhookConnectorKindComposio, Action: "act", FieldMap: map[string]string{"title": "a\r\nb"}}},
		{name: "target_oversized", conn: &domain.WebhookConnectorTemplate{Kind: domain.WebhookConnectorKindLinear, Action: "issue.upsert", Target: map[string]string{"k": strings.Repeat("x", domain.MaxWebhookConnectorTemplateBytes+1)}}},
	}

	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			d := baseWebhookDestination()
			d.Connector = tc.conn
			if err := d.Validate(); err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
	}
}

func TestWebhookDestinationConnectorJSONSchemaContract(t *testing.T) {
	t.Parallel()
	schemaPath := filepath.Join("..", "..", "schemas", "webhook-destination.schema.json")
	c := jsonschema.NewCompiler()
	schema, err := c.Compile(schemaPath)
	if err != nil {
		t.Fatalf("compile schema: %v", err)
	}
	d := baseWebhookDestination()
	d.Connector = &domain.WebhookConnectorTemplate{
		Kind:      domain.WebhookConnectorKindComposio,
		Action:    "incident.upsert",
		Target:    map[string]string{"connected_account_id": "acct-42"},
		FieldMap:  map[string]string{"title": "{{event.type}}"},
		DedupeKey: "{{event.id}}",
	}
	raw, err := json.Marshal(d)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var doc any
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if err := schema.Validate(doc); err != nil {
		t.Fatalf("connector WebhookDestination failed JSON schema validation: %v", err)
	}
}
