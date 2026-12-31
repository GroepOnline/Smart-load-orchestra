package domain_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/santhosh-tekuri/jsonschema/v6"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func baseWebhookDestination() domain.WebhookDestination {
	now := time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC)
	return domain.WebhookDestination{
		ID:            "sub_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		SchemaVersion: "1.0",
		Revision:      1,
		CreatedAt:     now,
		UpdatedAt:     now,
		Endpoint:      "https://receiver.example.com/webhooks/orchestra",
		SecretRefs:    []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FAV"},
		EventTypes:    []string{"job.completed"},
	}
}

func TestWebhookDestinationValidateAuthAndHeaders(t *testing.T) {
	t.Parallel()

	t.Run("hmac_only_remains_valid", func(t *testing.T) {
		t.Parallel()
		d := baseWebhookDestination()
		if err := d.Validate(); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("valid_client_credentials_with_headers", func(t *testing.T) {
		t.Parallel()
		d := baseWebhookDestination()
		d.Auth = &domain.WebhookAuth{
			Mode:                   domain.WebhookAuthModeClientCredentials,
			TokenURL:               "https://auth.example.com/oauth/token",
			ClientID:               "orch-relay",
			ClientSecretRef:        "sec_01ARZ3NDEKTSV4RRFFQ69G5FAW",
			ClientSecretAuthMethod: "client_secret_basic",
			Resource:               "https://receiver.example.com",
			Scope:                  "webhooks:write",
		}
		d.Headers = map[string]string{"X-Tenant": "groeponline"}
		d.SecretHeaders = map[string]string{"X-API-Key": "sec_01ARZ3NDEKTSV4RRFFQ69G5FAX"}
		if err := d.Validate(); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("valid_private_key_jwt", func(t *testing.T) {
		t.Parallel()
		d := baseWebhookDestination()
		d.Auth = &domain.WebhookAuth{
			Mode:          domain.WebhookAuthModePrivateKeyJWT,
			TokenURL:      "https://auth.example.com/oauth/token",
			ClientID:      "orch-relay",
			PrivateKeyRef: "sec_01ARZ3NDEKTSV4RRFFQ69G5FAW",
			KeyID:         "key-1",
			Audience:      "https://auth.example.com/oauth/token",
		}
		if err := d.Validate(); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("valid_static_bearer", func(t *testing.T) {
		t.Parallel()
		d := baseWebhookDestination()
		d.Auth = &domain.WebhookAuth{
			Mode:     domain.WebhookAuthModeStaticBearer,
			TokenRef: "sec_01ARZ3NDEKTSV4RRFFQ69G5FAW",
		}
		if err := d.Validate(); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	invalidCases := []struct {
		name   string
		mutate func(*domain.WebhookDestination)
	}{
		{
			name: "non_https_token_url",
			mutate: func(d *domain.WebhookDestination) {
				d.Auth = &domain.WebhookAuth{
					Mode:            domain.WebhookAuthModeClientCredentials,
					TokenURL:        "http://auth.example.com/oauth/token",
					ClientID:        "orch",
					ClientSecretRef: "sec_01ARZ3NDEKTSV4RRFFQ69G5FAW",
				}
			},
		},
		{
			name: "reserved_authorization_header",
			mutate: func(d *domain.WebhookDestination) {
				d.Headers = map[string]string{"Authorization": "Bearer nope"}
			},
		},
		{
			name: "reserved_webhook_signature_header",
			mutate: func(d *domain.WebhookDestination) {
				d.SecretHeaders = map[string]string{"Webhook-Signature": "sec_01ARZ3NDEKTSV4RRFFQ69G5FAW"}
			},
		},
		{
			name: "duplicate_case_insensitive_headers",
			mutate: func(d *domain.WebhookDestination) {
				d.Headers = map[string]string{"X-Api-Key": "plain"}
				d.SecretHeaders = map[string]string{"x-api-key": "sec_01ARZ3NDEKTSV4RRFFQ69G5FAW"}
			},
		},
		{
			name: "crlf_in_header_value",
			mutate: func(d *domain.WebhookDestination) {
				d.Headers = map[string]string{"X-Env": "prod\r\nX-Injected: yes"}
			},
		},
		{
			name: "non_secret_ref_in_secret_headers",
			mutate: func(d *domain.WebhookDestination) {
				d.SecretHeaders = map[string]string{"X-API-Key": "raw-api-key-not-a-ref"}
			},
		},
		{
			name: "static_bearer_with_token_url",
			mutate: func(d *domain.WebhookDestination) {
				d.Auth = &domain.WebhookAuth{
					Mode:     domain.WebhookAuthModeStaticBearer,
					TokenRef: "sec_01ARZ3NDEKTSV4RRFFQ69G5FAW",
					TokenURL: "https://auth.example.com/oauth/token",
				}
			},
		},
		{
			name: "header_size_exceeds_limit",
			mutate: func(d *domain.WebhookDestination) {
				d.Headers = map[string]string{"X-Big": strings.Repeat("a", domain.MaxWebhookHeadersBytes)}
			},
		},
		{
			name: "crlf_in_auth_field",
			mutate: func(d *domain.WebhookDestination) {
				d.Auth = &domain.WebhookAuth{
					Mode:     domain.WebhookAuthModeStaticBearer,
					TokenRef: "sec_01ARZ3NDEKTSV4RRFFQ69G5FAW\r\n",
				}
			},
		},
		{
			name: "invalid_auth_mode",
			mutate: func(d *domain.WebhookDestination) {
				d.Auth = &domain.WebhookAuth{Mode: "basic"}
			},
		},
		{
			name: "client_credentials_empty_token_url",
			mutate: func(d *domain.WebhookDestination) {
				d.Auth = &domain.WebhookAuth{
					Mode:            domain.WebhookAuthModeClientCredentials,
					ClientID:        "orch",
					ClientSecretRef: "sec_01ARZ3NDEKTSV4RRFFQ69G5FAW",
				}
			},
		},
		{
			name: "client_credentials_empty_client_id",
			mutate: func(d *domain.WebhookDestination) {
				d.Auth = &domain.WebhookAuth{
					Mode:            domain.WebhookAuthModeClientCredentials,
					TokenURL:        "https://auth.example.com/oauth/token",
					ClientSecretRef: "sec_01ARZ3NDEKTSV4RRFFQ69G5FAW",
				}
			},
		},
		{
			name: "client_credentials_invalid_secret_ref",
			mutate: func(d *domain.WebhookDestination) {
				d.Auth = &domain.WebhookAuth{
					Mode:            domain.WebhookAuthModeClientCredentials,
					TokenURL:        "https://auth.example.com/oauth/token",
					ClientID:        "orch",
					ClientSecretRef: "not-a-secret-ref",
				}
			},
		},
		{
			name: "client_credentials_invalid_auth_method",
			mutate: func(d *domain.WebhookDestination) {
				d.Auth = &domain.WebhookAuth{
					Mode:                   domain.WebhookAuthModeClientCredentials,
					TokenURL:               "https://auth.example.com/oauth/token",
					ClientID:               "orch",
					ClientSecretRef:        "sec_01ARZ3NDEKTSV4RRFFQ69G5FAW",
					ClientSecretAuthMethod: "client_secret_jwt",
				}
			},
		},
		{
			name: "client_credentials_forbidden_fields",
			mutate: func(d *domain.WebhookDestination) {
				d.Auth = &domain.WebhookAuth{
					Mode:            domain.WebhookAuthModeClientCredentials,
					TokenURL:        "https://auth.example.com/oauth/token",
					ClientID:        "orch",
					ClientSecretRef: "sec_01ARZ3NDEKTSV4RRFFQ69G5FAW",
					PrivateKeyRef:   "sec_01ARZ3NDEKTSV4RRFFQ69G5FAX",
				}
			},
		},
		{
			name: "private_key_jwt_non_https_token_url",
			mutate: func(d *domain.WebhookDestination) {
				d.Auth = &domain.WebhookAuth{
					Mode:          domain.WebhookAuthModePrivateKeyJWT,
					TokenURL:      "http://auth.example.com/oauth/token",
					ClientID:      "orch",
					PrivateKeyRef: "sec_01ARZ3NDEKTSV4RRFFQ69G5FAW",
				}
			},
		},
		{
			name: "private_key_jwt_empty_client_id",
			mutate: func(d *domain.WebhookDestination) {
				d.Auth = &domain.WebhookAuth{
					Mode:          domain.WebhookAuthModePrivateKeyJWT,
					TokenURL:      "https://auth.example.com/oauth/token",
					PrivateKeyRef: "sec_01ARZ3NDEKTSV4RRFFQ69G5FAW",
				}
			},
		},
		{
			name: "private_key_jwt_invalid_key_ref",
			mutate: func(d *domain.WebhookDestination) {
				d.Auth = &domain.WebhookAuth{
					Mode:          domain.WebhookAuthModePrivateKeyJWT,
					TokenURL:      "https://auth.example.com/oauth/token",
					ClientID:      "orch",
					PrivateKeyRef: "raw-pem",
				}
			},
		},
		{
			name: "private_key_jwt_forbidden_fields",
			mutate: func(d *domain.WebhookDestination) {
				d.Auth = &domain.WebhookAuth{
					Mode:            domain.WebhookAuthModePrivateKeyJWT,
					TokenURL:        "https://auth.example.com/oauth/token",
					ClientID:        "orch",
					PrivateKeyRef:   "sec_01ARZ3NDEKTSV4RRFFQ69G5FAW",
					ClientSecretRef: "sec_01ARZ3NDEKTSV4RRFFQ69G5FAX",
				}
			},
		},
		{
			name: "static_bearer_invalid_token_ref",
			mutate: func(d *domain.WebhookDestination) {
				d.Auth = &domain.WebhookAuth{
					Mode:     domain.WebhookAuthModeStaticBearer,
					TokenRef: "raw-bearer-token",
				}
			},
		},
		{
			name: "too_many_headers",
			mutate: func(d *domain.WebhookDestination) {
				d.Headers = make(map[string]string, domain.MaxWebhookHeaders+1)
				for i := 0; i <= domain.MaxWebhookHeaders; i++ {
					d.Headers["X-Header-"+strings.Repeat("a", i+1)] = "v"
				}
			},
		},
		{
			name: "invalid_header_name_chars",
			mutate: func(d *domain.WebhookDestination) {
				d.Headers = map[string]string{"X Bad Header": "v"}
			},
		},
		{
			name: "reserved_transfer_encoding_header",
			mutate: func(d *domain.WebhookDestination) {
				d.Headers = map[string]string{"Transfer-Encoding": "chunked"}
			},
		},
		{
			name: "reserved_trailer_header",
			mutate: func(d *domain.WebhookDestination) {
				d.SecretHeaders = map[string]string{"Trailer": "sec_01ARZ3NDEKTSV4RRFFQ69G5FAW"}
			},
		},
	}

	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			d := baseWebhookDestination()
			tc.mutate(&d)
			if err := d.Validate(); err == nil {
				t.Fatalf("expected validation error for %s, got nil", tc.name)
			}
		})
	}
}

func TestWebhookDestinationJSONSchemaContract(t *testing.T) {
	t.Parallel()
	schemaPath := filepath.Join("..", "..", "schemas", "webhook-destination.schema.json")
	rawSchema, err := os.ReadFile(schemaPath)
	if err != nil {
		t.Fatalf("read schema: %v", err)
	}
	var doc any
	if err := json.Unmarshal(rawSchema, &doc); err != nil {
		t.Fatalf("unmarshal schema: %v", err)
	}
	c := jsonschema.NewCompiler()
	if err := c.AddResource(schemaPath, doc); err != nil {
		t.Fatalf("AddResource: %v", err)
	}
	sch, err := c.Compile(schemaPath)
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}

	d := baseWebhookDestination()
	d.Auth = &domain.WebhookAuth{
		Mode:            domain.WebhookAuthModeClientCredentials,
		TokenURL:        "https://auth.example.com/oauth/token",
		ClientID:        "orch",
		ClientSecretRef: "sec_01ARZ3NDEKTSV4RRFFQ69G5FAW",
	}
	d.Headers = map[string]string{"X-Env": "prod"}
	d.SecretHeaders = map[string]string{"X-API-Key": "sec_01ARZ3NDEKTSV4RRFFQ69G5FAX"}
	rawValid, _ := json.Marshal(d)
	var validObj any
	_ = json.Unmarshal(rawValid, &validObj)
	if err := sch.Validate(validObj); err != nil {
		t.Fatalf("expected valid WebhookDestination to pass schema, got: %v", err)
	}

	// Unknown nested auth field must be rejected by additionalProperties: false.
	validMap := validObj.(map[string]any)
	validMap["auth"].(map[string]any)["client_secret"] = "plaintext-secret"
	if err := sch.Validate(validMap); err == nil {
		t.Fatalf("expected schema to reject unknown auth.client_secret field")
	}
}

func TestValidateResolvedWebhookHeadersSize(t *testing.T) {
	t.Parallel()

	t.Run("within_budget", func(t *testing.T) {
		t.Parallel()
		err := domain.ValidateResolvedWebhookHeadersSize(
			map[string]string{"X-Env": "prod"},
			map[string]string{"X-API-Key": strings.Repeat("k", 100)},
		)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("resolved_secret_exceeds_budget", func(t *testing.T) {
		t.Parallel()
		err := domain.ValidateResolvedWebhookHeadersSize(
			map[string]string{"X-Env": "prod"},
			map[string]string{"X-API-Key": strings.Repeat("s", domain.MaxWebhookHeadersBytes)},
		)
		if err == nil {
			t.Fatalf("expected error when resolved secret header exceeds %d bytes", domain.MaxWebhookHeadersBytes)
		}
	})
}

func TestWebhookDestinationValidateConnector(t *testing.T) {
	t.Parallel()

	validCases := []struct {
		name      string
		connector *domain.WebhookConnectorRoute
	}{
		{name: "default_webhook_kind", connector: &domain.WebhookConnectorRoute{Kind: domain.WebhookConnectorKindWebhook}},
		{name: "empty_kind", connector: &domain.WebhookConnectorRoute{}},
		{name: "linear_valid", connector: &domain.WebhookConnectorRoute{Kind: domain.WebhookConnectorKindLinear, TeamID: "team-1", ProjectID: "proj-1"}},
		{
			name: "composio_valid_with_static_inputs",
			connector: &domain.WebhookConnectorRoute{
				Kind:     domain.WebhookConnectorKindComposio,
				Action:   "SLACK_POST_MESSAGE",
				Toolkit:  "slack",
				EntityID: "ent-1",
				StaticInputs: map[string]string{
					"channel":         "#ops",
					"max_tokens":      "512",
					"tokenizer_model": "cl100k_base",
					"author":          "orchestra",
				},
			},
		},
	}
	for _, tc := range validCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			d := baseWebhookDestination()
			d.Connector = tc.connector
			if err := d.Validate(); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}

	tooManyInputs := make(map[string]string, domain.MaxWebhookConnectorStaticInputs+1)
	for i := range domain.MaxWebhookConnectorStaticInputs + 1 {
		tooManyInputs[strings.Repeat("k", i+1)] = "v"
	}

	invalidCases := []struct {
		name      string
		connector *domain.WebhookConnectorRoute
	}{
		{name: "crlf_in_team_id", connector: &domain.WebhookConnectorRoute{Kind: domain.WebhookConnectorKindLinear, TeamID: "team-1\r\n"}},
		{name: "linear_missing_team_id", connector: &domain.WebhookConnectorRoute{Kind: domain.WebhookConnectorKindLinear}},
		{name: "composio_missing_action", connector: &domain.WebhookConnectorRoute{Kind: domain.WebhookConnectorKindComposio}},
		{name: "invalid_kind", connector: &domain.WebhookConnectorRoute{Kind: "pagerduty"}},
		{name: "too_many_static_inputs", connector: &domain.WebhookConnectorRoute{Kind: domain.WebhookConnectorKindComposio, Action: "ACT", StaticInputs: tooManyInputs}},
		{name: "empty_static_input_key", connector: &domain.WebhookConnectorRoute{Kind: domain.WebhookConnectorKindComposio, Action: "ACT", StaticInputs: map[string]string{"  ": "val"}}},
		{name: "secret_static_input_key", connector: &domain.WebhookConnectorRoute{Kind: domain.WebhookConnectorKindComposio, Action: "ACT", StaticInputs: map[string]string{"api_token": "raw"}}},
		{name: "secret_static_input_hyphen_api_key", connector: &domain.WebhookConnectorRoute{Kind: domain.WebhookConnectorKindComposio, Action: "ACT", StaticInputs: map[string]string{"x-api-key": "raw"}}},
		{name: "secret_static_input_compact_apikey", connector: &domain.WebhookConnectorRoute{Kind: domain.WebhookConnectorKindComposio, Action: "ACT", StaticInputs: map[string]string{"apikey": "raw"}}},
		{name: "secret_static_input_private_key", connector: &domain.WebhookConnectorRoute{Kind: domain.WebhookConnectorKindComposio, Action: "ACT", StaticInputs: map[string]string{"private_key": "raw"}}},
		{name: "secret_static_input_auth", connector: &domain.WebhookConnectorRoute{Kind: domain.WebhookConnectorKindComposio, Action: "ACT", StaticInputs: map[string]string{"auth": "raw"}}},
		{name: "reserved_static_input_event_type", connector: &domain.WebhookConnectorRoute{Kind: domain.WebhookConnectorKindComposio, Action: "ACT", StaticInputs: map[string]string{"event_type": "custom"}}},
		{name: "reserved_static_input_event_id", connector: &domain.WebhookConnectorRoute{Kind: domain.WebhookConnectorKindComposio, Action: "ACT", StaticInputs: map[string]string{"event_id": "evt_override"}}},
	}
	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			d := baseWebhookDestination()
			d.Connector = tc.connector
			if err := d.Validate(); err == nil {
				t.Fatalf("expected validation error for %s", tc.name)
			}
		})
	}
}
