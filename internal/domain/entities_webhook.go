package domain

// WebhookAuthMode selects outbound authentication for a WebhookDestination.
type WebhookAuthMode string

const (
	WebhookAuthModeClientCredentials WebhookAuthMode = "client_credentials"
	WebhookAuthModePrivateKeyJWT     WebhookAuthMode = "private_key_jwt"
	WebhookAuthModeStaticBearer      WebhookAuthMode = "static_bearer"
)

// WebhookAuth configures optional OAuth 2.1 or static Bearer authentication for outbound webhooks.
type WebhookAuth struct {
	Mode                   WebhookAuthMode `json:"mode"`
	TokenURL               string          `json:"token_url,omitempty"`
	ClientID               string          `json:"client_id,omitempty"`
	ClientSecretRef        string          `json:"client_secret_ref,omitempty"`
	ClientSecretAuthMethod string          `json:"client_secret_auth_method,omitempty"`
	PrivateKeyRef          string          `json:"private_key_ref,omitempty"`
	KeyID                  string          `json:"key_id,omitempty"`
	Audience               string          `json:"audience,omitempty"`
	Resource               string          `json:"resource,omitempty"`
	Scope                  string          `json:"scope,omitempty"`
	TokenRef               string          `json:"token_ref,omitempty"`
}

// WebhookConnectorKind selects an optional outbound connector routing template.
type WebhookConnectorKind string

const (
	WebhookConnectorKindGeneric  WebhookConnectorKind = "generic"
	WebhookConnectorKindLinear   WebhookConnectorKind = "linear"
	WebhookConnectorKindComposio WebhookConnectorKind = "composio"
)

// WebhookConnectorTemplate declaratively routes outbound webhook events.
type WebhookConnectorTemplate struct {
	Kind      WebhookConnectorKind `json:"kind"`
	Action    string               `json:"action,omitempty"`
	Target    map[string]string    `json:"target,omitempty"`
	FieldMap  map[string]string    `json:"field_map,omitempty"`
	DedupeKey string               `json:"dedupe_key,omitempty"`
}

// WebhookDestination subscribes to event types (sub_).
type WebhookDestination struct {
	Envelope
	Endpoint      string                    `json:"endpoint"`
	SecretRefs    []string                  `json:"secret_refs"`
	EventTypes    []string                  `json:"event_types"`
	Auth          *WebhookAuth              `json:"auth,omitempty"`
	Headers       map[string]string         `json:"headers,omitempty"`
	SecretHeaders map[string]string         `json:"secret_headers,omitempty"`
	Connector     *WebhookConnectorTemplate `json:"connector,omitempty"`
}

// WebhookSignatureScheme selects inbound webhook signature verification for a Source.
type WebhookSignatureScheme string

const (
	WebhookSignatureStandardWebhooks WebhookSignatureScheme = "standard_webhooks"
	WebhookSignatureLinear           WebhookSignatureScheme = "linear"
	WebhookSignatureGitHub           WebhookSignatureScheme = "github"
	WebhookSignatureComposio         WebhookSignatureScheme = "composio"
	WebhookSignatureChefGroepStatus  WebhookSignatureScheme = "chefgroep_status"
	WebhookSignatureBearer           WebhookSignatureScheme = "bearer"
)

func (s WebhookSignatureScheme) Valid() bool {
	return s == WebhookSignatureStandardWebhooks || s == WebhookSignatureLinear || s == WebhookSignatureGitHub || s == WebhookSignatureComposio || s == WebhookSignatureChefGroepStatus || s == WebhookSignatureBearer
}

// SourceIngestProvider selects a built-in vendor payload normalizer or custom mapping.
type SourceIngestProvider string

const (
	SourceIngestProviderCanonical       SourceIngestProvider = "canonical"
	SourceIngestProviderLinear          SourceIngestProvider = "linear"
	SourceIngestProviderGitHub          SourceIngestProvider = "github"
	SourceIngestProviderComposio        SourceIngestProvider = "composio"
	SourceIngestProviderChefGroepStatus SourceIngestProvider = "chefgroep_status"
	SourceIngestProviderCustom          SourceIngestProvider = "custom"
)

func (p SourceIngestProvider) Valid() bool {
	return p == SourceIngestProviderCanonical || p == SourceIngestProviderLinear || p == SourceIngestProviderGitHub || p == SourceIngestProviderComposio || p == SourceIngestProviderChefGroepStatus || p == SourceIngestProviderCustom
}

// SourceIngestMapping declaratively maps vendor webhook payloads into canonical IngestEvent fields.
type SourceIngestMapping struct {
	Provider        SourceIngestProvider `json:"provider,omitempty"`
	DefaultSource   string               `json:"default_source,omitempty"`
	EventTypePath   string               `json:"event_type_path,omitempty"`
	EventTypeHeader string               `json:"event_type_header,omitempty"`
	EventTypeMap    map[string]string    `json:"event_type_map,omitempty"`
	SubjectPath     string               `json:"subject_path,omitempty"`
	LabelPath       string               `json:"label_path,omitempty"`
	MessagePath     string               `json:"message_path,omitempty"`
	TimestampPath   string               `json:"timestamp_path,omitempty"`
	DetailFields    map[string]string    `json:"detail_fields,omitempty"`
}

// EffectiveSecretRefs returns active signing secret_refs for a Source.
func (s Source) EffectiveSecretRefs() []string {
	if len(s.SecretRefs) > 0 {
		return append([]string(nil), s.SecretRefs...)
	}
	if s.SecretRef != "" {
		return []string{s.SecretRef}
	}
	return nil
}
