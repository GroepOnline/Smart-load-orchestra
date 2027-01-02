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

// WebhookConnectorTemplate declaratively routes outbound webhook events to external targets.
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

// WebhookSignatureScheme selects the verification scheme enforced on inbound webhooks.
type WebhookSignatureScheme string

const (
	WebhookSignatureStandardWebhooks WebhookSignatureScheme = "standard_webhooks"
	WebhookSignatureLinear           WebhookSignatureScheme = "linear"
	WebhookSignatureGitHub           WebhookSignatureScheme = "github"
	WebhookSignatureComposio         WebhookSignatureScheme = "composio"
	WebhookSignatureBearer           WebhookSignatureScheme = "bearer"
)

func (s WebhookSignatureScheme) Valid() bool {
	return s == WebhookSignatureStandardWebhooks || s == WebhookSignatureLinear || s == WebhookSignatureGitHub || s == WebhookSignatureComposio || s == WebhookSignatureBearer
}

// WebhookVendor selects a built-in inbound payload normalizer for a Source.
type WebhookVendor string

const (
	WebhookVendorCanonical       WebhookVendor = "canonical"
	WebhookVendorGeneric         WebhookVendor = "generic"
	WebhookVendorLinear          WebhookVendor = "linear"
	WebhookVendorGitHub          WebhookVendor = "github"
	WebhookVendorComposio        WebhookVendor = "composio"
	WebhookVendorChefGroepStatus WebhookVendor = "chefgroep_status"
)

func (v WebhookVendor) Valid() bool {
	return v == WebhookVendorCanonical || v == WebhookVendorGeneric || v == WebhookVendorLinear || v == WebhookVendorGitHub || v == WebhookVendorComposio || v == WebhookVendorChefGroepStatus
}

// SourceIngestMapping declaratively maps vendor webhook payloads into canonical IngestEvent fields.
type SourceIngestMapping struct {
	Vendor          WebhookVendor     `json:"vendor,omitempty"`
	SourceName      string            `json:"source_name,omitempty"`
	EventTypeHeader string            `json:"event_type_header,omitempty"`
	EventTypePath   string            `json:"event_type_path,omitempty"`
	SubjectPath     string            `json:"subject_path,omitempty"`
	LabelPath       string            `json:"label_path,omitempty"`
	MessagePath     string            `json:"message_path,omitempty"`
	TimestampPath   string            `json:"timestamp_path,omitempty"`
	DetailFields    map[string]string `json:"detail_fields,omitempty"`
	StaticLabels    map[string]string `json:"static_labels,omitempty"`
}
