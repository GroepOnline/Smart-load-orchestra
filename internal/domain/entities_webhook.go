package domain

// WebhookAuthMode selects outbound authentication for a WebhookDestination.
type WebhookAuthMode string

const (
	// WebhookAuthModeClientCredentials exchanges a client secret at an OAuth 2.1 token endpoint.
	WebhookAuthModeClientCredentials WebhookAuthMode = "client_credentials"
	// WebhookAuthModePrivateKeyJWT authenticates at an OAuth 2.1 token endpoint using a signed JWT assertion.
	WebhookAuthModePrivateKeyJWT WebhookAuthMode = "private_key_jwt"
	// WebhookAuthModeStaticBearer attaches a static bearer token resolved from a SecretRef.
	WebhookAuthModeStaticBearer WebhookAuthMode = "static_bearer"
)

// WebhookAuth configures optional OAuth 2.1 or static Bearer authentication
// for outbound webhook deliveries using SecretRef identifiers.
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

// WebhookConnectorKind identifies optional dynamic connector routing on a
// WebhookDestination. Empty or "webhook" preserves Standard Webhooks v1 pass-through.
type WebhookConnectorKind string

const (
	WebhookConnectorKindWebhook  WebhookConnectorKind = "webhook"
	WebhookConnectorKindLinear   WebhookConnectorKind = "linear"
	WebhookConnectorKindComposio WebhookConnectorKind = "composio"
)

// WebhookConnectorRoute configures optional dynamic payload routing for
// outbound webhook deliveries targeting Linear or Composio workflows.
// Credentials must always be supplied via WebhookAuth or SecretHeaders
// (SecretRef identifiers), never inside routing templates.
type WebhookConnectorRoute struct {
	Kind          WebhookConnectorKind `json:"kind"`
	Action        string               `json:"action,omitempty"`
	TeamID        string               `json:"team_id,omitempty"`
	ProjectID     string               `json:"project_id,omitempty"`
	Toolkit       string               `json:"toolkit,omitempty"`
	EntityID      string               `json:"entity_id,omitempty"`
	TitleTemplate string               `json:"title_template,omitempty"`
	BodyTemplate  string               `json:"body_template,omitempty"`
	StaticInputs  map[string]string    `json:"static_inputs,omitempty"`
}

// WebhookDestination subscribes to event types (sub_).
type WebhookDestination struct {
	Envelope
	Endpoint      string                 `json:"endpoint"`
	SecretRefs    []string               `json:"secret_refs"`
	EventTypes    []string               `json:"event_types"`
	Auth          *WebhookAuth           `json:"auth,omitempty"`
	Headers       map[string]string      `json:"headers,omitempty"`
	SecretHeaders map[string]string      `json:"secret_headers,omitempty"`
	Connector     *WebhookConnectorRoute `json:"connector,omitempty"`
}
