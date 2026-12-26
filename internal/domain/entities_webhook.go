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

// WebhookDestination subscribes to event types (sub_).
type WebhookDestination struct {
	Envelope
	Endpoint      string            `json:"endpoint"`
	SecretRefs    []string          `json:"secret_refs"`
	EventTypes    []string          `json:"event_types"`
	Auth          *WebhookAuth      `json:"auth,omitempty"`
	Headers       map[string]string `json:"headers,omitempty"`
	SecretHeaders map[string]string `json:"secret_headers,omitempty"`
}
