package domain

import (
	"fmt"
	"net/url"
	"strings"
)

const (
	// MaxWebhookHeaders bounds the combined number of static and secret custom
	// headers permitted on a WebhookDestination.
	MaxWebhookHeaders = 16
	// MaxWebhookHeadersBytes bounds the combined header name and value bytes
	// permitted on a WebhookDestination.
	MaxWebhookHeadersBytes = 8192
	// MaxWebhookConnectorTargetEntries bounds connector target map entries.
	MaxWebhookConnectorTargetEntries = 16
	// MaxWebhookConnectorFieldMapEntries bounds connector field_map entries.
	MaxWebhookConnectorFieldMapEntries = 32
	// MaxWebhookConnectorTemplateBytes bounds serialized connector target/field_map bytes.
	MaxWebhookConnectorTemplateBytes = 4096
)

var reservedWebhookHeaders = map[string]struct{}{
	"host":              {},
	"content-length":    {},
	"content-type":      {},
	"transfer-encoding": {},
	"trailer":           {},
	"authorization":     {},
	"user-agent":        {},
	"webhook-id":        {},
	"webhook-timestamp": {},
	"webhook-signature": {},
}

func validateWebhookAuth(kind EntityKind, a *WebhookAuth) error {
	if a == nil {
		return nil
	}
	for field, val := range map[string]string{
		"auth.token_url":                 a.TokenURL,
		"auth.client_id":                 a.ClientID,
		"auth.client_secret_ref":         a.ClientSecretRef,
		"auth.client_secret_auth_method": a.ClientSecretAuthMethod,
		"auth.private_key_ref":           a.PrivateKeyRef,
		"auth.key_id":                    a.KeyID,
		"auth.audience":                  a.Audience,
		"auth.resource":                  a.Resource,
		"auth.scope":                     a.Scope,
		"auth.token_ref":                 a.TokenRef,
	} {
		if strings.ContainsAny(val, "\r\n") {
			return invalid(kind, field, "must not contain CR or LF characters")
		}
	}
	switch a.Mode {
	case WebhookAuthModeClientCredentials:
		return validateClientCredentialsAuth(kind, a)
	case WebhookAuthModePrivateKeyJWT:
		return validatePrivateKeyJWTAuth(kind, a)
	case WebhookAuthModeStaticBearer:
		return validateStaticBearerAuth(kind, a)
	default:
		return invalid(kind, "auth.mode", fmt.Sprintf("invalid value %q", a.Mode))
	}
}

func validateClientCredentialsAuth(kind EntityKind, a *WebhookAuth) error {
	if err := checkHTTPSURL(kind, "auth.token_url", a.TokenURL); err != nil {
		return err
	}
	if err := checkNonEmpty(kind, "auth.client_id", a.ClientID); err != nil {
		return err
	}
	if err := checkRef(kind, "auth.client_secret_ref", a.ClientSecretRef, KindSecretRef); err != nil {
		return err
	}
	if a.ClientSecretAuthMethod != "" && a.ClientSecretAuthMethod != "client_secret_basic" && a.ClientSecretAuthMethod != "client_secret_post" {
		return invalid(kind, "auth.client_secret_auth_method", fmt.Sprintf("invalid value %q", a.ClientSecretAuthMethod))
	}
	if a.PrivateKeyRef != "" || a.KeyID != "" || a.Audience != "" || a.TokenRef != "" {
		return invalid(kind, "auth", "client_credentials cannot set private_key_ref, key_id, audience, or token_ref")
	}
	return nil
}

func validatePrivateKeyJWTAuth(kind EntityKind, a *WebhookAuth) error {
	if err := checkHTTPSURL(kind, "auth.token_url", a.TokenURL); err != nil {
		return err
	}
	if err := checkNonEmpty(kind, "auth.client_id", a.ClientID); err != nil {
		return err
	}
	if err := checkRef(kind, "auth.private_key_ref", a.PrivateKeyRef, KindSecretRef); err != nil {
		return err
	}
	if a.ClientSecretRef != "" || a.ClientSecretAuthMethod != "" || a.TokenRef != "" {
		return invalid(kind, "auth", "private_key_jwt cannot set client_secret_ref, client_secret_auth_method, or token_ref")
	}
	return nil
}

func validateStaticBearerAuth(kind EntityKind, a *WebhookAuth) error {
	if err := checkRef(kind, "auth.token_ref", a.TokenRef, KindSecretRef); err != nil {
		return err
	}
	if a.TokenURL != "" || a.ClientID != "" || a.ClientSecretRef != "" || a.ClientSecretAuthMethod != "" ||
		a.PrivateKeyRef != "" || a.KeyID != "" || a.Audience != "" || a.Resource != "" || a.Scope != "" {
		return invalid(kind, "auth", "static_bearer only permits mode and token_ref")
	}
	return nil
}

func checkHTTPSURL(kind EntityKind, field, raw string) error {
	if strings.TrimSpace(raw) == "" {
		return invalid(kind, field, "must be non-empty")
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.Host == "" || u.User != nil {
		return invalid(kind, field, "must be a valid https URL without userinfo")
	}
	return nil
}

func validateWebhookHeaders(kind EntityKind, headers, secretHeaders map[string]string) error {
	if len(headers)+len(secretHeaders) > MaxWebhookHeaders {
		return invalid(kind, "headers", fmt.Sprintf("total custom headers must not exceed %d", MaxWebhookHeaders))
	}
	seen := make(map[string]struct{}, len(headers)+len(secretHeaders))
	totalBytes := 0
	for k, v := range headers {
		if err := validateHeaderName(kind, "headers", k, seen); err != nil {
			return err
		}
		if strings.ContainsAny(v, "\r\n") {
			return invalid(kind, "headers", fmt.Sprintf("header %q value must not contain CR or LF", k))
		}
		totalBytes += len(k) + len(v)
	}
	for k, ref := range secretHeaders {
		if err := validateHeaderName(kind, "secret_headers", k, seen); err != nil {
			return err
		}
		if err := checkRef(kind, "secret_headers", ref, KindSecretRef); err != nil {
			return err
		}
		totalBytes += len(k) + len(ref)
	}
	if totalBytes > MaxWebhookHeadersBytes {
		return invalid(kind, "headers", fmt.Sprintf("total custom header size must not exceed %d bytes", MaxWebhookHeadersBytes))
	}
	return nil
}

// ValidateResolvedWebhookHeadersSize enforces MaxWebhookHeadersBytes against
// static custom headers and resolved secret header values at delivery time.
func ValidateResolvedWebhookHeadersSize(headers, resolvedSecretHeaders map[string]string) error {
	totalBytes := 0
	for k, v := range headers {
		totalBytes += len(k) + len(v)
	}
	for k, v := range resolvedSecretHeaders {
		totalBytes += len(k) + len(v)
	}
	if totalBytes > MaxWebhookHeadersBytes {
		return invalid(KindWebhookDestination, "headers", fmt.Sprintf("total resolved custom header size must not exceed %d bytes", MaxWebhookHeadersBytes))
	}
	return nil
}

func validateHeaderName(kind EntityKind, field, name string, seen map[string]struct{}) error {
	if name == "" || !isHTTPHeaderToken(name) {
		return invalid(kind, field, fmt.Sprintf("invalid header name %q", name))
	}
	lower := strings.ToLower(name)
	if _, reserved := reservedWebhookHeaders[lower]; reserved {
		return invalid(kind, field, fmt.Sprintf("header %q is reserved", name))
	}
	if _, dup := seen[lower]; dup {
		return invalid(kind, field, fmt.Sprintf("duplicate header name %q", name))
	}
	seen[lower] = struct{}{}
	return nil
}

func isHTTPHeaderToken(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		isAlphaNum := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
		isSymbol := strings.IndexByte("!#$%&'*+-.^_`|~", c) >= 0
		if !isAlphaNum && !isSymbol {
			return false
		}
	}
	return true
}

func validateWebhookConnector(kind EntityKind, c *WebhookConnectorTemplate) error {
	if c == nil {
		return nil
	}
	switch c.Kind {
	case WebhookConnectorKindGeneric, WebhookConnectorKindLinear, WebhookConnectorKindComposio:
	default:
		return invalid(kind, "connector.kind", fmt.Sprintf("invalid value %q", c.Kind))
	}
	if c.Kind != WebhookConnectorKindGeneric && strings.TrimSpace(c.Action) == "" {
		return invalid(kind, "connector.action", "must be non-empty for linear and composio connectors")
	}
	if c.Action != "" {
		if len(c.Action) > 128 || !isConnectorActionSlug(c.Action) {
			return invalid(kind, "connector.action", fmt.Sprintf("invalid action identifier %q", c.Action))
		}
	}
	if c.DedupeKey != "" {
		if len(c.DedupeKey) > 256 || strings.ContainsAny(c.DedupeKey, "\r\n\x00") {
			return invalid(kind, "connector.dedupe_key", "must be at most 256 bytes without CR, LF, or NUL")
		}
	}
	if err := validateConnectorMap(kind, "connector.target", c.Target, MaxWebhookConnectorTargetEntries); err != nil {
		return err
	}
	return validateConnectorMap(kind, "connector.field_map", c.FieldMap, MaxWebhookConnectorFieldMapEntries)
}

func validateConnectorMap(kind EntityKind, field string, m map[string]string, maxEntries int) error {
	if len(m) > maxEntries {
		return invalid(kind, field, fmt.Sprintf("must not exceed %d entries", maxEntries))
	}
	totalBytes := 0
	for k, v := range m {
		if k == "" || len(k) > 128 || !isConnectorActionSlug(k) {
			return invalid(kind, field, fmt.Sprintf("invalid key %q", k))
		}
		if strings.ContainsAny(v, "\r\n\x00") {
			return invalid(kind, field, fmt.Sprintf("value for %q must not contain CR, LF, or NUL", k))
		}
		totalBytes += len(k) + len(v)
	}
	if totalBytes > MaxWebhookConnectorTemplateBytes {
		return invalid(kind, field, fmt.Sprintf("total size must not exceed %d bytes", MaxWebhookConnectorTemplateBytes))
	}
	return nil
}

func isConnectorActionSlug(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		isAlphaNum := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
		isAllowed := c == '_' || c == '-' || c == '.' || c == ':' || c == '/'
		if !isAlphaNum && !isAllowed {
			return false
		}
	}
	return true
}
