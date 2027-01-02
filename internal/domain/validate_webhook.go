package domain

import (
	"fmt"
	"net/url"
	"strings"
)

const (
	MaxWebhookHeaders                  = 16
	MaxWebhookHeadersBytes             = 8192
	MaxWebhookConnectorTargetEntries   = 16
	MaxWebhookConnectorFieldMapEntries = 32
	MaxWebhookConnectorTemplateBytes   = 4096
)

var reservedWebhookHeaders = map[string]struct{}{
	"host": {}, "content-length": {}, "content-type": {}, "transfer-encoding": {}, "trailer": {},
	"authorization": {}, "user-agent": {}, "webhook-id": {}, "webhook-timestamp": {}, "webhook-signature": {},
}

func validateWebhookAuth(kind EntityKind, a *WebhookAuth) error {
	if a == nil {
		return nil
	}
	for field, val := range map[string]string{
		"auth.token_url": a.TokenURL, "auth.client_id": a.ClientID, "auth.client_secret_ref": a.ClientSecretRef,
		"auth.client_secret_auth_method": a.ClientSecretAuthMethod, "auth.private_key_ref": a.PrivateKeyRef,
		"auth.key_id": a.KeyID, "auth.audience": a.Audience, "auth.resource": a.Resource,
		"auth.scope": a.Scope, "auth.token_ref": a.TokenRef,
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
	if err := firstErr(checkHTTPSURL(kind, "auth.token_url", a.TokenURL), checkNonEmpty(kind, "auth.client_id", a.ClientID), checkRef(kind, "auth.client_secret_ref", a.ClientSecretRef, KindSecretRef)); err != nil {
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
	if err := firstErr(checkHTTPSURL(kind, "auth.token_url", a.TokenURL), checkNonEmpty(kind, "auth.client_id", a.ClientID), checkRef(kind, "auth.private_key_ref", a.PrivateKeyRef, KindSecretRef)); err != nil {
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
	if a.TokenURL != "" || a.ClientID != "" || a.ClientSecretRef != "" || a.ClientSecretAuthMethod != "" || a.PrivateKeyRef != "" || a.KeyID != "" || a.Audience != "" || a.Resource != "" || a.Scope != "" {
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
		if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || strings.IndexByte("!#$%&'*+-.^_`|~", c) >= 0) {
			return false
		}
	}
	return true
}

func validateWebhookConnector(kind EntityKind, c *WebhookConnectorTemplate) error {
	if c == nil {
		return nil
	}
	if c.Kind != WebhookConnectorKindGeneric && c.Kind != WebhookConnectorKindLinear && c.Kind != WebhookConnectorKindComposio {
		return invalid(kind, "connector.kind", fmt.Sprintf("invalid value %q", c.Kind))
	}
	if c.Kind != WebhookConnectorKindGeneric && strings.TrimSpace(c.Action) == "" {
		return invalid(kind, "connector.action", "must be non-empty for linear and composio connectors")
	}
	if c.Action != "" && (len(c.Action) > 128 || !isConnectorActionSlug(c.Action)) {
		return invalid(kind, "connector.action", fmt.Sprintf("invalid action identifier %q", c.Action))
	}
	if c.DedupeKey != "" && (len(c.DedupeKey) > 256 || strings.ContainsAny(c.DedupeKey, "\r\n\x00")) {
		return invalid(kind, "connector.dedupe_key", "must be at most 256 bytes without CR, LF, or NUL")
	}
	return firstErr(validateConnectorMap(kind, "connector.target", c.Target, MaxWebhookConnectorTargetEntries), validateConnectorMap(kind, "connector.field_map", c.FieldMap, MaxWebhookConnectorFieldMapEntries))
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
		if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '-' || c == '.' || c == ':' || c == '/') {
			return false
		}
	}
	return true
}

var reservedIngestNamespaces = []string{"job", "attempt", "system", "approval", "ilb", "dlq", "platform_policy", "registration", "event_trigger", "internal"}

func validateSourceIngest(kind EntityKind, s *Source) error {
	if len(s.SecretRefs) > 8 {
		return invalid(kind, "secret_refs", "at most 8 secret references are allowed")
	}
	seen := make(map[string]struct{}, len(s.SecretRefs))
	for i, ref := range s.SecretRefs {
		f := fmt.Sprintf("secret_refs[%d]", i)
		if err := checkRef(kind, f, ref, KindSecretRef); err != nil {
			return err
		}
		if _, dup := seen[ref]; dup {
			return invalid(kind, f, "duplicate secret reference")
		}
		seen[ref] = struct{}{}
	}
	if s.TenantID != "" && (strings.TrimSpace(s.TenantID) != s.TenantID || len(s.TenantID) > 128 || strings.ContainsAny(s.TenantID, " \t\r\n\x00")) {
		return invalid(kind, "tenant_id", "must be a valid tenant identifier without whitespace")
	}
	if s.SignatureScheme != "" && !s.SignatureScheme.Valid() {
		return invalid(kind, "signature_scheme", fmt.Sprintf("unsupported signature scheme %q", s.SignatureScheme))
	}
	if s.ReplayToleranceSec < 0 || s.ReplayToleranceSec > 86400 {
		return invalid(kind, "replay_tolerance_sec", "must be between 0 and 86400")
	}
	return validateSourceIngestMapping(kind, s.IngestMapping)
}

func validateSourceIngestMapping(kind EntityKind, m *SourceIngestMapping) error {
	if m == nil {
		return nil
	}
	if m.Provider != "" && !m.Provider.Valid() {
		return invalid(kind, "ingest_mapping.provider", fmt.Sprintf("unsupported provider %q", m.Provider))
	}
	if m.DefaultSource != "" && (strings.TrimSpace(m.DefaultSource) != m.DefaultSource || isReservedIngestNamespace(m.DefaultSource)) {
		return invalid(kind, "ingest_mapping.default_source", "must be a non-reserved source name")
	}
	for _, p := range [][2]string{{"event_type_path", m.EventTypePath}, {"subject_path", m.SubjectPath}, {"label_path", m.LabelPath}, {"message_path", m.MessagePath}, {"timestamp_path", m.TimestampPath}} {
		if err := checkIngestDotPath(kind, "ingest_mapping."+p[0], p[1]); err != nil {
			return err
		}
	}
	if m.EventTypeHeader != "" && (strings.TrimSpace(m.EventTypeHeader) != m.EventTypeHeader || len(m.EventTypeHeader) > 128) {
		return invalid(kind, "ingest_mapping.event_type_header", "must be a valid HTTP header name")
	}
	if len(m.EventTypeMap) > 64 || len(m.DetailFields) > 32 {
		return invalid(kind, "ingest_mapping", "event_type_map or detail_fields exceeds size limit")
	}
	for k, v := range m.EventTypeMap {
		if strings.TrimSpace(k) == "" || strings.TrimSpace(v) == "" || isReservedIngestNamespace(v) {
			return invalid(kind, "ingest_mapping.event_type_map."+k, "invalid or reserved event type mapping")
		}
	}
	for k, path := range m.DetailFields {
		folded := strings.ToLower(strings.TrimSpace(k))
		if folded == "" || folded == "job_id" || folded == "tenant_id" || folded == "_chef_webhook_trigger" || path == "" {
			return invalid(kind, "ingest_mapping.detail_fields."+k, "forbidden detail field name or empty path")
		}
		if err := checkIngestDotPath(kind, "ingest_mapping.detail_fields."+k, path); err != nil {
			return err
		}
	}
	return nil
}

func checkIngestDotPath(kind EntityKind, field, path string) error {
	if path != "" && (len(path) > 256 || strings.TrimSpace(path) != path || strings.HasPrefix(path, ".") || strings.HasSuffix(path, ".") || strings.Contains(path, "..")) {
		return invalid(kind, field, "must be a valid dot-separated field path")
	}
	return nil
}

func isReservedIngestNamespace(v string) bool {
	lower := strings.ToLower(strings.TrimSpace(v))
	for _, ns := range reservedIngestNamespaces {
		if lower == ns || strings.HasPrefix(lower, ns+".") {
			return true
		}
	}
	return false
}
