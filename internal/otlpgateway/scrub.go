package otlpgateway

import (
	"maps"
	"regexp"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redact"
)

const (
	redactedToken = redact.RedactedValue
	syntheticTag  = "1GR-2931"
)

var (
	macAddrRe   = regexp.MustCompile(`(?i)\b(?:[0-9a-f]{2}[:-]){5}[0-9a-f]{2}\b`)
	ipv4AddrRe  = regexp.MustCompile(`\b(?:\d{1,3}\.){3}\d{1,3}\b`)
	emailAddrRe = regexp.MustCompile(`[a-zA-Z0-9._%+\-]+@[a-zA-Z0-9.\-]+\.[a-zA-Z]{2,}`)
	lanIdentRe  = regexp.MustCompile(`(?i)\b(?:pod_id|hostname|host|room)\s*[:=]\s*[^\s,;]+`)

	forbiddenPIIKeys = map[string]struct{}{
		"mac": {}, "macaddress": {}, "ip": {}, "ips": {}, "ipaddress": {},
		"remoteaddr": {}, "clientip": {}, "xforwardedfor": {}, "hostname": {},
		"host": {}, "podid": {}, "deviceid": {}, "room": {}, "email": {},
		"phone": {}, "fullname": {}, "firstname": {}, "lastname": {},
		"username": {}, "user": {}, "useragent": {}, "address": {},
		"postalcode": {}, "ssn": {}, "person": {}, "userid": {},
		"subject": {}, "sub": {}, "name": {}, "sshhost": {}, "addr": {},
	}

	serviceAliases = map[string]string{
		"chefgroep-auth":       "chefgroep-auth",
		"cg-api-auth":          "chefgroep-auth",
		"auth":                 "chefgroep-auth",
		"chefgroep-status":     "chefgroep-status",
		"cg-status":            "chefgroep-status",
		"status":               "chefgroep-status",
		"smart-load-orchestra": "Smart-load-orchestra",
		"chef-server":          "Smart-load-orchestra",
		"chef-runner":          "Smart-load-orchestra",
		"chef-relay":           "Smart-load-orchestra",
		"chef-bridge":          "Smart-load-orchestra",
		"cg-orchestra":         "Smart-load-orchestra",
		"spoor":                "spoor",
		"spoor-web":            "spoor",
		"cg-spoor":             "spoor",
		"chef-hub":             "chef-hub",
		"cg-chef-hub":          "chef-hub",
	}

	serviceToSentryProject = map[string]string{
		"chefgroep-status":     "cg-status",
		"Smart-load-orchestra": "cg-orchestra",
		"spoor":                "cg-spoor",
		"chef-hub":             "cg-chef-hub",
		"chefgroep-auth":       "cg-api-auth",
	}
)

// NormalizeServiceName maps service aliases to the canonical 5 core service names.
func NormalizeServiceName(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "unknown"
	}
	if canonical, ok := serviceAliases[strings.ToLower(trimmed)]; ok {
		return canonical
	}
	return ScrubText(trimmed)
}

// SentryProjectForService returns the Sentry project slug for a service name.
func SentryProjectForService(service string) string {
	canonical := NormalizeServiceName(service)
	return serviceToSentryProject[canonical]
}

// NormalizeEnvironment returns a canonical deployment environment name.
func NormalizeEnvironment(raw string) string {
	env := strings.ToLower(strings.TrimSpace(raw))
	switch env {
	case "", "prod", "production":
		if env == "" {
			return "production"
		}
		return "production"
	case "dev", "development", "local":
		return "development"
	case "stage", "staging":
		return "staging"
	default:
		return ScrubText(env)
	}
}

// IsProductionEnvironment reports whether env targets production PostHog project.
func IsProductionEnvironment(env string) bool {
	return NormalizeEnvironment(env) == "production"
}

// ScrubText redacts credentials, MAC addresses, IPv4 addresses, emails, and
// LAN identity fragments before telemetry leaves the gateway.
func ScrubText(raw string) string {
	if raw == "" {
		return ""
	}
	s := observability.ScrubString(raw)
	s = lanIdentRe.ReplaceAllString(s, redactedToken)
	s = macAddrRe.ReplaceAllString(s, "[REDACTED_MAC]")
	s = ipv4AddrRe.ReplaceAllString(s, "[REDACTED_IP]")
	s = emailAddrRe.ReplaceAllString(s, "[REDACTED_EMAIL]")
	return s
}

// IsForbiddenKey reports whether key names a secret or PII field.
func IsForbiddenKey(key string) bool {
	if observability.IsSensitiveKey(key) {
		return true
	}
	_, forbidden := forbiddenPIIKeys[redact.NormalizeKey(key)]
	return forbidden
}

// ScrubMap returns a deep-scrubbed copy of attributes with PII/secret keys
// redacted and string values sanitized.
func ScrubMap(in map[string]any) map[string]any {
	if len(in) == 0 {
		return map[string]any{}
	}
	out := make(map[string]any, len(in))
	for k, v := range in {
		if IsForbiddenKey(k) {
			out[k] = redactedToken
			continue
		}
		out[k] = scrubAnyValue(v)
	}
	return out
}

func scrubAnyValue(v any) any {
	switch val := v.(type) {
	case string:
		return ScrubText(val)
	case map[string]any:
		return ScrubMap(val)
	case []any:
		out := make([]any, len(val))
		for i, item := range val {
			out[i] = scrubAnyValue(item)
		}
		return out
	default:
		return val
	}
}

// StampCanonicalFields ensures canonical service.name, deployment.environment.name,
// trace_id, and span_id attributes are present on attrs.
func StampCanonicalFields(attrs map[string]any, service, env, traceID, spanID string) map[string]any {
	out := maps.Clone(attrs)
	if out == nil {
		out = make(map[string]any, 4)
	}
	out["service.name"] = NormalizeServiceName(service)
	out["deployment.environment.name"] = NormalizeEnvironment(env)
	if traceID != "" {
		out["trace_id"] = traceID
		out["dd.trace_id"] = traceID
	}
	if spanID != "" {
		out["span_id"] = spanID
		out["dd.span_id"] = spanID
	}
	return out
}

// IsSyntheticProbe reports whether a message, event name, or attribute map
// belongs to a synthetic 1GR-2931 probe that must be excluded from live parity.
func IsSyntheticProbe(text string, attrs map[string]any) bool {
	if strings.Contains(strings.ToUpper(text), syntheticTag) {
		return true
	}
	for k, v := range attrs {
		if strings.Contains(strings.ToUpper(k), syntheticTag) {
			return true
		}
		if k == "synthetic" || k == "is_synthetic" {
			if b, ok := v.(bool); ok && b {
				return true
			}
			if s, ok := v.(string); ok && strings.EqualFold(s, "true") {
				return true
			}
		}
		if s, ok := v.(string); ok && strings.Contains(strings.ToUpper(s), syntheticTag) {
			return true
		}
	}
	return false
}
