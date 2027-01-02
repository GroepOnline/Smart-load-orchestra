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
	switch raw {
	case "chefgroep-auth", "chefgroep-status", "Smart-load-orchestra", "spoor", "chef-hub":
		return raw
	}
	trimmed := trimSpaceFast(raw)
	if trimmed == "" {
		return "unknown"
	}
	if canonical, ok := serviceAliases[trimmed]; ok {
		return canonical
	}
	var stack [serviceStackBufSize]byte
	if n, ok := lowerASCIIStack(trimmed, stack[:]); ok {
		if canonical, found := serviceAliases[string(stack[:n])]; found {
			return canonical
		}
		return ScrubText(trimmed)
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
	switch raw {
	case "", "prod", "production":
		return "production"
	case "dev", "development", "local":
		return "development"
	case "stage", "staging":
		return "staging"
	}
	trimmed := trimSpaceFast(raw)
	if trimmed == "" {
		return "production"
	}
	var stack [envStackBufSize]byte
	if n, ok := lowerASCIIStack(trimmed, stack[:]); ok {
		switch string(stack[:n]) {
		case "prod", "production":
			return "production"
		case "dev", "development", "local":
			return "development"
		case "stage", "staging":
			return "staging"
		default:
			return ScrubText(toLowerFastASCII(trimmed))
		}
	}
	env := strings.ToLower(trimmed)
	switch env {
	case "prod", "production":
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
	h := scanScrubHints(raw)
	s := raw
	if h.mayNeedObservabilityScrub() {
		s = observability.ScrubString(raw)
		if s != raw {
			h = scanScrubHints(s)
		}
	}
	if h.mayNeedLanIdent(s) {
		s = lanIdentRe.ReplaceAllString(s, redactedToken)
	}
	if h.mayNeedMAC(s) {
		s = macAddrRe.ReplaceAllString(s, "[REDACTED_MAC]")
	}
	if h.mayNeedIPv4(s) {
		s = ipv4AddrRe.ReplaceAllString(s, "[REDACTED_IP]")
	}
	if h.mayNeedEmail(s) {
		s = emailAddrRe.ReplaceAllString(s, "[REDACTED_EMAIL]")
	}
	return s
}

// IsForbiddenKey reports whether key names a secret or PII field.
func IsForbiddenKey(key string) bool {
	if observability.IsSensitiveKey(key) {
		return true
	}
	var stack [keyStackBufSize]byte
	if n, ok := normalizeASCIIKeyStack(key, &stack); ok {
		_, forbidden := forbiddenPIIKeys[string(stack[:n])]
		return forbidden
	}
	_, forbidden := forbiddenPIIKeys[redact.NormalizeKey(key)]
	return forbidden
}

// ScrubMap returns a deep-scrubbed copy of attributes with PII/secret keys
// redacted and string values sanitized.
func ScrubMap(in map[string]any) map[string]any {
	return scrubMapWithExtra(in, 0)
}

func scrubMapWithExtra(in map[string]any, extraCap int) map[string]any {
	if len(in) == 0 {
		if extraCap > 0 {
			return make(map[string]any, extraCap)
		}
		return map[string]any{}
	}
	out := make(map[string]any, len(in)+extraCap)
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
		if len(val) == 0 {
			return []any{}
		}
		out := make([]any, len(val))
		for i, item := range val {
			out[i] = scrubAnyValue(item)
		}
		return out
	default:
		return val
	}
}

// scrubMapInPlace scrubs a freshly-unmarshaled map without allocating a copy.
func scrubMapInPlace(m map[string]any) map[string]any {
	if len(m) == 0 {
		return map[string]any{}
	}
	for k, v := range m {
		if IsForbiddenKey(k) {
			m[k] = redactedToken
			continue
		}
		m[k] = scrubAnyValueInPlace(v)
	}
	return m
}

func scrubAnyValueInPlace(v any) any {
	switch val := v.(type) {
	case string:
		return ScrubText(val)
	case map[string]any:
		return scrubMapInPlace(val)
	case []any:
		for i, item := range val {
			val[i] = scrubAnyValueInPlace(item)
		}
		return val
	default:
		return val
	}
}

// StampCanonicalFields ensures canonical service.name, deployment.environment.name,
// trace_id, and span_id attributes are present on attrs.
func StampCanonicalFields(attrs map[string]any, service, env, traceID, spanID string) map[string]any {
	out := maps.Clone(attrs)
	if out == nil {
		out = make(map[string]any, 6)
	}
	return stampCanonicalFieldsInPlace(out, NormalizeServiceName(service), NormalizeEnvironment(env), traceID, spanID)
}

func stampCanonicalFieldsInPlace(out map[string]any, canonicalSvc, canonicalEnv, traceID, spanID string) map[string]any {
	if out == nil {
		out = make(map[string]any, 6)
	}
	out["service.name"] = canonicalSvc
	out["deployment.environment.name"] = canonicalEnv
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
	if containsSyntheticTag(text) {
		return true
	}
	for k, v := range attrs {
		if containsSyntheticTag(k) {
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
		if s, ok := v.(string); ok && containsSyntheticTag(s) {
			return true
		}
	}
	return false
}
