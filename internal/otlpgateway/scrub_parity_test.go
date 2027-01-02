package otlpgateway

import (
	"encoding/json"
	"maps"
	"reflect"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redact"
)

// referenceScrubText preserves the exact original regex pipeline for parity checks.
func referenceScrubText(raw string) string {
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

func referenceIsForbiddenKey(key string) bool {
	if observability.IsSensitiveKey(key) {
		return true
	}
	_, forbidden := forbiddenPIIKeys[redact.NormalizeKey(key)]
	return forbidden
}

func referenceNormalizeServiceName(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "unknown"
	}
	if canonical, ok := serviceAliases[strings.ToLower(trimmed)]; ok {
		return canonical
	}
	return referenceScrubText(trimmed)
}

func referenceNormalizeEnvironment(raw string) string {
	env := strings.ToLower(strings.TrimSpace(raw))
	switch env {
	case "", "prod", "production":
		return "production"
	case "dev", "development", "local":
		return "development"
	case "stage", "staging":
		return "staging"
	default:
		return referenceScrubText(env)
	}
}

func referenceIsSyntheticProbe(text string, attrs map[string]any) bool {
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

func TestScrubTextParity(t *testing.T) {
	samples := []string{
		"",
		"pod_connection_confirmed",
		"Smart-load-orchestra",
		"dispatched job job_01JXYZ to pool eu-west-1a in 14ms",
		"aa:bb:cc:dd:ee:ff",
		"AA-BB-CC-DD-EE-FF",
		"aa:bb-cc:dd-ee:ff",
		"not a mac aa:bb:cc:dd:ee",
		"192.168.1.42",
		"0.0.0.0",
		"version 1.2.3",
		"alice@example.com",
		"a@b.cd",
		"a@b",
		"host=node-1.lan",
		"HOST : edge-2.lan",
		"hostname=box.local, room: 4b; pod_id=pod-9",
		"pod_id=pod-9",
		"POD_ID: pod-9",
		"Pod_Id = pod-9",
		"ho\u017ft=unicode-long-s.lan",
		"Authorization: Bearer tok_1234567890",
		"bearer   abc.def.ghi",
		"https://user:pass@example.com/path",
		`{"api_key": "supersecret", "host": "ok"}`,
		"password=hunter2 and mac aa:bb:cc:dd:ee:ff and 10.0.0.1 and ops@test.eu",
		"café naïve résumé — clean unicode text",
		"café@example.com",
		"Bearer\ttabtoken",
		"b e a r e r not-a-token",
	}
	for _, s := range samples {
		got := ScrubText(s)
		want := referenceScrubText(s)
		if got != want {
			t.Errorf("ScrubText(%q) = %q; want %q", s, got, want)
		}
	}
}

func TestIsForbiddenKeyParity(t *testing.T) {
	keys := []string{
		"",
		"a",
		"ip",
		"IP",
		"mac",
		"mac_address",
		"X-Forwarded-For",
		"x.forwarded.for",
		"service.name",
		"deployment.environment.name",
		"duration_ms",
		"Authorization",
		"api_key",
		"API-Key",
		"password",
		"user_agent",
		"pod_id",
		"ssh_host",
		"über_key",
		"café_token",
		strings.Repeat("a", 80),
		strings.Repeat("x", 70) + "_secret",
	}
	for _, k := range keys {
		got := IsForbiddenKey(k)
		want := referenceIsForbiddenKey(k)
		if got != want {
			t.Errorf("IsForbiddenKey(%q) = %v; want %v", k, got, want)
		}
	}
}

func TestNormalizeServiceAndEnvParity(t *testing.T) {
	services := []string{
		"", "   ", "\t\n", "\u00a0spoor\u00a0",
		"chefgroep-auth", "CG-API-AUTH", " auth ",
		"chefgroep-status", "cg-status", "STATUS",
		"Smart-load-orchestra", "smart-load-orchestra", "  CHEF-SERVER  ", "chef-runner", "chef-relay", "chef-bridge", "cg-orchestra",
		"spoor", "SPOOR-WEB", "cg-spoor",
		"chef-hub", "CG-CHEF-HUB",
		"custom-svc", "custom 192.168.1.1", strings.Repeat("x", 80),
	}
	for _, raw := range services {
		got := NormalizeServiceName(raw)
		want := referenceNormalizeServiceName(raw)
		if got != want {
			t.Errorf("NormalizeServiceName(%q) = %q; want %q", raw, got, want)
		}
	}

	envs := []string{
		"", "   ", "\u00a0prod\u00a0",
		"prod", "PROD", "production", " Production ",
		"dev", "DEV", "development", " local ",
		"stage", "STAGING", "  Staging\t",
		"qa", "QA-Canary", "env-192.168.1.1", strings.Repeat("e", 50),
	}
	for _, raw := range envs {
		got := NormalizeEnvironment(raw)
		want := referenceNormalizeEnvironment(raw)
		if got != want {
			t.Errorf("NormalizeEnvironment(%q) = %q; want %q", raw, got, want)
		}
	}
}

func TestIsSyntheticProbeParity(t *testing.T) {
	cases := []struct {
		text  string
		attrs map[string]any
	}{
		{"normal log message", map[string]any{"service.name": "spoor"}},
		{"probe_1GR-2931_check", nil},
		{"probe_1gr-2931_lower", nil},
		{"prefix 111GR-2931 suffix", nil},
		{"1gr-293", nil},
		{"", map[string]any{"tag": "test-1Gr-2931"}},
		{"", map[string]any{"key_1gr-2931": "val"}},
		{"", map[string]any{"synthetic": true}},
		{"", map[string]any{"is_synthetic": "TRUE"}},
		{"", map[string]any{"synthetic": false}},
	}
	for _, tc := range cases {
		got := IsSyntheticProbe(tc.text, tc.attrs)
		want := referenceIsSyntheticProbe(tc.text, tc.attrs)
		if got != want {
			t.Errorf("IsSyntheticProbe(%q, %v) = %v; want %v", tc.text, tc.attrs, got, want)
		}
	}
}

func TestScrubMapDoesNotMutateCallerInput(t *testing.T) {
	origNested := map[string]any{"ip": "192.168.1.1", "msg": "alice@example.com"}
	origSlice := []any{"10.0.0.1", "clean"}
	in := map[string]any{
		"mac":    "aa:bb:cc:dd:ee:ff",
		"nested": origNested,
		"list":   origSlice,
	}
	snapTop := maps.Clone(in)
	snapNested := maps.Clone(origNested)

	out := ScrubMap(in)
	if out["mac"] != redactedToken {
		t.Fatalf("expected mac redacted, got %v", out["mac"])
	}
	if !reflect.DeepEqual(in["mac"], snapTop["mac"]) {
		t.Fatalf("ScrubMap mutated caller top-level map")
	}
	if !reflect.DeepEqual(origNested, snapNested) {
		t.Fatalf("ScrubMap mutated caller nested map")
	}
	if origSlice[0] != "10.0.0.1" {
		t.Fatalf("ScrubMap mutated caller slice")
	}
}

func TestExtractNormalizedLogsIntValueScrubbingAndMetadata(t *testing.T) {
	raw := `{
		"resourceLogs": [{
			"resource": {
				"attributes": [
					{"key": "service.name", "value": {"stringValue": "spoor"}},
					{"key": "service.version", "value": {"intValue": "42"}}
				]
			},
			"scopeLogs": [{
				"logRecords": [
					{
						"timeUnixNano": "1735680000000000000",
						"severityNumber": 9,
						"severityText": "INFO",
						"body": {"stringValue": "malformed intValue test"},
						"attributes": [
							{"key": "dd.trace_id", "value": {"intValue": "12345"}},
							{"key": "note", "value": {"intValue": "test@example.org"}},
							{"key": "payload", "value": {"intValue": {"email": "example"}}},
							{"key": "event.name", "value": {"stringValue": "1GR-2931"}},
							{"key": "event.name", "value": {"boolValue": true}}
						]
					}
				]
			}]
		}]
	}`
	var req otlpLogsRequest
	if err := json.Unmarshal([]byte(raw), &req); err != nil {
		t.Fatalf("unmarshal otlpLogsRequest: %v", err)
	}
	logs := extractNormalizedLogs(req)
	if len(logs) != 1 {
		t.Fatalf("len(logs) = %d; want 1", len(logs))
	}
	got := logs[0]
	if got.Version != "42" {
		t.Fatalf("Version = %q; want 42", got.Version)
	}
	if got.TraceID != "12345" {
		t.Fatalf("TraceID = %q; want 12345", got.TraceID)
	}
	if got.EventName != "" {
		t.Fatalf("EventName = %q; want empty after boolValue overwrite", got.EventName)
	}
	if got.Synthetic {
		t.Fatalf("Synthetic = true; want false after boolValue overwrite of event.name")
	}
	serialized, err := json.Marshal(got.Attributes)
	if err != nil {
		t.Fatalf("marshal attributes: %v", err)
	}
	if strings.Contains(string(serialized), "test@example.org") {
		t.Fatalf("exported attributes leaked string intValue email: %s", serialized)
	}
	if strings.Contains(string(serialized), `"example"`) {
		t.Fatalf("exported attributes leaked nested intValue email: %s", serialized)
	}
	if got.Attributes["note"] != "[REDACTED_EMAIL]" {
		t.Fatalf("note = %v; want [REDACTED_EMAIL]", got.Attributes["note"])
	}
	nested, ok := got.Attributes["payload"].(map[string]any)
	if !ok || nested["email"] != redactedToken {
		t.Fatalf("payload = %#v; want map with redacted email", got.Attributes["payload"])
	}
}

func FuzzScrubTextParity(f *testing.F) {
	seeds := []string{
		"",
		"clean message 123",
		"aa:bb:cc:dd:ee:ff",
		"192.168.1.42",
		"alice@example.com",
		"hostname=edge.lan",
		"pod_id=pod-9",
		"POD_ID: pod-9",
		"Authorization: Bearer tok123",
		"https://u:p@host/path",
		"ho\u017ft=foo",
	}
	for _, s := range seeds {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		got := ScrubText(raw)
		want := referenceScrubText(raw)
		if got != want {
			t.Fatalf("ScrubText(%q) = %q; want %q", raw, got, want)
		}
	})
}

func FuzzIsForbiddenKeyParity(f *testing.F) {
	for _, s := range []string{"", "ip", "X-Forwarded-For", "service.name", "api_key", "café_token"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, key string) {
		if got, want := IsForbiddenKey(key), referenceIsForbiddenKey(key); got != want {
			t.Fatalf("IsForbiddenKey(%q) = %v; want %v", key, got, want)
		}
	})
}

func FuzzNormalizeServiceAndEnvParity(f *testing.F) {
	for _, s := range []string{"", "Smart-load-orchestra", "  CHEF-SERVER ", "Production", "staging", "custom 1.2.3.4"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		if got, want := NormalizeServiceName(raw), referenceNormalizeServiceName(raw); got != want {
			t.Fatalf("NormalizeServiceName(%q) = %q; want %q", raw, got, want)
		}
		if got, want := NormalizeEnvironment(raw), referenceNormalizeEnvironment(raw); got != want {
			t.Fatalf("NormalizeEnvironment(%q) = %q; want %q", raw, got, want)
		}
	})
}
