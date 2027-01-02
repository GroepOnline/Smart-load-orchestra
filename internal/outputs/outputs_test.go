package outputs

import (
	"fmt"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redact"
)

func TestValidateOutputsBounds(t *testing.T) {
	valid := map[string]string{
		"deployment_url": "https://preview.example.com",
		"sha":            "deadbeef",
		"multiline":      "line1\nline2",
	}
	if err := ValidateMap(valid); err != nil {
		t.Fatalf("expected valid outputs, got %v", err)
	}

	// Exceeding max key count.
	tooMany := make(map[string]string, MaxKeys+1)
	for i := range MaxKeys + 1 {
		tooMany[fmt.Sprintf("k%02d", i)] = "v"
	}
	if err := ValidateMap(tooMany); err == nil {
		t.Fatal("expected error for >64 keys")
	}

	// Exceeding key length (>64B).
	if err := ValidateMap(map[string]string{strings.Repeat("k", MaxKeyBytes+1): "v"}); err == nil {
		t.Fatal("expected error for >64B key")
	}
	// Exactly 64B key with allowed identifier chars succeeds.
	if err := ValidateMap(map[string]string{"A" + strings.Repeat("a0_.-", 12) + "xyz": "v"}); err != nil {
		t.Fatalf("expected valid 64B identifier key, got %v", err)
	}

	// Exceeding single value length.
	if err := ValidateMap(map[string]string{"k": strings.Repeat("v", MaxValueBytes+1)}); err == nil {
		t.Fatal("expected error for >8KiB value")
	}

	// Exceeding total 64 KiB budget across multiple valid values.
	overTotal := make(map[string]string, 9)
	for i := range 9 {
		overTotal[fmt.Sprintf("k%d", i)] = strings.Repeat("x", MaxValueBytes)
	}
	if err := ValidateMap(overTotal); err == nil {
		t.Fatal("expected error for >64KiB total outputs")
	}

	// Forbidden key chars & invalid UTF-8.
	for _, bad := range []map[string]string{
		{"": "v"},
		{"a=b": "v"},
		{"bad\nkey": "v"},
		{"has space": "v"},
		{"has/slash": "v"},
		{"has:colon": "v"},
		{"non_ascii_é": "v"},
		{"0starts_with_digit": "v"},
		{"-starts_with_dash": "v"},
		{".starts_with_dot": "v"},
		{"ok": "bad\x00val"},
		{"ok": string([]byte{0xff, 0xfe})},
	} {
		if err := ValidateMap(bad); err == nil {
			t.Fatalf("expected error for %#v", bad)
		}
	}
}

func TestSanitizeOutputsRedactsSecrets(t *testing.T) {
	raw := map[string]string{
		"deployment_url": "https://preview.example.com",
		"api_token":      "super-secret-value",
		"note":           "Authorization: Bearer " + "ghp_" + strings.Repeat("1", 36),
	}
	got, err := SanitizeMap(raw)
	if err != nil {
		t.Fatalf("SanitizeMap: %v", err)
	}
	if got["deployment_url"] != "https://preview.example.com" {
		t.Fatalf("deployment_url=%q", got["deployment_url"])
	}
	if got["api_token"] != redact.RedactedValue {
		t.Fatalf("api_token=%q, want %q", got["api_token"], redact.RedactedValue)
	}
	if strings.Contains(got["note"], "ghp_1111") {
		t.Fatalf("note leaked secret: %q", got["note"])
	}

	// Keys containing credential patterns must be rejected fail-closed without echoing the secret.
	for _, secretKey := range []string{
		"ghp_" + strings.Repeat("1", 36),
		"AKIA" + "IOSFODNN7EXAMPLE",
		"Bearer " + "ghp_" + strings.Repeat("2", 36),
		"https://user:pass@example.com",
	} {
		_, err := SanitizeMap(map[string]string{secretKey: "ok"})
		if err == nil {
			t.Fatalf("expected SanitizeMap to reject credential-pattern key %q", secretKey)
		}
		if strings.Contains(err.Error(), secretKey) {
			t.Fatalf("SanitizeMap error leaked secret key: %v", err)
		}
	}
}

func TestValidateOutputInputsAndResolvedOutputs(t *testing.T) {
	valid := []Input{
		{Key: "deployment_url", Env: "PREVIEW_URL", NeedsJobID: "deploy", Required: true},
		{Key: "VERSION", Required: false},
	}
	if _, err := ValidateInputs(valid, domain.TriggerEnvPrefix); err != nil {
		t.Fatalf("expected valid output_inputs, got %v", err)
	}
	for _, reserved := range []string{"PATH", "HOME", "CHEF_OUTPUT", "GITHUB_OUTPUT", "CHEF_TRIGGER_EVENT", "GOCACHE"} {
		if _, err := ValidateInputs([]Input{{Key: "k", Env: reserved}}, domain.TriggerEnvPrefix); err == nil {
			t.Fatalf("expected reserved env %q to be rejected", reserved)
		}
	}
	resolved := &Resolved{
		Env:   map[string]string{"PREVIEW_URL": "https://example.com"},
		Needs: map[string]string{"deploy.deployment_url": "https://example.com"},
	}
	if _, err := ValidateResolved(resolved, domain.TriggerEnvPrefix); err != nil {
		t.Fatalf("expected valid resolved outputs, got %v", err)
	}
	if _, err := ValidateResolved(&Resolved{Env: map[string]string{"GITHUB_OUTPUT": "/tmp/x"}}, domain.TriggerEnvPrefix); err == nil {
		t.Fatal("expected reserved resolved env to be rejected")
	}
	if _, err := ValidateResolved(nil, domain.TriggerEnvPrefix); err != nil {
		t.Fatalf("nil resolved should pass: %v", err)
	}
	if _, err := ValidateResolved(&Resolved{Needs: map[string]string{"bad=key": "v"}}, domain.TriggerEnvPrefix); err == nil {
		t.Fatal("expected invalid resolved needs key to be rejected")
	}
	if _, err := ValidateResolved(&Resolved{Env: map[string]string{"OK_ENV": "bad\x00val"}}, domain.TriggerEnvPrefix); err == nil {
		t.Fatal("expected null byte in resolved env value to be rejected")
	}
	if _, err := ValidateInputs([]Input{{Key: "k", Env: "1INVALID"}}, domain.TriggerEnvPrefix); err == nil {
		t.Fatal("expected invalid env identifier to be rejected")
	}
	if _, err := ValidateInputs([]Input{{Key: "k", NeedsJobID: "bad.id"}}, domain.TriggerEnvPrefix); err == nil {
		t.Fatal("expected invalid needs_job_id to be rejected")
	}
	if _, err := ValidateInputs([]Input{{Key: "bad-key"}}, domain.TriggerEnvPrefix); err == nil {
		t.Fatal("expected non-env key without env/needs_job_id to be rejected")
	}
}

func TestEncodeSanitizedJSONAndDecodeJSON(t *testing.T) {
	empty, err := EncodeSanitizedJSON(nil)
	if err != nil || empty != "" {
		t.Fatalf("empty encode got (%q, %v)", empty, err)
	}
	if _, err := EncodeSanitizedJSON(map[string]string{"bad=key": "v"}); err == nil {
		t.Fatal("expected invalid key error")
	}
	encoded, err := EncodeSanitizedJSON(map[string]string{
		"url":       "https://example.com",
		"api_token": "secret",
	})
	if err != nil || encoded == "" {
		t.Fatalf("EncodeSanitizedJSON: (%q, %v)", encoded, err)
	}
	decoded, err := DecodeJSON(encoded)
	if err != nil {
		t.Fatalf("DecodeJSON: %v", err)
	}
	if decoded["url"] != "https://example.com" || decoded["api_token"] != redact.RedactedValue {
		t.Fatalf("decoded=%#v", decoded)
	}
	if got, err := DecodeJSON(""); err != nil || got != nil {
		t.Fatalf("empty decode got (%#v, %v)", got, err)
	}
	if _, err := DecodeJSON("{not-json"); err == nil {
		t.Fatal("expected JSON syntax error")
	}
	if _, err := DecodeJSON(`{"bad=key":"v"}`); err == nil {
		t.Fatal("expected validation error on decoded invalid key")
	}
}
