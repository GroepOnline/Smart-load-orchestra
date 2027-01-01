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

	// Exceeding key length.
	if err := ValidateMap(map[string]string{strings.Repeat("k", MaxKeyBytes+1): "v"}); err == nil {
		t.Fatal("expected error for >128B key")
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
		"note":           "Authorization: Bearer ghp_123456789012345678901234567890123456",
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
	if strings.Contains(got["note"], "ghp_1234567890") {
		t.Fatalf("note leaked secret: %q", got["note"])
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
}
