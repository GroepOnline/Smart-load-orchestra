package outputs

import (
	"fmt"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func makeBenchMap(n, valLen int) map[string]string {
	m := make(map[string]string, n)
	val := strings.Repeat("a1b2c3d4", (valLen/8)+1)[:valLen]
	for i := range n {
		m[fmt.Sprintf("output_key_%02d", i)] = val
	}
	return m
}

func makeBenchMapWithSecrets() map[string]string {
	return map[string]string{
		"deployment_url": "https://preview.example.com/deployments/12345",
		"commit_sha":     "245b58ea2fefc9b3d0fe60dc4325d982a5f34537",
		"artifact_name":  "chef-runner-linux-amd64.tar.gz",
		"api_token":      "super-secret-token-value",
		"release_notes":  "Deployed build 42\nStatus: green\nTag: v1.2.3",
		"auth_header":    "Authorization: Bearer " + "ghp_" + strings.Repeat("1", 36),
		"region":         "eu-central-1",
		"duration_ms":    "1842",
	}
}

func makeBenchInputs(n int) []Input {
	inputs := make([]Input, n)
	for i := range n {
		inputs[i] = Input{
			Key:        fmt.Sprintf("deploy_out_%02d", i),
			Env:        fmt.Sprintf("DEPLOY_OUT_%02d", i),
			NeedsJobID: fmt.Sprintf("build_job_%02d", i),
			Required:   i%2 == 0,
		}
	}
	return inputs
}

func BenchmarkValidateKey(b *testing.B) {
	b.Run("ShortValid", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if err := ValidateKey("deployment_url"); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("MaxLenValid", func(b *testing.B) {
		key := "A" + strings.Repeat("a0_.-", 12) + "xyz"
		b.ReportAllocs()
		for b.Loop() {
			if err := ValidateKey(key); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Invalid", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if err := ValidateKey("bad=key"); err == nil {
				b.Fatal("expected error")
			}
		}
	})
}

func BenchmarkValidateEnvName(b *testing.B) {
	b.Run("ValidMixedCase", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if err := ValidateEnvName("Preview_Deploy_Url_01", domain.TriggerEnvPrefix); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("ValidUpper", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if err := ValidateEnvName("DEPLOY_ARTIFACT_SHA", domain.TriggerEnvPrefix); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Forbidden", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if err := ValidateEnvName("GITHUB_OUTPUT", domain.TriggerEnvPrefix); err == nil {
				b.Fatal("expected error")
			}
		}
	})
}

func BenchmarkValidateMap(b *testing.B) {
	b.Run("Small8Clean", func(b *testing.B) {
		m := makeBenchMap(8, 64)
		b.ReportAllocs()
		for b.Loop() {
			if err := ValidateMap(m); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Large32x1KiB", func(b *testing.B) {
		m := makeBenchMap(32, 1024)
		b.ReportAllocs()
		for b.Loop() {
			if err := ValidateMap(m); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("UTF8Values", func(b *testing.B) {
		m := map[string]string{
			"summary":  strings.Repeat("Status: geslaagd — €42 ✓\n", 16),
			"author":   "José García-López",
			"location": "Amsterdam / 日本語テスト",
			"notes":    strings.Repeat("line with utf8 café naïve résumé\n", 12),
		}
		b.ReportAllocs()
		for b.Loop() {
			if err := ValidateMap(m); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkSanitizeMap(b *testing.B) {
	b.Run("Clean8", func(b *testing.B) {
		m := makeBenchMap(8, 64)
		b.ReportAllocs()
		for b.Loop() {
			if _, err := SanitizeMap(m); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Clean32x512B", func(b *testing.B) {
		m := makeBenchMap(32, 512)
		b.ReportAllocs()
		for b.Loop() {
			if _, err := SanitizeMap(m); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("WithSecrets", func(b *testing.B) {
		m := makeBenchMapWithSecrets()
		b.ReportAllocs()
		for b.Loop() {
			if _, err := SanitizeMap(m); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkValidateInputs(b *testing.B) {
	inputs := makeBenchInputs(16)
	b.ReportAllocs()
	for b.Loop() {
		if _, err := ValidateInputs(inputs, domain.TriggerEnvPrefix); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkValidateResolved(b *testing.B) {
	resolved := &Resolved{
		Env:   makeBenchMap(8, 64),
		Needs: makeBenchMap(8, 64),
	}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := ValidateResolved(resolved, domain.TriggerEnvPrefix); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkEncodeSanitizedJSON(b *testing.B) {
	b.Run("Clean8", func(b *testing.B) {
		m := makeBenchMap(8, 64)
		b.ReportAllocs()
		for b.Loop() {
			if _, err := EncodeSanitizedJSON(m); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Clean32x512B", func(b *testing.B) {
		m := makeBenchMap(32, 512)
		b.ReportAllocs()
		for b.Loop() {
			if _, err := EncodeSanitizedJSON(m); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("WithSecretsAndEscapes", func(b *testing.B) {
		m := makeBenchMapWithSecrets()
		m["html_snippet"] = `<a href="https://example.com?a=1&b=2">ok</a>`
		b.ReportAllocs()
		for b.Loop() {
			if _, err := EncodeSanitizedJSON(m); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkDecodeJSON(b *testing.B) {
	smallJSON, err := EncodeSanitizedJSON(makeBenchMap(8, 64))
	if err != nil {
		b.Fatal(err)
	}
	largeJSON, err := EncodeSanitizedJSON(makeBenchMap(32, 512))
	if err != nil {
		b.Fatal(err)
	}
	escapedJSON, err := EncodeSanitizedJSON(map[string]string{
		"summary": "line1\nline2\t\"quoted\"\\path",
		"url":     "https://example.com/a/b",
		"author":  "José García",
		"sha":     "245b58ea2fefc9b3d0fe60dc4325d982a5f34537",
	})
	if err != nil {
		b.Fatal(err)
	}

	b.Run("Clean8", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := DecodeJSON(smallJSON); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Large32x512B", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := DecodeJSON(largeJSON); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("EscapedAndUTF8", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := DecodeJSON(escapedJSON); err != nil {
				b.Fatal(err)
			}
		}
	})
}
