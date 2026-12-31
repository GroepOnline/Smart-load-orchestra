package redact

import (
	"bytes"
	"encoding/base64"
	"net/url"
	"strings"
	"testing"
)

func TestLogRedactor_ExactSecretEncodings(t *testing.T) {
	t.Parallel()
	secret := strings.Join([]string{"fixture", "val+with space=12345"}, "/")
	r := NewLogRedactor([][]byte{[]byte(secret)})

	variants := []struct {
		name  string
		input string
	}{
		{"raw", "raw=" + secret + " end"},
		{"base64_std", "b64=" + base64.StdEncoding.EncodeToString([]byte(secret))},
		{"base64_raw", "b64raw=" + base64.RawStdEncoding.EncodeToString([]byte(secret))},
		{"base64_url", "b64url=" + base64.URLEncoding.EncodeToString([]byte(secret))},
		{"query_escaped", "q=" + url.QueryEscape(secret)},
		{"path_escaped", "p=" + url.PathEscape(secret)},
	}
	for _, tc := range variants {
		got := r.Scrub(tc.input)
		if strings.Contains(got, secret) || !strings.Contains(got, RedactedValue) {
			t.Fatalf("%s: expected redaction, got %q", tc.name, got)
		}
	}
}

func TestLogRedactor_CommonTokenPatterns(t *testing.T) {
	t.Parallel()
	r := DefaultPatternRedactor()

	ghTok := "ghp_" + strings.Repeat("A", 36)
	awsKey := "AKIA" + strings.Repeat("Z", 16)
	vaultTok := "hvs." + strings.Repeat("B", 24)
	jwtTok := "eyJ" + strings.Repeat("a", 12) + ".eyJ" + strings.Repeat("b", 12) + "." + strings.Repeat("c", 12)
	pemBlock := "-----BEGIN " + "PRIVATE KEY-----\nMIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcw\n-----END " + "PRIVATE KEY-----"
	urlCred := "https://x-access-token:supersecret@github.com/org/repo.git"
	bearer := "Authorization: Bearer my-ephemeral-token-value"

	inputs := []struct {
		name    string
		line    string
		leaked  string
	}{
		{"github", "pushed with " + ghTok, ghTok},
		{"aws", "key=" + awsKey, awsKey},
		{"vault", "vault=" + vaultTok, vaultTok},
		{"jwt", "jwt=" + jwtTok, jwtTok},
		{"pem", pemBlock, "MIIEvQIBADAN"},
		{"url_cred", "clone " + urlCred, "supersecret"},
		{"bearer", bearer, "my-ephemeral-token-value"},
	}
	for _, tc := range inputs {
		got := r.Scrub(tc.line)
		if strings.Contains(got, tc.leaked) {
			t.Fatalf("%s: leaked secret in %q", tc.name, got)
		}
		if !strings.Contains(got, RedactedValue) {
			t.Fatalf("%s: expected %q in %q", tc.name, RedactedValue, got)
		}
	}
	// Normal workload output with empty brackets must not be corrupted.
	if got := r.Scrub("TOKEN=[]"); got != "TOKEN=[]" {
		t.Fatalf("unexpected false positive redaction: got %q", got)
	}
}

func TestStreamRedactor_AcrossChunkBoundaries(t *testing.T) {
	t.Parallel()
	secret := "ultra-secret-deploy-token-987654321"
	r := NewLogRedactor([][]byte{[]byte(secret)})
	sr := NewStreamRedactor(r, 4096)

	var out bytes.Buffer
	payload := "prefix " + secret + " suffix " + base64.StdEncoding.EncodeToString([]byte(secret)) + " tail"
	for i := 0; i < len(payload); i += 5 {
		end := min(i+5, len(payload))
		out.Write(sr.Write([]byte(payload[i:end])))
	}
	out.Write(sr.Flush())

	got := out.String()
	if strings.Contains(got, secret) || strings.Contains(got, base64.StdEncoding.EncodeToString([]byte(secret))) {
		t.Fatalf("stream redactor leaked secret across chunk boundary: %q", got)
	}
	if !strings.Contains(got, "prefix ") || !strings.Contains(got, " tail") {
		t.Fatalf("stream redactor lost non-secret context: %q", got)
	}
}

func TestStreamRedactor_BoundedMemory(t *testing.T) {
	t.Parallel()
	secret := "secret-" + strings.Repeat("x", 100)
	r := NewLogRedactor([][]byte{[]byte(secret)})
	sr := NewStreamRedactor(r, 64)

	chunk := bytes.Repeat([]byte("a"), 200)
	emitted := sr.Write(chunk)
	if len(emitted) == 0 {
		t.Fatal("expected bounded stream redactor to emit bytes when input exceeds maxBufferBytes")
	}
	if len(sr.PeekRedacted()) > 64 {
		t.Fatalf("pending holdback exceeded maxBufferBytes=64: got %d", len(sr.PeekRedacted()))
	}
}

func TestLogRedactor_RedactBatchAcrossMessages(t *testing.T) {
	t.Parallel()
	r := DefaultPatternRedactor()
	ghTok := "ghp_" + strings.Repeat("K", 36)
	splitAt := len(ghTok) / 2
	msgs := []string{
		"part1:" + ghTok[:splitAt],
		ghTok[splitAt:] + ":part2",
	}
	got := r.RedactBatch(msgs, 4096)
	joined := strings.Join(got, "")
	if strings.Contains(joined, ghTok) {
		t.Fatalf("RedactBatch leaked token split across messages: %q", joined)
	}
	if !strings.Contains(joined, RedactedValue) {
		t.Fatalf("expected %q in %q", RedactedValue, joined)
	}
}
