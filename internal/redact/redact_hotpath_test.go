package redact

import (
	"bytes"
	"cmp"
	"slices"
	"strings"
	"sync"
	"testing"
)

func referenceNormalizeKey(key string) string {
	return strings.NewReplacer("_", "", "-", "", ".", "", " ", "").
		Replace(strings.ToLower(key))
}

func referenceIsSensitiveKey(key string) bool {
	normalized := referenceNormalizeKey(key)
	for _, fragment := range sensitiveFragments {
		if strings.Contains(normalized, fragment) {
			return true
		}
	}
	return false
}

func referenceScrubStringValue(s string) (string, bool) {
	if s == "" {
		return s, false
	}
	out := urlCredPattern.ReplaceAllString(s, "${1}"+RedactedValue+"@")
	out = bearerPattern.ReplaceAllString(out, "${1}${2}"+RedactedValue)
	out = kvSecretRe.ReplaceAllString(out, "${1}${2}"+RedactedValue)
	out = jsonSecretRe.ReplaceAllString(out, "${1}"+RedactedValue+"${2}")
	return out, out != s
}

func referenceScrubCommonTokens(s string) string {
	out := pemBlockRe.ReplaceAllString(s, RedactedValue)
	out = pemHeaderRe.ReplaceAllString(out, RedactedValue)
	out = githubTokenRe.ReplaceAllString(out, RedactedValue)
	out = awsAccessKeyRe.ReplaceAllString(out, RedactedValue)
	out = vaultTokenRe.ReplaceAllString(out, RedactedValue)
	out = jwtTokenRe.ReplaceAllString(out, RedactedValue)
	out = urlCredPattern.ReplaceAllString(out, "${1}"+RedactedValue+"@")
	out = bearerPattern.ReplaceAllString(out, "${1}${2}"+RedactedValue)
	return out
}

func referenceExactScrub(patterns []string, s string) string {
	if s == "" {
		return s
	}
	out := s
	for _, pat := range patterns {
		if strings.Contains(out, pat) {
			out = strings.ReplaceAll(out, pat, RedactedValue)
		}
	}
	return referenceScrubCommonTokens(out)
}

func TestNormalizeAndSensitiveKey_EdgeCases(t *testing.T) {
	t.Parallel()
	longBenign := strings.Repeat("x_", 40) + "trace"
	longSensitive := strings.Repeat("x_", 40) + "API_Key"
	keys := []string{
		"",
		"a",
		"ab",
		"___",
		"a_b",
		"duration",
		"X-Request_Trace.ID",
		"X.API.Key",
		"X-Clé_Token-Ü",
		"API_KEY",
		"ſecret",
		"  Pass-Phrase.Value  ",
		longBenign,
		longSensitive,
	}
	for _, k := range keys {
		gotNorm := NormalizeKey(k)
		wantNorm := referenceNormalizeKey(k)
		if gotNorm != wantNorm {
			t.Errorf("NormalizeKey(%q) = %q; want %q", k, gotNorm, wantNorm)
		}
		gotSens := IsSensitiveKey(k)
		wantSens := referenceIsSensitiveKey(k)
		if gotSens != wantSens {
			t.Errorf("IsSensitiveKey(%q) = %v; want %v", k, gotSens, wantSens)
		}
	}
}

func TestScrubStringValue_DifferentialEdgeCases(t *testing.T) {
	t.Parallel()
	cases := []string{
		"",
		"plain message without delimiters",
		"status=200 duration_ms=12 pool=default",
		`{"status":"ok","pool":"eu-west-1"}`,
		"https://user:pass@example.com/path?a=1",
		"https://example.com/no-creds@here",
		"Authorization: bEaReR tok_12345",
		"Authorization: Bea\u017fer tok_12345",
		"api_\u212aey=kelvin_secret_val",
		"\u017fecret=long_s_secret_val",
		`{"api_\u212aey":"kelvin_json_val"}`,
		"passwd=abc123;dsn=postgres://host/db",
		"private-key: topsecretvalue",
		"cookie=session_xyz credential=cred_999",
		`{"jwt":"eyJabc","passphrase":"my phrase here"}`,
	}
	for _, in := range cases {
		got, gotChanged := ScrubStringValue(in)
		want, wantChanged := referenceScrubStringValue(in)
		if got != want || gotChanged != wantChanged {
			t.Errorf("ScrubStringValue(%q) = (%q, %v); want (%q, %v)", in, got, gotChanged, want, wantChanged)
		}
	}
}

func TestLogRedactor_AllTokenVariantsAndNilReceiver(t *testing.T) {
	t.Parallel()
	var nilR *LogRedactor
	nilR.AddSecrets([]byte("ignored"))
	if nilR.MaxPatternLen() != 0 {
		t.Fatalf("nil MaxPatternLen() = %d; want 0", nilR.MaxPatternLen())
	}
	if got := nilR.Scrub(""); got != "" {
		t.Fatalf("nil Scrub(\"\") = %q; want empty", got)
	}
	if got := nilR.ScrubBytes(nil); got != nil {
		t.Fatalf("nil ScrubBytes(nil) = %v; want nil", got)
	}

	tokens := []string{
		"ghp_" + strings.Repeat("A", 24),
		"gho_" + strings.Repeat("B", 24),
		"ghu_" + strings.Repeat("C", 24),
		"ghs_" + strings.Repeat("D", 24),
		"ghr_" + strings.Repeat("E", 24),
		"github_pat_" + strings.Repeat("F", 24),
		"AKIA" + strings.Repeat("1", 16),
		"ASIA" + strings.Repeat("2", 16),
		"hvs." + strings.Repeat("a", 24),
		"s." + strings.Repeat("b", 24),
		"eyJ" + strings.Repeat("x", 12) + ".eyJ" + strings.Repeat("y", 12) + "." + strings.Repeat("z", 12),
		"-----BEGIN RSA " + "PRIVATE KEY-----\nbody\n-----END RSA " + "PRIVATE KEY-----",
		"-----BEGIN EC " + "PRIVATE KEY----- truncated",
		"https://u:p@host.internal/repo",
		"Authorization: Bearer tok_xyz",
	}
	for _, tok := range tokens {
		line := "prefix " + tok + " suffix"
		got := nilR.Scrub(line)
		want := referenceScrubCommonTokens(line)
		if got != want {
			t.Errorf("Scrub(%q) = %q; want %q", line, got, want)
		}
		gotBytes := string(nilR.ScrubBytes([]byte(line)))
		if gotBytes != want {
			t.Errorf("ScrubBytes(%q) = %q; want %q", line, gotBytes, want)
		}
	}
}

func TestLogRedactor_ExactMatcherEdgeCases(t *testing.T) {
	t.Parallel()
	// Single pattern fast path (direct newExactMatcher with 1 pattern).
	single := newExactMatcher([]string{"unique-secret"}, len("unique-secret"))
	if !single.hasAnyMatch("foo unique-secret bar") || single.hasAnyMatch("foo bar") {
		t.Fatal("single-pattern hasAnyMatch failed")
	}
	if !single.hasAnyMatchBytes([]byte("foo unique-secret bar")) || single.hasAnyMatchBytes([]byte("foo bar")) {
		t.Fatal("single-pattern hasAnyMatchBytes failed")
	}

	// Overlapping precedence ("bcdef" len 5 beats "abcd" len 4), secret substring
	// of [REDACTED] ("ACT"), short secret (<3 ignored), duplicate secret, and
	// very long secret (>255 bytes to test wmMaxWindow cap).
	longSecret := "long-secret-" + strings.Repeat("Q", 300)
	r := NewLogRedactor([][]byte{
		[]byte("ab"),
		[]byte("abcd"),
		[]byte("bcdef"),
		[]byte("ACT"),
		[]byte(longSecret),
	})
	// Duplicate call must be idempotent.
	r.AddSecrets([]byte("abcd"), []byte("x"))
	if r.MaxPatternLen() < len(longSecret) {
		t.Fatalf("MaxPatternLen() = %d; want >= %d", r.MaxPatternLen(), len(longSecret))
	}

	patterns := slices.Clone(r.exactPatterns)
	slices.SortFunc(patterns, func(a, b string) int {
		if len(a) != len(b) {
			return cmp.Compare(len(b), len(a))
		}
		return cmp.Compare(a, b)
	})

	inputs := []string{
		"",
		"clean log line with no secrets at all",
		"abcdef",
		"prefix " + longSecret + " suffix",
		"contains ACT inside text",
		"both abcd and bcdef and " + longSecret,
	}
	for _, in := range inputs {
		got := r.Scrub(in)
		want := referenceExactScrub(patterns, in)
		if got != want {
			t.Errorf("Scrub(%q) = %q; want %q", in, got, want)
		}
		if gotB := string(r.ScrubBytes([]byte(in))); gotB != want {
			t.Errorf("ScrubBytes(%q) = %q; want %q", in, gotB, want)
		}
	}
}

func TestLogRedactor_ConcurrentAddAndScrub(t *testing.T) {
	t.Parallel()
	r := NewLogRedactor([][]byte{[]byte("initial-secret-000")})
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := range 50 {
			r.AddSecrets([]byte("dynamic-secret-" + strings.Repeat("a", i%10+3)))
		}
	}()
	go func() {
		defer wg.Done()
		for range 200 {
			_ = r.Scrub("line with initial-secret-000 and status=ok")
			_ = r.MaxPatternLen()
		}
	}()
	wg.Wait()
}

func TestRedactBatchAndStreamRedactor_EdgeCases(t *testing.T) {
	t.Parallel()
	r := NewLogRedactor([][]byte{[]byte("batch-secret-value")})
	if got := r.RedactBatch(nil, 100); got != nil {
		t.Fatalf("RedactBatch(nil) = %v; want nil", got)
	}
	// Empty neighbor, non-crossing secret, and maxMessageBytes truncation.
	msgs := []string{"", "msg with batch-secret-value inside", "clean tail message"}
	got := r.RedactBatch(msgs, 16)
	if len(got) != 3 || got[0] != "" || len(got[1]) != 16 || len(got[2]) != 16 {
		t.Fatalf("unexpected RedactBatch result: %q", got)
	}

	// StreamRedactor: nil redactor, maxPendingBytes < 1 (overlap == 0), empty ops.
	sr := NewStreamRedactor(nil, 0)
	if sr.Write(nil) != nil || sr.Flush() != nil || sr.PeekRedacted() != nil {
		t.Fatal("expected nil on empty StreamRedactor operations")
	}
	// Clean overflow with overlap == 0.
	if emit := sr.Write([]byte("hello world")); string(emit) != "hello world" {
		t.Fatalf("clean overlap=0 emit = %q; want %q", emit, "hello world")
	}
	// Dirty overflow with overlap == 0.
	ghTok := "ghp_" + strings.Repeat("M", 24)
	if emit := sr.Write([]byte("tok=" + ghTok)); !bytes.Contains(emit, []byte(RedactedValue)) {
		t.Fatalf("dirty overlap=0 emit = %q; want redacted", emit)
	}

	// Clean newline holdback vs PEM holdback.
	sr2 := NewStreamRedactor(r, 1024)
	pemLine := "ok line\n-----BEGIN " + "PRIVATE KEY-----\n" + strings.Repeat("A", 140)
	emitted := sr2.Write([]byte(pemLine))
	flushed := sr2.Flush()
	combined := append(emitted, flushed...)
	if !bytes.Contains(combined, []byte(RedactedValue)) {
		t.Fatalf("expected PEM header redaction across write+flush, got %q", combined)
	}
}

func FuzzNormalizeKey(f *testing.F) {
	for _, seed := range []string{"", "token", "API_Key", "X-Trace.ID", "Clé_Ü", "a_b-c.d e"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, key string) {
		if got, want := NormalizeKey(key), referenceNormalizeKey(key); got != want {
			t.Fatalf("NormalizeKey(%q) = %q; want %q", key, got, want)
		}
		if got, want := IsSensitiveKey(key), referenceIsSensitiveKey(key); got != want {
			t.Fatalf("IsSensitiveKey(%q) = %v; want %v", key, got, want)
		}
	})
}

func FuzzScrubStringValue(f *testing.F) {
	for _, seed := range []string{
		"",
		"status=200 ok",
		"redis://u:p@host:6379",
		"Authorization: Bearer abc123",
		`{"api_key":"secret123"}`,
		"api_\u212aey=kelvin",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, s string) {
		got, gotChanged := ScrubStringValue(s)
		want, wantChanged := referenceScrubStringValue(s)
		if got != want || gotChanged != wantChanged {
			t.Fatalf("ScrubStringValue(%q) = (%q, %v); want (%q, %v)", s, got, gotChanged, want, wantChanged)
		}
	})
}

func FuzzLogRedactorScrub(f *testing.F) {
	r := NewLogRedactor([][]byte{[]byte("secret-alpha-123"), []byte("bcdef"), []byte("abcd")})
	patterns := slices.Clone(r.exactPatterns)
	for _, seed := range []string{
		"",
		"clean log line",
		"prefix secret-alpha-123 suffix",
		"abcdef",
		"ghp_" + strings.Repeat("Z", 24),
		"AKIA" + strings.Repeat("9", 16),
		"Authorization: Bearer tok",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, s string) {
		got := r.Scrub(s)
		want := referenceExactScrub(patterns, s)
		if got != want {
			t.Fatalf("Scrub(%q) = %q; want %q", s, got, want)
		}
		if gotB := string(r.ScrubBytes([]byte(s))); gotB != want {
			t.Fatalf("ScrubBytes(%q) = %q; want %q", s, gotB, want)
		}
	})
}
