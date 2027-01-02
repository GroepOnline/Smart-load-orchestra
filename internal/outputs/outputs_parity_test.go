package outputs

import (
	"encoding/json"
	"fmt"
	"maps"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redact"
)

func referenceValidateKey(key string) error {
	if key == "" {
		return fmt.Errorf("output key must not be empty")
	}
	if len(key) > MaxKeyBytes {
		return fmt.Errorf("output key exceeds %d bytes", MaxKeyBytes)
	}
	isStart := func(b byte) bool {
		return (b >= 'A' && b <= 'Z') || (b >= 'a' && b <= 'z') || b == '_'
	}
	if !isStart(key[0]) {
		return fmt.Errorf("output key must match ^[A-Za-z_][A-Za-z0-9_.-]{0,63}$")
	}
	for i := 1; i < len(key); i++ {
		b := key[i]
		if !isStart(b) && (b < '0' || b > '9') && b != '.' && b != '-' {
			return fmt.Errorf("output key must match ^[A-Za-z_][A-Za-z0-9_.-]{0,63}$")
		}
	}
	return nil
}

func referenceValidateEnvName(name, triggerPrefix string) error {
	if name == "" {
		return fmt.Errorf("env name must not be empty")
	}
	if len(name) > MaxKeyBytes {
		return fmt.Errorf("env name %q exceeds %d bytes", name, MaxKeyBytes)
	}
	for i, r := range name {
		if r == '_' || (r >= 'A' && r <= 'Z') || (r >= 'a' && r <= 'z') || (i > 0 && r >= '0' && r <= '9') {
			continue
		}
		return fmt.Errorf("env name %q is not a valid POSIX identifier", name)
	}
	upper := strings.ToUpper(name)
	switch upper {
	case "PATH", "HOME", "TMPDIR", "TEMP", "TMP", "CI", "GIT_TERMINAL_PROMPT",
		"CHEF_ARTIFACT_DIR", "CHEF_OUTPUT", "GITHUB_OUTPUT", "CHEF_STEP_SUMMARY", "GITHUB_STEP_SUMMARY",
		"GOPATH", "GOMODCACHE", "GOFLAGS", "CARGO_HOME", "RUSTUP_HOME",
		"PWD", "OLDPWD", "SHLVL", "_":
		return fmt.Errorf("env name %q overrides a reserved runtime variable", name)
	}
	if (triggerPrefix != "" && strings.HasPrefix(upper, triggerPrefix)) ||
		strings.HasPrefix(upper, "GITHUB_") ||
		strings.HasPrefix(upper, "RUNNER_") ||
		strings.Contains(upper, "CACHE") {
		return fmt.Errorf("env name %q overrides a reserved runtime variable", name)
	}
	return nil
}

func referenceDecodeJSON(raw string) (map[string]string, error) {
	if raw == "" {
		return nil, nil
	}
	var decoded map[string]string
	if err := json.Unmarshal([]byte(raw), &decoded); err != nil {
		return nil, err
	}
	if err := ValidateMap(decoded); err != nil {
		return nil, err
	}
	return decoded, nil
}

func assertErrParity(t *testing.T, label string, got, want error) {
	t.Helper()
	if (got == nil) != (want == nil) {
		t.Fatalf("%s: got err=%v, want err=%v", label, got, want)
	}
	if got != nil && got.Error() != want.Error() {
		t.Fatalf("%s: got err=%q, want err=%q", label, got.Error(), want.Error())
	}
}

func TestValidateKeyParityAllBytes(t *testing.T) {
	assertErrParity(t, "empty", ValidateKey(""), referenceValidateKey(""))
	assertErrParity(t, "too_long", ValidateKey(strings.Repeat("a", MaxKeyBytes+1)), referenceValidateKey(strings.Repeat("a", MaxKeyBytes+1)))
	for b := range 256 {
		s0 := string([]byte{byte(b)})
		assertErrParity(t, fmt.Sprintf("start_0x%02x", b), ValidateKey(s0), referenceValidateKey(s0))
		s1 := string([]byte{'a', byte(b)})
		assertErrParity(t, fmt.Sprintf("body_0x%02x", b), ValidateKey(s1), referenceValidateKey(s1))
	}
}

func TestValidateEnvNameParity(t *testing.T) {
	cases := []string{
		"",
		"_",
		"a",
		"A1_b2",
		"1A",
		"a-b",
		"a.b",
		"non_ascii_é",
		strings.Repeat("A", MaxKeyBytes),
		strings.Repeat("A", MaxKeyBytes+1),
		"path",
		"Path",
		"HOME",
		"tmpdir",
		"chef_output",
		"github_actions",
		"Runner_Temp",
		"my_cache_dir",
		"CHEF_TRIGGER_EVENT",
		"chef_trigger_sha",
		"VALID_ENV_NAME",
	}
	for _, tc := range cases {
		for _, prefix := range []string{"", domain.TriggerEnvPrefix, "CUSTOM_"} {
			got := ValidateEnvName(tc, prefix)
			want := referenceValidateEnvName(tc, prefix)
			assertErrParity(t, fmt.Sprintf("env=%q prefix=%q", tc, prefix), got, want)
		}
	}
}

func TestValidateMapErrorPrecedenceAndBounds(t *testing.T) {
	if err := ValidateMap(nil); err != nil {
		t.Fatalf("nil map: %v", err)
	}
	if err := ValidateMap(map[string]string{}); err != nil {
		t.Fatalf("empty map: %v", err)
	}
	// Invalid UTF-8 takes precedence over NUL byte.
	err := ValidateMap(map[string]string{"k": "ok\x00\xff"})
	if err == nil || !strings.Contains(err.Error(), "not valid UTF-8") {
		t.Fatalf("expected UTF-8 error before NUL error, got %v", err)
	}
	// Valid UTF-8 with NUL byte reports NUL error.
	err = ValidateMap(map[string]string{"k": "café\x00tail"})
	if err == nil || !strings.Contains(err.Error(), "contains NUL byte") {
		t.Fatalf("expected NUL error, got %v", err)
	}
	// Exact MaxKeys and MaxTotalBytes pass.
	exact := make(map[string]string, MaxKeys)
	for i := range MaxKeys {
		exact[fmt.Sprintf("k%02d", i)] = strings.Repeat("x", 1021)
	}
	if err := ValidateMap(exact); err != nil {
		t.Fatalf("exact 64KiB budget should pass, got %v", err)
	}
}

func TestSanitizeMapEdgeCasesAndPrecedence(t *testing.T) {
	if got, err := SanitizeMap(nil); err != nil || got != nil {
		t.Fatalf("nil SanitizeMap got (%v, %v)", got, err)
	}
	// Credential-pattern key rejection wins even when map exceeds MaxKeys.
	tooManyWithSecretKey := make(map[string]string, MaxKeys+1)
	for i := range MaxKeys {
		tooManyWithSecretKey[fmt.Sprintf("k%02d", i)] = "v"
	}
	tooManyWithSecretKey["AKIA"+"IOSFODNN7EXAMPLE"] = "v"
	err := func() error {
		_, e := SanitizeMap(tooManyWithSecretKey)
		return e
	}()
	if err == nil || err.Error() != "output key rejected: contains credential pattern" {
		t.Fatalf("expected credential pattern rejection, got %v", err)
	}
	// Redacted value expansion past MaxValueBytes must be caught.
	expanded := strings.Repeat("a", MaxValueBytes-10) + " Bearer x"
	if _, err := SanitizeMap(map[string]string{"note": expanded}); err == nil {
		t.Fatal("expected error when redaction expands value past MaxValueBytes")
	}
	// Redacted total expansion past MaxTotalBytes must be caught.
	overRedacted := make(map[string]string, 9)
	for i := range 8 {
		overRedacted[fmt.Sprintf("k%d", i)] = strings.Repeat("a", MaxValueBytes-13) + " Bearer x"
	}
	overRedacted["k8"] = strings.Repeat("b", 100)
	if _, err := SanitizeMap(overRedacted); err == nil {
		t.Fatal("expected error when redaction expands total past MaxTotalBytes")
	}
	// Over MaxKeys without credential keys fails with max keys error.
	tooMany := make(map[string]string, MaxKeys+1)
	for i := range MaxKeys + 1 {
		tooMany[fmt.Sprintf("k%02d", i)] = "v"
	}
	if _, err := SanitizeMap(tooMany); err == nil || !strings.Contains(err.Error(), "maximum of 64 keys") {
		t.Fatalf("expected max keys error, got %v", err)
	}
}

func TestValidateInputsAndResolvedEdgeCases(t *testing.T) {
	tooMany := make([]Input, MaxDependencyInputs+1)
	for i := range tooMany {
		tooMany[i] = Input{Key: "OK_KEY"}
	}
	if _, err := ValidateInputs(tooMany, domain.TriggerEnvPrefix); err == nil {
		t.Fatal("expected error for >MaxDependencyInputs")
	}
	field, err := ValidateInputs([]Input{{Key: "OK"}, {Key: "bad=key"}}, domain.TriggerEnvPrefix)
	if err == nil || field != "[1].key" {
		t.Fatalf("got (%q, %v), want [1].key error", field, err)
	}
	for _, badID := range []string{"a b", "a\tb", "a\rb", "a\nb", "a\x00b", "a.b", strings.Repeat("x", MaxKeyBytes+1)} {
		field, err = ValidateInputs([]Input{{Key: "k", NeedsJobID: badID}}, domain.TriggerEnvPrefix)
		if err == nil || field != "[0].needs_job_id" {
			t.Fatalf("badID=%q got (%q, %v)", badID, field, err)
		}
	}
	// Resolved bounds: >MaxKeys, >MaxValueBytes, >MaxTotalBytes.
	tooManyEnv := make(map[string]string, MaxKeys+1)
	for i := range MaxKeys + 1 {
		tooManyEnv[fmt.Sprintf("K_%02d", i)] = "v"
	}
	if field, err := ValidateResolved(&Resolved{Env: tooManyEnv}, domain.TriggerEnvPrefix); err == nil || field != ".env" {
		t.Fatalf("expected .env max keys error, got (%q, %v)", field, err)
	}
	overTotal := make(map[string]string, 9)
	for i := range 9 {
		overTotal[fmt.Sprintf("k%d", i)] = strings.Repeat("x", MaxValueBytes)
	}
	if field, err := ValidateResolved(&Resolved{Needs: overTotal}, domain.TriggerEnvPrefix); err == nil || field != ".needs" {
		t.Fatalf("expected .needs max total error, got (%q, %v)", field, err)
	}
}

func TestEncodeSanitizedJSONCanonicalParity(t *testing.T) {
	var ctrlBuf strings.Builder
	for b := byte(1); b < 0x20; b++ {
		ctrlBuf.WriteByte(b)
	}
	cases := []map[string]string{
		{"z": "1", "a": "2", "m": "3"},
		{
			"ctrl":       ctrlBuf.String(),
			"html":       `<script>&"'\</script>`,
			"separators": "before\u2028middle\u2029after",
			"utf8":       "Amsterdam €42 日本語 🚀",
			"api_token":  "secret-value",
			"note":       "Authorization: Bearer " + "ghp_" + strings.Repeat("3", 36),
		},
		makeBenchMap(MaxKeys, 64),
	}
	for i, tc := range cases {
		got, err := EncodeSanitizedJSON(tc)
		if err != nil {
			t.Fatalf("case %d EncodeSanitizedJSON: %v", i, err)
		}
		sanitized, err := SanitizeMap(tc)
		if err != nil {
			t.Fatalf("case %d SanitizeMap: %v", i, err)
		}
		wantBytes, err := json.Marshal(sanitized)
		if err != nil {
			t.Fatalf("case %d json.Marshal: %v", i, err)
		}
		if got != string(wantBytes) {
			t.Fatalf("case %d JSON mismatch:\ngot:  %s\nwant: %s", i, got, string(wantBytes))
		}
		decoded, err := DecodeJSON(got)
		if err != nil {
			t.Fatalf("case %d DecodeJSON: %v", i, err)
		}
		if !maps.Equal(decoded, sanitized) {
			t.Fatalf("case %d round-trip mismatch:\ngot:  %#v\nwant: %#v", i, decoded, sanitized)
		}
	}
	// Verify sensitive key redaction value in encoded JSON.
	enc, err := EncodeSanitizedJSON(map[string]string{"my_secret": "top-secret"})
	if err != nil || !strings.Contains(enc, redact.RedactedValue) {
		t.Fatalf("expected redacted value in %q (err=%v)", enc, err)
	}
}

func TestDecodeJSONEdgeCaseParity(t *testing.T) {
	cases := []string{
		"",
		"null",
		"  null  ",
		"{}",
		" \t\r\n { \n } \t ",
		`{"a":"simple","b":"line1\nline2\r\t\"\\\/\b\f"}`,
		`{"u":"\u003cscript\u003e\u2028\u2029\uD83D\uDE00"}`,
		`{"dup":"first","dup":"second"}`,
		`{"nullable":null}`,
		`{"utf8":"café\nnaïve"}`,
		`{"bad_utf8":"` + string([]byte{0xff, 0xfe}) + `"}`,
		`{"bad_utf8_esc":"` + string([]byte{0xff}) + `\n"}`,
		`{"bad=key":"v", broken`,
		`{"k":123}`,
		`{"k":"unterminated`,
		`{"k":"bad\x01ctrl"}`,
		`{"k":"raw` + "\x01" + `ctrl"}`,
		`{"k":"nul\u0000byte"}`,
		`{"k":"ok"} trailing`,
		`[]`,
		strings.Repeat(" ", MaxTotalBytes*4+1) + `{"a":"b"}`,
	}
	for _, raw := range cases {
		got, gotErr := DecodeJSON(raw)
		want, wantErr := referenceDecodeJSON(raw)
		assertErrParity(t, fmt.Sprintf("raw=%q", raw[:min(len(raw), 40)]), gotErr, wantErr)
		if gotErr == nil {
			if (got == nil) != (want == nil) || !maps.Equal(got, want) {
				t.Fatalf("raw=%q: got=%#v, want=%#v", raw[:min(len(raw), 40)], got, want)
			}
		}
	}
}
