package outputs

import (
	"encoding/json"
	"maps"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redact"
)

func FuzzValidateKey(f *testing.F) {
	for _, seed := range []string{"", "a", "_a", "A0_.-", "bad=key", "0digit", "non_ascii_é"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, key string) {
		got := ValidateKey(key)
		want := referenceValidateKey(key)
		if (got == nil) != (want == nil) {
			t.Fatalf("ValidateKey(%q): got=%v want=%v", key, got, want)
		}
		if got != nil && got.Error() != want.Error() {
			t.Fatalf("ValidateKey(%q): got=%q want=%q", key, got.Error(), want.Error())
		}
	})
}

func FuzzValidateEnvName(f *testing.F) {
	f.Add("PREVIEW_URL", domain.TriggerEnvPrefix)
	f.Add("github_output", domain.TriggerEnvPrefix)
	f.Add("chef_trigger_event", domain.TriggerEnvPrefix)
	f.Add("my_cache_var", "")
	f.Add("1INVALID", "")
	f.Add("non_ascii_é", "")
	f.Fuzz(func(t *testing.T, name, prefix string) {
		got := ValidateEnvName(name, prefix)
		want := referenceValidateEnvName(name, prefix)
		if (got == nil) != (want == nil) {
			t.Fatalf("ValidateEnvName(%q, %q): got=%v want=%v", name, prefix, got, want)
		}
		if got != nil && got.Error() != want.Error() {
			t.Fatalf("ValidateEnvName(%q, %q): got=%q want=%q", name, prefix, got.Error(), want.Error())
		}
	})
}

func referenceSanitizeMap(raw map[string]string) (map[string]string, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	patternRedactor := redact.DefaultPatternRedactor()
	for k := range raw {
		if _, changed := redact.ScrubStringValue(k); changed || patternRedactor.Scrub(k) != k {
			return nil, errKeyContainsCredential
		}
	}
	if err := ValidateMap(raw); err != nil {
		return nil, err
	}
	out := make(map[string]string, len(raw))
	for k, v := range raw {
		if redact.IsSensitiveKey(k) {
			out[k] = redact.RedactedValue
			continue
		}
		scrubbed, _ := redact.ScrubStringValue(v)
		out[k] = patternRedactor.Scrub(scrubbed)
	}
	if err := ValidateMap(out); err != nil {
		return nil, err
	}
	return out, nil
}

func FuzzSanitizeAndEncodeJSON(f *testing.F) {
	f.Add("deployment_url", "https://example.com", "api_token", "secret")
	f.Add("note", "line1\n<tag>&\"val\"\u2028", "sha", "deadbeef")
	f.Add("k", "Bearer "+"ghp_"+strings.Repeat("1", 36), "ok", "café")
	f.Fuzz(func(t *testing.T, k1, v1, k2, v2 string) {
		raw := map[string]string{k1: v1, k2: v2}
		gotMap, gotErr := SanitizeMap(raw)
		wantMap, wantErr := referenceSanitizeMap(raw)
		if (gotErr == nil) != (wantErr == nil) {
			t.Fatalf("SanitizeMap(%#v): gotErr=%v wantErr=%v", raw, gotErr, wantErr)
		}
		if gotErr == nil && !maps.Equal(gotMap, wantMap) {
			t.Fatalf("SanitizeMap(%#v): got=%#v want=%#v", raw, gotMap, wantMap)
		}

		gotJSON, gotJSONErr := EncodeSanitizedJSON(raw)
		if (gotJSONErr == nil) != (wantErr == nil) {
			t.Fatalf("EncodeSanitizedJSON(%#v): gotErr=%v wantErr=%v", raw, gotJSONErr, wantErr)
		}
		if gotJSONErr == nil {
			wantBytes, err := json.Marshal(wantMap)
			if err != nil {
				t.Fatalf("json.Marshal: %v", err)
			}
			if gotJSON != string(wantBytes) {
				t.Fatalf("EncodeSanitizedJSON(%#v):\ngot:  %s\nwant: %s", raw, gotJSON, string(wantBytes))
			}
			decoded, err := DecodeJSON(gotJSON)
			if err != nil {
				t.Fatalf("DecodeJSON(%q): %v", gotJSON, err)
			}
			if !maps.Equal(decoded, wantMap) {
				t.Fatalf("DecodeJSON round-trip: got=%#v want=%#v", decoded, wantMap)
			}
		}
	})
}

func FuzzDecodeJSON(f *testing.F) {
	for _, seed := range []string{
		"",
		"null",
		"{}",
		`{"a":"b"}`,
		`{"a":"line1\nline2\t\"\\"}`,
		`{"a":"\u003c\u2028"}`,
		`{"dup":"1","dup":"2"}`,
		`{"k":null}`,
		`{"bad=key":"v"}`,
		`{not-json`,
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		got, gotErr := DecodeJSON(raw)
		want, wantErr := referenceDecodeJSON(raw)
		if (gotErr == nil) != (wantErr == nil) {
			t.Fatalf("DecodeJSON(%q): gotErr=%v wantErr=%v", raw, gotErr, wantErr)
		}
		if gotErr == nil {
			if (got == nil) != (want == nil) || !maps.Equal(got, want) {
				t.Fatalf("DecodeJSON(%q): got=%#v want=%#v", raw, got, want)
			}
		}
	})
}
