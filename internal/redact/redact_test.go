package redact

import "testing"

func TestIsSensitiveKey(t *testing.T) {
	for _, key := range []string{
		"token", "TOKEN", "access_token", "bearerToken", "bearer", "Bearer",
		"secret", "client_secret", "password", "PASSWORD", "passphrase",
		"credential", "authorization", "Authorization", "api_key", "apiKey",
		"api-key", "X.API.Key", "dsn", "sentry_dsn", "private_key", "privateKey",
		"jwt", "jwt_token", "x-jwt", "cookie", "Cookie", "set-cookie",
	} {
		if !IsSensitiveKey(key) {
			t.Errorf("IsSensitiveKey(%q) = false; want true", key)
		}
	}
	for _, key := range []string{
		"method", "path", "status", "trace_id", "duration", "plane",
		"version", "pod", "node", "author", "autonomy", "cook", "jwl",
	} {
		if IsSensitiveKey(key) {
			t.Errorf("IsSensitiveKey(%q) = true; want false", key)
		}
	}
}

func TestScrubStringValue(t *testing.T) {
	cases := []struct {
		name        string
		in          string
		want        string
		wantChanged bool
	}{
		{name: "empty", in: "", want: "", wantChanged: false},
		{name: "benign", in: "job accepted in pool default", want: "job accepted in pool default", wantChanged: false},
		{name: "url userinfo", in: "redis://default:supersecret@valkey:6379/0", want: "redis://[REDACTED]@valkey:6379/0", wantChanged: true},
		{name: "bearer token", in: "Authorization: Bearer eyJhbGciOiJFUzI1NiJ9.abc.def", want: "Authorization: Bearer [REDACTED]", wantChanged: true},
		{name: "kv secret", in: "api_key=redacted_test_val status=ok", want: "api_key=[REDACTED] status=ok", wantChanged: true},
		{name: "json secret", in: `{"access_token":"tok_123","ok":true}`, want: `{"access_token":"[REDACTED]","ok":true}`, wantChanged: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, changed := ScrubStringValue(tc.in)
			if got != tc.want || changed != tc.wantChanged {
				t.Errorf("ScrubStringValue(%q) = (%q, %v); want (%q, %v)", tc.in, got, changed, tc.want, tc.wantChanged)
			}
			if gotStr := ScrubString(tc.in); gotStr != tc.want {
				t.Errorf("ScrubString(%q) = %q; want %q", tc.in, gotStr, tc.want)
			}
		})
	}
}
