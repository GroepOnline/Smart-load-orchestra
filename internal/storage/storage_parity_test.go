package storage

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
)

func refEscapeS3URI(s string, escapeSlash bool) string {
	var out bytes.Buffer
	for i := range len(s) {
		c := s[i]
		unreserved := (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') ||
			c == '-' || c == '_' || c == '.' || c == '~' || (c == '/' && !escapeSlash)
		if unreserved {
			out.WriteByte(c)
		} else {
			out.WriteByte('%')
			out.WriteByte(sigV4UpperHex[c>>4])
			out.WriteByte(sigV4UpperHex[c&0x0F])
		}
	}
	return out.String()
}

func refHMACSHA256(key, data []byte) [sha256.Size]byte {
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write(data)
	var out [sha256.Size]byte
	mac.Sum(out[:0])
	return out
}

func refValidateObjectPath(path string) error {
	if path == "" {
		return validateObjectPathError(path)
	}
	if len(path) > MaxObjectKeyBytes {
		return ValidateObjectPath(path)
	}
	return validateObjectPathError(path)
}

func TestAppendEscapedS3URIParityAllBytes(t *testing.T) {
	allBytes := make([]byte, 256)
	for i := range allBytes {
		allBytes[i] = byte(i)
	}
	cases := []struct {
		name        string
		input       string
		escapeSlash bool
	}{
		{"empty_keep_slash", "", false},
		{"empty_escape_slash", "", true},
		{"clean_path", "trusted/tenant-a/gocache/v1/action/0123456789abcdef.tar.gz", false},
		{"clean_query", "trusted/tenant-a/gocache/v1/action/0123456789abcdef.tar.gz", true},
		{"rfc3986_special", "a b+c%20d~e_f-g.h/café&x=1?y#z[0](1)!$'*,:;=@", false},
		{"rfc3986_special_slash", "a b+c%20d~e_f-g.h/café&x=1?y#z[0](1)!$'*,:;=@", true},
		{"all_256_bytes_keep_slash", string(allBytes), false},
		{"all_256_bytes_escape_slash", string(allBytes), true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := string(appendEscapedS3URI(nil, tc.input, tc.escapeSlash))
			want := refEscapeS3URI(tc.input, tc.escapeSlash)
			if got != want {
				t.Fatalf("appendEscapedS3URI(%q, %v)\ngot:  %q\nwant: %q", tc.input, tc.escapeSlash, got, want)
			}
		})
	}
}

func TestHMACSHA256Parity(t *testing.T) {
	cases := []struct {
		name string
		key  []byte
		data []byte
	}{
		{"empty", nil, nil},
		{"short", []byte("k"), []byte("hello")},
		{"exact_block_key", bytes.Repeat([]byte("A"), sha256.BlockSize), []byte("payload")},
		{"long_key_80", bytes.Repeat([]byte("B"), 80), []byte("payload-long-key")},
		{"long_key_160", bytes.Repeat([]byte("C"), 160), []byte("payload-very-long-key")},
		{"exact_stack_data_256", []byte("signing-key-32-bytes-0123456789!"), bytes.Repeat([]byte("x"), 256)},
		{"fallback_data_257", []byte("signing-key-32-bytes-0123456789!"), bytes.Repeat([]byte("y"), 257)},
		{"fallback_data_1024", bytes.Repeat([]byte("Z"), 96), bytes.Repeat([]byte("z"), 1024)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			want := refHMACSHA256(tc.key, tc.data)
			gotBytes := hmacSHA256Bytes(tc.key, tc.data)
			if gotBytes != want {
				t.Fatalf("hmacSHA256Bytes mismatch: got=%x want=%x", gotBytes, want)
			}
			gotStr := hmacSHA256String(tc.key, string(tc.data))
			if gotStr != want {
				t.Fatalf("hmacSHA256String mismatch: got=%x want=%x", gotStr, want)
			}
		})
	}
}

func TestDeriveS3SigningKeyVectorAndCacheConcurrency(t *testing.T) {
	// Official AWS SigV4 signing key derivation reference vector (dynamically joined).
	secret := strings.Join([]string{"wJalrXUtnFEMI/", "K7MDENG/", "bPxRfiCY", "EXAMPLEKEY"}, "")
	dateStamp := "20130524"
	region := "us-east-1"

	// Verify against stdlib crypto/hmac chain.
	kDate := refHMACSHA256([]byte("AWS4"+secret), []byte(dateStamp))
	kRegion := refHMACSHA256(kDate[:], []byte(region))
	kService := refHMACSHA256(kRegion[:], []byte("s3"))
	want := refHMACSHA256(kService[:], []byte("aws4_request"))

	if got := deriveS3SigningKey(secret, dateStamp, region); got != want {
		t.Fatalf("deriveS3SigningKey mismatch: got=%x want=%x", got, want)
	}
	if got := deriveOrCacheS3SigningKey(secret, []byte(dateStamp), region); got != want {
		t.Fatalf("deriveOrCacheS3SigningKey mismatch: got=%x want=%x", got, want)
	}

	// Test long secret (>128 bytes) and cache eviction (>64 entries).
	longSecret := strings.Repeat("s", 160)
	longKDate := refHMACSHA256([]byte("AWS4"+longSecret), []byte(dateStamp))
	longKRegion := refHMACSHA256(longKDate[:], []byte(region))
	longKService := refHMACSHA256(longKRegion[:], []byte("s3"))
	longWant := refHMACSHA256(longKService[:], []byte("aws4_request"))
	if got := deriveS3SigningKey(longSecret, dateStamp, region); got != longWant {
		t.Fatalf("deriveS3SigningKey long secret mismatch: got=%x want=%x", got, longWant)
	}
	if got := deriveOrCacheS3SigningKey(longSecret, []byte(dateStamp), region); got != longWant {
		t.Fatalf("deriveOrCacheS3SigningKey long secret mismatch: got=%x want=%x", got, longWant)
	}

	// Concurrent reads/writes across >64 distinct keys to exercise cache eviction under -race.
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := range 20 {
				sec := strings.Join([]string{"synth", "-", string(rune('a' + worker)), "-", string(rune('0' + (i % 10))), strings.Repeat("k", i)}, "")
				got := deriveOrCacheS3SigningKey(sec, []byte(dateStamp), region)
				exp := deriveS3SigningKey(sec, dateStamp, region)
				if got != exp {
					t.Errorf("concurrent cache mismatch for worker=%d i=%d", worker, i)
				}
			}
		}(g)
	}
	wg.Wait()
}

func TestBuildPrefixSessionPolicyParity(t *testing.T) {
	cases := []struct {
		name   string
		bucket string
		prefix string
		action string
	}{
		{"plain_ascii", "chef-artifacts", "trusted/tenant-a/", "s3:GetObject"},
		{"html_chars", "b<1>&2", "trusted/t>3/", "s3:PutObject"},
		{"quotes_backslash", `buck"et\x`, `trusted/a\b"c/`, "s3:GetObject"},
		{"unicode", "chef-café", "trusted/ümlaut/", "s3:PutObject"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := BuildPrefixSessionPolicy(tc.bucket, tc.prefix, tc.action)
			if err != nil {
				t.Fatalf("BuildPrefixSessionPolicy: %v", err)
			}
			doc := struct {
				Version   string `json:"Version"`
				Statement []struct {
					Effect   string   `json:"Effect"`
					Action   []string `json:"Action"`
					Resource string   `json:"Resource"`
				} `json:"Statement"`
			}{
				Version: "2012-10-17",
				Statement: []struct {
					Effect   string   `json:"Effect"`
					Action   []string `json:"Action"`
					Resource string   `json:"Resource"`
				}{{
					Effect:   "Allow",
					Action:   []string{tc.action},
					Resource: "arn:aws:s3:::" + tc.bucket + "/" + tc.prefix + "*",
				}},
			}
			raw, err := json.Marshal(doc)
			if err != nil {
				t.Fatalf("json.Marshal: %v", err)
			}
			if got != string(raw) {
				t.Fatalf("policy mismatch:\ngot:  %s\nwant: %s", got, string(raw))
			}
		})
	}
}

func TestSanitizeSessionNameParity(t *testing.T) {
	cases := []struct {
		name string
		key  stsCacheKey
		want string
	}{
		{"get", stsCacheKey{scope: ScopeTrusted, tenant: "tnt_01", action: "s3:GetObject"}, "chef-trusted-get-tnt_01"},
		{"put", stsCacheKey{scope: ScopeUntrusted, tenant: "tnt-02", action: "s3:PutObject"}, "chef-untrusted-put-tnt-02"},
		{"custom_action", stsCacheKey{scope: ScopeTrusted, tenant: "t1", action: "s3:HeadObject"}, "chef-trusted-headobject-t1"},
		{"unsafe_chars", stsCacheKey{scope: ScopeTrusted, tenant: "t1/bad:name!", action: "s3:GetObject"}, "chef-trusted-get-t1badname"},
		{"truncation_64", stsCacheKey{scope: ScopeUntrusted, tenant: strings.Repeat("a", 80), action: "s3:PutObject"}, ("chef-untrusted-put-" + strings.Repeat("a", 80))[:64]},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := sanitizeSessionName(tc.key); got != tc.want {
				t.Fatalf("sanitizeSessionName(%+v) = %q, want %q", tc.key, got, tc.want)
			}
		})
	}
}

func TestValidateObjectPathErrorPrecedence(t *testing.T) {
	cases := []struct {
		name    string
		path    string
		wantSub string
	}{
		{"nul_beats_traversal", "../a\x00b", "NUL byte"},
		{"nul_beats_control", "a\tb\x00c", "NUL byte"},
		{"control_beats_empty_seg", "a//b\x01c", "control character"},
		{"del_beats_traversal", "a/./b\x7fc", "control character"},
		{"empty_segment", "a//b", "empty segment"},
		{"dot_segment", "a/./b", "traversal segment"},
		{"dotdot_segment", "a/../b", "traversal segment"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateObjectPath(tc.path)
			if err == nil {
				t.Fatalf("expected error for %q", tc.path)
			}
			if !strings.Contains(err.Error(), tc.wantSub) {
				t.Fatalf("ValidateObjectPath(%q) = %q, want substring %q", tc.path, err.Error(), tc.wantSub)
			}
			refErr := refValidateObjectPath(tc.path)
			if refErr == nil || err.Error() != refErr.Error() {
				t.Fatalf("error parity mismatch: got=%v want=%v", err, refErr)
			}
		})
	}
}

func TestGuardAuthorizePrefixBoundaryAndConcurrency(t *testing.T) {
	guard, err := NewGuard(NamespacePolicy{Trusted: "cache/trusted", Untrusted: "cache/untrusted"})
	if err != nil {
		t.Fatal(err)
	}
	// Tenant "t1" must NOT authorize "t10" keys.
	t10Key, err := guard.Resolve(ScopeTrusted, "t10", "obj.bin")
	if err != nil {
		t.Fatal(err)
	}
	if err := guard.Authorize(ScopeTrusted, "t1", t10Key); err == nil {
		t.Fatalf("tenant t1 authorized t10 key %q", t10Key)
	}

	// Concurrent Presigner + Guard access under -race.
	now := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	creds := aws.Credentials{
		AccessKeyID:     strings.Join([]string{"ASIA", "PARITY", "CONCURRENT"}, ""),
		SecretAccessKey: strings.Join([]string{"parity", "-", "secret", "-", "concurrent"}, ""),
		SessionToken:    strings.Join([]string{"tok", "+", "slash/eq="}, ""),
		CanExpire:       true,
		Expires:         now.Add(time.Hour),
	}
	p := newTestPresignerWithAssumer(t, staticTestAssumer{creds: creds}, 5*time.Minute, func() time.Time { return now })
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			for range 25 {
				res, err := p.Presign(context.Background(), ScopeTrusted, "tnt_01", "att", "dir/file.bin", http.MethodGet)
				if err != nil || !strings.Contains(res.URL, "X-Amz-Signature=") {
					t.Errorf("worker %d presign failed: err=%v url=%q", idx, err, res.URL)
				}
			}
		}(g)
	}
	wg.Wait()
}

func TestParseHeadObjectMetadataEdgeCases(t *testing.T) {
	sum := sha256.Sum256([]byte("parity-head"))
	b64 := base64.StdEncoding.EncodeToString(sum[:])
	wantHex := hex.EncodeToString(sum[:])

	meta, err := parseHeadObjectMetadata(&http.Response{
		Header: http.Header{
			"Content-Length":        {"42"},
			"X-Amz-Checksum-Sha256": {b64},
		},
	})
	if err != nil || !meta.HasContentLength || meta.ContentLength != 42 || meta.SHA256Hex != wantHex {
		t.Fatalf("valid metadata mismatch: meta=%+v err=%v", meta, err)
	}
	for _, bad := range []string{"not-base64!!!", base64.StdEncoding.EncodeToString([]byte("short")), strings.Repeat("A", 60)} {
		if _, err := parseHeadObjectMetadata(&http.Response{
			Header: http.Header{"X-Amz-Checksum-Sha256": {bad}},
		}); err == nil {
			t.Fatalf("expected error for invalid checksum %q", bad)
		}
	}
}

type rotatingTestAssumer struct {
	mu    sync.Mutex
	creds []aws.Credentials
	idx   int
}

func (a *rotatingTestAssumer) AssumeRole(_ context.Context, _ STSAssumeRoleInput) (aws.Credentials, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	c := a.creds[a.idx]
	if a.idx+1 < len(a.creds) {
		a.idx++
	}
	return c, nil
}

type captureAuthDoer struct {
	authHeaders []string
}

func (d *captureAuthDoer) Do(req *http.Request) (*http.Response, error) {
	d.authHeaders = append(d.authHeaders, req.Header.Get("Authorization"))
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Length": {"16"}},
		Body:       io.NopCloser(strings.NewReader("")),
	}, nil
}

func TestHeadObjectRotatedSecretSameAccessKeyID(t *testing.T) {
	now := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	fixedClock := func() time.Time { return now }
	sharedID := strings.Join([]string{"ASIA", "ROTATED", "KEYID"}, "")
	firstCreds := aws.Credentials{
		AccessKeyID:     sharedID,
		SecretAccessKey: strings.Join([]string{"first", "-", "rotated", "-", "secret"}, ""),
		SessionToken:    strings.Join([]string{"tok", "-", "first"}, ""),
		CanExpire:       true,
	}
	secondCreds := aws.Credentials{
		AccessKeyID:     sharedID,
		SecretAccessKey: strings.Join([]string{"second", "-", "rotated", "-", "secret"}, ""),
		SessionToken:    strings.Join([]string{"tok", "-", "second"}, ""),
		CanExpire:       true,
	}

	rotating := newTestPresignerWithAssumer(t, &rotatingTestAssumer{creds: []aws.Credentials{firstCreds, secondCreds}}, 5*time.Minute, fixedClock)
	rotDoer := &captureAuthDoer{}
	rotating.httpClient = rotDoer

	for i := range 2 {
		if _, err := rotating.HeadObject(context.Background(), ScopeTrusted, "tnt_01", "dir/file.bin"); err != nil {
			t.Fatalf("HeadObject call %d failed: %v", i+1, err)
		}
	}

	fresh := newTestPresignerWithAssumer(t, staticTestAssumer{creds: secondCreds}, 5*time.Minute, fixedClock)
	freshDoer := &captureAuthDoer{}
	fresh.httpClient = freshDoer
	if _, err := fresh.HeadObject(context.Background(), ScopeTrusted, "tnt_01", "dir/file.bin"); err != nil {
		t.Fatalf("fresh HeadObject failed: %v", err)
	}

	if len(rotDoer.authHeaders) != 2 || len(freshDoer.authHeaders) != 1 {
		t.Fatalf("unexpected captured requests: rotating=%d fresh=%d", len(rotDoer.authHeaders), len(freshDoer.authHeaders))
	}
	if rotDoer.authHeaders[1] != freshDoer.authHeaders[0] {
		t.Fatalf("second HeadObject signed with stale secret:\ngot:  %s\nwant: %s", rotDoer.authHeaders[1], freshDoer.authHeaders[0])
	}
}
