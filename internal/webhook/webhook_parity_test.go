package webhook

import (
	"bytes"
	"cmp"
	"encoding/base64"
	"hash/fnv"
	"io"
	"math"
	"net/http"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	standardwebhooks "github.com/standard-webhooks/standard-webhooks/libraries/go"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func paritySyntheticSecret(seed byte) string {
	raw := bytes.Repeat([]byte{seed, seed + 3, seed ^ 0x3c, seed ^ 0xc3}, 8)
	return strings.Join([]string{"whsec", base64.StdEncoding.EncodeToString(raw)}, "_")
}

var refBlockedPrefixes = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),
	netip.MustParsePrefix("10.0.0.0/8"),
	netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("127.0.0.0/8"),
	netip.MustParsePrefix("169.254.0.0/16"),
	netip.MustParsePrefix("172.16.0.0/12"),
	netip.MustParsePrefix("192.0.0.0/24"),
	netip.MustParsePrefix("192.0.2.0/24"),
	netip.MustParsePrefix("192.31.196.0/24"),
	netip.MustParsePrefix("192.52.193.0/24"),
	netip.MustParsePrefix("192.88.99.0/24"),
	netip.MustParsePrefix("192.168.0.0/16"),
	netip.MustParsePrefix("192.175.48.0/24"),
	netip.MustParsePrefix("198.18.0.0/15"),
	netip.MustParsePrefix("198.51.100.0/24"),
	netip.MustParsePrefix("203.0.113.0/24"),
	netip.MustParsePrefix("224.0.0.0/4"),
	netip.MustParsePrefix("240.0.0.0/4"),
	netip.MustParsePrefix("::/128"),
	netip.MustParsePrefix("::1/128"),
	netip.MustParsePrefix("::/96"),
	netip.MustParsePrefix("64:ff9b::/96"),
	netip.MustParsePrefix("64:ff9b:1::/48"),
	netip.MustParsePrefix("100::/64"),
	netip.MustParsePrefix("2001::/32"),
	netip.MustParsePrefix("2001:10::/28"),
	netip.MustParsePrefix("2001:20::/28"),
	netip.MustParsePrefix("2001:db8::/32"),
	netip.MustParsePrefix("2002::/16"),
	netip.MustParsePrefix("fc00::/7"),
	netip.MustParsePrefix("fe80::/10"),
	netip.MustParsePrefix("ff00::/8"),
}

func refIsBlocked(addr netip.Addr) bool {
	addr = addr.WithZone("").Unmap()
	for _, p := range refBlockedPrefixes {
		if p.Contains(addr) {
			return true
		}
	}
	return false
}

func TestSignerParityAgainstReference(t *testing.T) {
	secrets := []string{
		paritySyntheticSecret(0x10),
		paritySyntheticSecret(0x20),
		strings.TrimPrefix(paritySyntheticSecret(0x30), "whsec_"),
	}
	signer, err := NewSigner(secrets)
	if err != nil {
		t.Fatalf("NewSigner: %v", err)
	}
	refs := make([]*standardwebhooks.Webhook, len(secrets))
	for i, s := range secrets {
		wh, err := standardwebhooks.NewWebhook(s)
		if err != nil {
			t.Fatalf("ref NewWebhook[%d]: %v", i, err)
		}
		refs[i] = wh
	}
	ts := time.Unix(1735700123, 0).UTC()
	payloads := [][]byte{
		nil,
		[]byte(`{}`),
		bytes.Repeat([]byte(`{"k":"v"}`), 512),
	}
	msgIDs := []string{"m", "msg_01JXYZ9876543210ABCDEF", strings.Repeat("long-id-", 30)}
	for _, id := range msgIDs {
		for _, payload := range payloads {
			got, err := signer.Sign(id, ts, payload)
			if err != nil {
				t.Fatalf("Sign(%q): %v", id, err)
			}
			wantParts := make([]string, len(refs))
			for i, ref := range refs {
				sig, err := ref.Sign(id, ts, payload)
				if err != nil {
					t.Fatalf("ref Sign: %v", err)
				}
				wantParts[i] = sig
			}
			if want := strings.Join(wantParts, " "); got != want {
				t.Fatalf("Sign mismatch for %q:\ngot  %q\nwant %q", id, got, want)
			}
			h := http.Header{}
			if err := signer.ApplyHeaders(h, id, ts, payload); err != nil {
				t.Fatalf("ApplyHeaders: %v", err)
			}
			if err := signer.Verify(payload, h, ts); err != nil {
				t.Fatalf("Verify failed: %v", err)
			}
		}
	}
	if _, err := NewSigner([]string{"whsec_"}); err == nil {
		t.Fatal("expected error for empty whsec_ secret")
	}
	if err := signer.Verify([]byte(`{}`), nil, ts); err == nil {
		t.Fatal("expected error for nil header")
	}
}

func TestSSRFIsBlockedParityAgainstReferenceCIDRs(t *testing.T) {
	if isBlocked(netip.Addr{}) != refIsBlocked(netip.Addr{}) {
		t.Fatal("invalid addr parity mismatch")
	}
	samples := []string{
		"0.0.0.0", "0.255.255.255", "1.0.0.0", "1.1.1.1",
		"9.255.255.255", "10.0.0.0", "10.255.255.255", "11.0.0.0",
		"100.63.255.255", "100.64.0.0", "100.127.255.255", "100.128.0.0",
		"126.255.255.255", "127.0.0.1", "128.0.0.0",
		"169.253.255.255", "169.254.169.254", "169.255.0.0",
		"172.15.255.255", "172.16.0.0", "172.31.255.255", "172.32.0.0",
		"192.0.0.0", "192.0.1.0", "192.0.2.1", "192.0.3.0",
		"192.31.196.1", "192.52.193.1", "192.88.99.1",
		"192.167.255.255", "192.168.1.1", "192.169.0.1", "192.175.48.1",
		"198.17.255.255", "198.18.0.1", "198.19.255.255", "198.20.0.1",
		"198.51.100.1", "203.0.113.1", "223.255.255.255", "224.0.0.1",
		"239.255.255.255", "240.0.0.0", "255.255.255.255",
		"::", "::1", "::ffff:127.0.0.1", "::ffff:8.8.8.8", "::0.0.0.2",
		"64:ff9b::1", "64:ff9b:0:1::1", "64:ff9b:1::1", "64:ff9b:2::1",
		"100::1", "100:0:0:1::1", "2001::1", "2001:1::1",
		"2001:10::1", "2001:1f:ffff::1", "2001:20::1", "2001:2f:ffff::1",
		"2001:30::1", "2001:db8::1", "2001:db9::1", "2002::1",
		"2003::1", "2606:4700:4700::1111",
		"fbff::1", "fc00::1", "fdff::1", "fe00::1",
		"fe7f::1", "fe80::1%eth0", "febf::1", "fec0::1", "ff00::1",
	}
	for _, s := range samples {
		addr := netip.MustParseAddr(s)
		if got, want := isBlocked(addr), refIsBlocked(addr); got != want {
			t.Errorf("isBlocked(%s) = %v; want %v", s, got, want)
		}
	}
}

func TestSSRFHeaderBoundReaderChunkParity(t *testing.T) {
	payload := append(
		[]byte("HTTP/1.1 200 OK\r\nX-A: 1\r\nX-B: 2\r\n\r\n"),
		bytes.Repeat([]byte("hello-world"), 20)...,
	)
	for _, chunkSize := range []int{1, 2, 3, 4, 5, 7, 13, 64} {
		hb := &headerBoundReader{r: bytes.NewReader(payload), remaining: 64}
		var out []byte
		buf := make([]byte, chunkSize)
		for {
			n, err := hb.Read(buf)
			out = append(out, buf[:n]...)
			if err == io.EOF {
				break
			}
			if err != nil {
				t.Fatalf("chunk=%d unexpected err: %v", chunkSize, err)
			}
		}
		if !bytes.Equal(out, payload) {
			t.Fatalf("chunk=%d output mismatch", chunkSize)
		}
		if !hb.unbounded {
			t.Fatalf("chunk=%d expected unbounded after header terminator", chunkSize)
		}
	}
	// Verify budget exhaustion without terminator fails closed.
	hb := &headerBoundReader{r: bytes.NewReader(bytes.Repeat([]byte("A"), 64)), remaining: 16}
	buf := make([]byte, 32)
	if _, err := hb.Read(buf); err != nil {
		t.Fatalf("first bounded read should succeed: %v", err)
	}
	if _, err := hb.Read(buf); err == nil {
		t.Fatal("expected error once header budget exhausted without terminator")
	}
}

func refIsReservedInternalEventNamespace(value string) bool {
	lower := strings.ToLower(strings.TrimSpace(value))
	for _, ns := range []string{
		"job", "attempt", "system", "approval", "ilb", "dlq",
		"platform_policy", "registration", "event_trigger", "internal",
	} {
		if lower == ns || strings.HasPrefix(lower, ns+".") {
			return true
		}
	}
	return false
}

func TestIngestParity(t *testing.T) {
	for _, key := range []string{"", "spoor.alert", "spoor.alert:node-1", "github.push:repo/x"} {
		h := fnv.New32a()
		_, _ = h.Write([]byte(key))
		want := int64(h.Sum32() % 16)
		if got := ingestEventShard(key, 16); got != want {
			t.Errorf("ingestEventShard(%q) = %d; want %d", key, got, want)
		}
	}
	nsCases := map[string]bool{
		"job": true, "JOB.started": true, " job.x ": true,
		"attempt.failed": true, "system": true, "approval.req": true,
		"ilb.score": true, "dlq.put": true, "platform_policy.upd": true,
		"registration.new": true, "event_trigger.fire": true, "internal.op": true,
		"jobs.started": false, "spoor.alert": false, "": false, "systemic": false,
		"SYSTEM": true, "ſystem": false, "ſystem.x": false, "İLB": true, "İnternal": true,
	}
	for input, want := range nsCases {
		got := isReservedInternalEventNamespace(input)
		if got != want {
			t.Errorf("isReservedInternalEventNamespace(%q) = %v; want %v", input, got, want)
		}
		if refGot := refIsReservedInternalEventNamespace(input); refGot != got {
			t.Errorf("reserved namespace parity mismatch for %q: got %v; reference %v", input, got, refGot)
		}
	}
	for _, s := range []string{"lower_key", "MixedCase", "UPPER", "ünicode_Ü", ""} {
		if got, want := toLowerASCIIFast(s), strings.ToLower(s); got != want {
			t.Errorf("toLowerASCIIFast(%q) = %q; want %q", s, got, want)
		}
	}
	if got := canonicalEventType("spoor", "spoor.alert"); got != "spoor.alert" {
		t.Errorf("canonicalEventType already prefixed = %q", got)
	}
	if got := canonicalEventType("spoor", "alert"); got != "spoor.alert" {
		t.Errorf("canonicalEventType unprefixed = %q", got)
	}
}

func TestConnectorAndAuthAndRetryAndDLQAndSnapshotParity(t *testing.T) {
	// Template rendering edge cases.
	vals := map[string]string{"a": "1", "b": "two"}
	tmplCases := map[string]string{
		"plain":          "plain",
		"{{a}}-{{ b }}":  "1-two",
		"{{missing}}ok":  "ok",
		"unclosed {{a":   "unclosed {{a",
		"{{a}} and {{b":  "1 and {{b",
		"pre {{a}} post": "pre 1 post",
	}
	for in, want := range tmplCases {
		if got := renderTemplateString(in, vals); got != want {
			t.Errorf("renderTemplateString(%q) = %q; want %q", in, got, want)
		}
	}

	// authFingerprint nil and field sensitivity.
	if authFingerprint(nil) != "null" {
		t.Fatal("nil authFingerprint mismatch")
	}
	baseAuth := &domain.WebhookAuth{Mode: domain.WebhookAuthModeClientCredentials, ClientID: "a", Scope: "bc"}
	otherAuth := &domain.WebhookAuth{Mode: domain.WebhookAuthModeClientCredentials, ClientID: "ab", Scope: "c"}
	if authFingerprint(baseAuth) == authFingerprint(otherAuth) {
		t.Fatal("authFingerprint collision between distinct field boundaries")
	}

	// expBackoffCap parity against iterative doubling.
	p := RetryPolicy{InitialBackoff: 100 * time.Millisecond, MaxBackoff: 30 * time.Second, MaxRetryAfter: time.Minute}
	for idx := -1; idx <= 70; idx++ {
		want := p.InitialBackoff
		for range max(idx, 0) {
			if want > p.MaxBackoff-want {
				want = p.MaxBackoff
				break
			}
			want *= 2
		}
		if got := p.expBackoffCap(idx); got != want {
			t.Fatalf("expBackoffCap(%d) = %v; want %v", idx, got, want)
		}
	}

	// parseRetryAfter parity.
	now := time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)
	for _, raw := range []string{
		"", "  ", "0", "45", "+10", "-5", "9999999999999999999999999",
		strconv.FormatInt(math.MaxInt64, 10),
		"Sat, 02 Jan 2027 12:01:30 GMT", "Sat, 02 Jan 2027 11:00:00 GMT", "invalid",
	} {
		gotD, gotOK := parseRetryAfter(raw, now)
		wantD, wantOK := refParseRetryAfter(raw, now)
		if gotD != wantD || gotOK != wantOK {
			t.Errorf("parseRetryAfter(%q) = (%v, %v); want (%v, %v)", raw, gotD, gotOK, wantD, wantOK)
		}
	}

	// DLQ index member and listLegacyPage parity.
	if got, want := formatDeadLetterIndexMember(now, "del_1"), "2027-01-02T12:00:00.000000000Z|del_1"; got != want {
		t.Errorf("formatDeadLetterIndexMember = %q; want %q", got, want)
	}
	entries := []DeadLetter{
		{ID: "a", FirstFailedAt: now},
		{ID: "b", FirstFailedAt: now},
		{ID: "a", FirstFailedAt: now.Add(time.Second)},
		{ID: "c", FirstFailedAt: now.Add(2 * time.Second)},
	}
	for _, cur := range []*DeadLetterCursor{nil, {FirstFailedAt: now, ID: "a"}, {FirstFailedAt: now, ID: "b"}, {FirstFailedAt: now.Add(3 * time.Second), ID: "z"}} {
		got := listLegacyPage(entries, cur, 2)
		want := refListLegacyPage(entries, cur, 2)
		if !slices.EqualFunc(got.Items, want.Items, func(a, b DeadLetter) bool { return a.ID == b.ID && a.FirstFailedAt.Equal(b.FirstFailedAt) }) || got.HasMore != want.HasMore {
			t.Errorf("listLegacyPage(%+v) = %+v; want %+v", cur, got, want)
		}
	}

	// Snapshot header token table parity across all 256 bytes.
	for b := range 256 {
		c := byte(b)
		want := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || strings.IndexByte("!#$%&'*+-.^_`|~", c) >= 0
		if got := isSnapshotHeaderToken(string([]byte{c})); got != want {
			t.Errorf("isSnapshotHeaderToken(0x%02x) = %v; want %v", c, got, want)
		}
	}
}

func refParseRetryAfter(raw string, now time.Time) (time.Duration, bool) {
	v := strings.TrimSpace(raw)
	if v == "" {
		return 0, false
	}
	if secs, err := strconv.ParseInt(v, 10, 64); err == nil {
		if secs < 0 {
			return 0, false
		}
		if secs > math.MaxInt64/int64(time.Second) {
			return time.Duration(math.MaxInt64), true
		}
		return time.Duration(secs) * time.Second, true
	}
	parsed, err := http.ParseTime(v)
	if err != nil {
		return 0, false
	}
	return max(parsed.Sub(now), 0), true
}

func refListLegacyPage(entries []DeadLetter, cursor *DeadLetterCursor, limit int) DeadLetterPage {
	start := 0
	if cursor != nil {
		cursorTime := cursor.FirstFailedAt.UTC()
		for start < len(entries) {
			c := entries[start].FirstFailedAt.UTC().Compare(cursorTime)
			if c > 0 || (c == 0 && cmp.Compare(entries[start].ID, cursor.ID) > 0) {
				break
			}
			start++
		}
	}
	rem := entries[start:]
	hasMore := len(rem) > limit
	if hasMore {
		rem = rem[:limit]
	}
	return DeadLetterPage{Items: rem, HasMore: hasMore, TotalDepth: len(entries)}
}
