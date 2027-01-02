package webhook

import (
	"bytes"
	"encoding/base64"
	"io"
	"net"
	"net/http"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func benchSyntheticSigningSecret(seed byte) string {
	raw := bytes.Repeat([]byte{seed, seed ^ 0x5a, seed + 7, seed ^ 0xa5}, 8)
	return strings.Join([]string{"whsec", base64.StdEncoding.EncodeToString(raw)}, "_")
}

func BenchmarkSignerSignSingleKey(b *testing.B) {
	signer, err := NewSigner([]string{benchSyntheticSigningSecret(0x11)})
	if err != nil {
		b.Fatal(err)
	}
	ts := time.Unix(1735700000, 0).UTC()
	payload := bytes.Repeat([]byte(`{"event":"job.finished","job_id":"job_01HZX","status":"ok"}`), 16)

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		sig, err := signer.Sign("msg_01JXYZ9876543210ABCDEF", ts, payload)
		if err != nil || sig == "" {
			b.Fatalf("Sign failed: %v", err)
		}
	}
}

func BenchmarkSignerSignDualKey(b *testing.B) {
	signer, err := NewSigner([]string{
		benchSyntheticSigningSecret(0x11),
		benchSyntheticSigningSecret(0x22),
	})
	if err != nil {
		b.Fatal(err)
	}
	ts := time.Unix(1735700000, 0).UTC()
	payload := bytes.Repeat([]byte(`{"event":"job.finished","job_id":"job_01HZX","status":"ok"}`), 16)

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		sig, err := signer.Sign("msg_01JXYZ9876543210ABCDEF", ts, payload)
		if err != nil || sig == "" {
			b.Fatalf("Sign failed: %v", err)
		}
	}
}

func BenchmarkSignerVerifySingleKey(b *testing.B) {
	signer, err := NewSigner([]string{benchSyntheticSigningSecret(0x33)})
	if err != nil {
		b.Fatal(err)
	}
	ts := time.Unix(1735700000, 0).UTC()
	payload := bytes.Repeat([]byte(`{"event":"job.finished","job_id":"job_01HZX","status":"ok"}`), 16)
	h := http.Header{}
	if err := signer.ApplyHeaders(h, "msg_01JXYZ9876543210ABCDEF", ts, payload); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if err := signer.Verify(payload, h, ts.Add(15*time.Second)); err != nil {
			b.Fatalf("Verify failed: %v", err)
		}
	}
}

func BenchmarkSignerVerifyDualKeyRotation(b *testing.B) {
	s1 := benchSyntheticSigningSecret(0x44)
	s2 := benchSyntheticSigningSecret(0x55)
	dual, err := NewSigner([]string{s1, s2})
	if err != nil {
		b.Fatal(err)
	}
	verifier, err := NewSigner([]string{s2})
	if err != nil {
		b.Fatal(err)
	}
	ts := time.Unix(1735700000, 0).UTC()
	payload := bytes.Repeat([]byte(`{"event":"job.finished","job_id":"job_01HZX","status":"ok"}`), 16)
	h := http.Header{}
	if err := dual.ApplyHeaders(h, "msg_01JXYZ9876543210ABCDEF", ts, payload); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if err := verifier.Verify(payload, h, ts.Add(10*time.Second)); err != nil {
			b.Fatalf("Verify failed: %v", err)
		}
	}
}

func BenchmarkSSRFIsBlockedPublicIPv4(b *testing.B) {
	addrs := []netip.Addr{
		netip.MustParseAddr("1.1.1.1"),
		netip.MustParseAddr("8.8.8.8"),
		netip.MustParseAddr("93.184.216.34"),
		netip.MustParseAddr("192.169.1.1"),
		netip.MustParseAddr("172.32.0.1"),
	}
	b.ReportAllocs()
	b.ResetTimer()
	var sink bool
	for b.Loop() {
		for _, a := range addrs {
			sink = isBlocked(a)
		}
	}
	if sink {
		b.Fatal("unexpected blocked public IPv4")
	}
}

func BenchmarkSSRFIsBlockedMixedIPv6(b *testing.B) {
	addrs := []netip.Addr{
		netip.MustParseAddr("2606:4700:4700::1111"),
		netip.MustParseAddr("2001:4860:4860::8888"),
		netip.MustParseAddr("::ffff:127.0.0.1"),
		netip.MustParseAddr("fe80::1"),
		netip.MustParseAddr("fc00::1"),
		netip.MustParseAddr("2001:db8::1"),
	}
	b.ReportAllocs()
	b.ResetTimer()
	var blockedCount int
	for b.Loop() {
		blockedCount = 0
		for _, a := range addrs {
			if isBlocked(a) {
				blockedCount++
			}
		}
	}
	if blockedCount != 4 {
		b.Fatalf("unexpected blockedCount=%d", blockedCount)
	}
}

func BenchmarkSSRFPublicAddrs(b *testing.B) {
	ips := []net.IP{
		net.ParseIP("93.184.216.34"),
		net.ParseIP("2606:2800:220:1:248:1893:25c8:1946"),
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		addrs, err := publicAddrs(ips)
		if err != nil || len(addrs) != 2 {
			b.Fatalf("publicAddrs failed: %v", err)
		}
	}
}

func BenchmarkSSRFHeaderBoundReader(b *testing.B) {
	raw := append(
		[]byte("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nX-Request-Id: req-0123456789abcdef\r\nCache-Control: no-store\r\nDate: Sat, 02 Jan 2027 12:00:00 GMT\r\n\r\n"),
		bytes.Repeat([]byte("body"), 256)...,
	)
	buf := make([]byte, 512)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		hb := &headerBoundReader{r: bytes.NewReader(raw), remaining: maxResponseHeaderBytes}
		for {
			_, err := hb.Read(buf)
			if err == io.EOF {
				break
			}
			if err != nil {
				b.Fatal(err)
			}
		}
	}
}

func BenchmarkIngestParseEvent(b *testing.B) {
	raw := []byte(`{"schema_version":"1","source":"spoor","type":"alert.triggered","subject":"node-eu-1","label":"critical","ts":"2027-01-02T12:00:00Z","message":"disk usage high","detail":{"region":"eu-west-1","host":"bc-edge-1","usage_pct":92.5}}`)
	h := http.Header{}
	h.Set(HeaderSpoorEventVersion, "1")

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		ev, errMsg := parseIngestEvent(raw, h)
		if errMsg != "" || ev.Source != "spoor" {
			b.Fatalf("parseIngestEvent failed: %s", errMsg)
		}
	}
}

func BenchmarkIngestEventShard(b *testing.B) {
	b.ReportAllocs()
	b.ResetTimer()
	var sink int64
	for b.Loop() {
		sink = ingestEventShard("spoor.alert.triggered:node-eu-west-1", 16)
	}
	if sink < 0 || sink >= 16 {
		b.Fatalf("invalid shard: %d", sink)
	}
}

func BenchmarkIngestCanonicalEventType(b *testing.B) {
	b.ReportAllocs()
	b.ResetTimer()
	var sink string
	for b.Loop() {
		sink = canonicalEventType("spoor", "spoor.alert.triggered")
	}
	if sink != "spoor.alert.triggered" {
		b.Fatalf("unexpected canonical type: %q", sink)
	}
}

func BenchmarkConnectorRenderPayload(b *testing.B) {
	del := Delivery{
		ID:        "evt_01JXYZ000000000000000001",
		EventType: "job.failed",
		Payload:   []byte(`{"id":"evt_01JXYZ000000000000000001","type":"job.failed","tenant":"t1","data":{"job_id":"job_123","exit_code":1,"region":"eu-west-1","service":"chef-runner"}}`),
		Connector: &domain.WebhookConnectorTemplate{
			Kind:      domain.WebhookConnectorKindLinear,
			Action:    "create_issue",
			DedupeKey: "{{event.type}}:{{data.job_id}}",
			Target:    map[string]string{"team": "ENG", "project": "P-1GR-36"},
			FieldMap: map[string]string{
				"title":       "Job {{data.job_id}} failed in {{data.region}}",
				"description": "Event {{event.id}} exited with {{data.exit_code}}",
				"static_tag":  "orchestra-alert",
			},
		},
	}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		out, err := renderConnectorPayload(del)
		if err != nil || len(out) == 0 {
			b.Fatalf("renderConnectorPayload failed: %v", err)
		}
	}
}

func BenchmarkConnectorRenderTemplateNoPlaceholders(b *testing.B) {
	vals := map[string]string{"event.id": "evt_1", "data.region": "eu-west-1"}
	b.ReportAllocs()
	b.ResetTimer()
	var sink string
	for b.Loop() {
		sink = renderTemplateString("orchestra-static-label-value", vals)
	}
	if sink != "orchestra-static-label-value" {
		b.Fatalf("unexpected result: %q", sink)
	}
}

func BenchmarkAuthFingerprint(b *testing.B) {
	cfg := &domain.WebhookAuth{
		Mode:                   domain.WebhookAuthModeClientCredentials,
		TokenURL:               "https://auth.example.com/oauth/token",
		ClientID:               "client-orchestra-prod",
		ClientSecretRef:        "secret://prod/oauth/client",
		ClientSecretAuthMethod: "client_secret_basic",
		Resource:               "https://hooks.example.com",
		Scope:                  "webhooks:write",
	}
	b.ReportAllocs()
	b.ResetTimer()
	var sink string
	for b.Loop() {
		sink = authFingerprint(cfg)
	}
	if sink == "" {
		b.Fatal("empty fingerprint")
	}
}

func BenchmarkRetryParseRetryAfterSeconds(b *testing.B) {
	now := time.Unix(1735700000, 0).UTC()
	b.ReportAllocs()
	b.ResetTimer()
	var d time.Duration
	var ok bool
	for b.Loop() {
		d, ok = parseRetryAfter("120", now)
	}
	if !ok || d != 120*time.Second {
		b.Fatalf("unexpected parseRetryAfter: %v %v", d, ok)
	}
}

func BenchmarkRetryParseRetryAfterHTTPDate(b *testing.B) {
	now := time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)
	raw := "Sat, 02 Jan 2027 12:01:30 GMT"
	b.ReportAllocs()
	b.ResetTimer()
	var d time.Duration
	var ok bool
	for b.Loop() {
		d, ok = parseRetryAfter(raw, now)
	}
	if !ok || d != 90*time.Second {
		b.Fatalf("unexpected parseRetryAfter: %v %v", d, ok)
	}
}

func BenchmarkRetryExpBackoffCap(b *testing.B) {
	p := RetryPolicy{
		InitialBackoff: 100 * time.Millisecond,
		MaxBackoff:     30 * time.Second,
		MaxRetryAfter:  60 * time.Second,
	}
	b.ReportAllocs()
	b.ResetTimer()
	var sink time.Duration
	for b.Loop() {
		sink = p.expBackoffCap(12)
	}
	if sink != 30*time.Second {
		b.Fatalf("unexpected cap: %v", sink)
	}
}

func BenchmarkDLQFormatIndexMember(b *testing.B) {
	ts := time.Date(2027, 1, 2, 12, 34, 56, 789012345, time.UTC)
	b.ReportAllocs()
	b.ResetTimer()
	var sink string
	for b.Loop() {
		sink = formatDeadLetterIndexMember(ts, "del_01JXYZ9876543210ABCDEF")
	}
	if sink == "" {
		b.Fatal("empty member")
	}
}

func BenchmarkDLQListLegacyPage(b *testing.B) {
	base := time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)
	entries := make([]DeadLetter, 512)
	for i := range entries {
		entries[i] = DeadLetter{
			ID:            "del_" + string(rune('a'+i%26)),
			FirstFailedAt: base.Add(time.Duration(i) * time.Second),
		}
	}
	cursor := &DeadLetterCursor{
		FirstFailedAt: base.Add(400 * time.Second),
		ID:            entries[400].ID,
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		page := listLegacyPage(entries, cursor, 25)
		if len(page.Items) != 25 || !page.HasMore {
			b.Fatalf("unexpected page: %+v", page)
		}
	}
}

func BenchmarkSnapshotNewMessageID(b *testing.B) {
	now := time.Unix(1735700000, 0).UTC()
	b.ReportAllocs()
	b.ResetTimer()
	var sink string
	for b.Loop() {
		sink = newSnapshotMessageID(now)
	}
	if !strings.HasPrefix(sink, "msg_") {
		b.Fatalf("unexpected msg id: %q", sink)
	}
}

func BenchmarkSnapshotIsHeaderToken(b *testing.B) {
	b.ReportAllocs()
	b.ResetTimer()
	var sink bool
	for b.Loop() {
		sink = isSnapshotHeaderToken("X-ChefGroep-Custom-Trace-Id")
	}
	if !sink {
		b.Fatal("expected valid header token")
	}
}
