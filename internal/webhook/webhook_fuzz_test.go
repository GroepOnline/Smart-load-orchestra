package webhook

import (
	"net/netip"
	"strings"
	"testing"
	"time"

	standardwebhooks "github.com/standard-webhooks/standard-webhooks/libraries/go"
)

func FuzzSSRFIsBlocked(f *testing.F) {
	f.Add([]byte{127, 0, 0, 1})
	f.Add([]byte{1, 1, 1, 1})
	f.Add([]byte{192, 168, 1, 1})
	f.Add([]byte{100, 64, 0, 1})
	f.Add([]byte{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff, 127, 0, 0, 1})
	f.Add([]byte{0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1})
	f.Add([]byte{0x26, 0x06, 0x47, 0x00, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1})

	f.Fuzz(func(t *testing.T, raw []byte) {
		addr, ok := netip.AddrFromSlice(raw)
		if !ok {
			return
		}
		if got, want := isBlocked(addr), refIsBlocked(addr); got != want {
			t.Fatalf("isBlocked(%s) = %v; want %v", addr, got, want)
		}
	})
}

func FuzzSignerSignParity(f *testing.F) {
	f.Add("msg_1", int64(1735700000), []byte(`{"ok":true}`))
	f.Add("", int64(0), []byte{})
	f.Add("msg_long_identifier_0123456789", int64(1614265330), []byte(`{"test":2432232314}`))

	secret := paritySyntheticSecret(0x77)
	signer, err := NewSigner([]string{secret})
	if err != nil {
		f.Fatal(err)
	}
	ref, err := standardwebhooks.NewWebhook(secret)
	if err != nil {
		f.Fatal(err)
	}

	f.Fuzz(func(t *testing.T, msgID string, tsUnix int64, payload []byte) {
		ts := time.Unix(tsUnix, 0).UTC()
		got, err := signer.Sign(msgID, ts, payload)
		if err != nil {
			t.Fatalf("Sign error: %v", err)
		}
		want, err := ref.Sign(msgID, ts, payload)
		if err != nil {
			t.Fatalf("ref Sign error: %v", err)
		}
		if got != want {
			t.Fatalf("Sign mismatch: got %q want %q", got, want)
		}
	})
}

func FuzzParseRetryAfterParity(f *testing.F) {
	f.Add("0")
	f.Add("120")
	f.Add("+42")
	f.Add("-1")
	f.Add("Sat, 02 Jan 2027 12:01:30 GMT")
	f.Add("9999999999999999999999999")
	f.Add("not-a-date")

	now := time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)
	f.Fuzz(func(t *testing.T, raw string) {
		gotD, gotOK := parseRetryAfter(raw, now)
		wantD, wantOK := refParseRetryAfter(raw, now)
		if gotD != wantD || gotOK != wantOK {
			t.Fatalf("parseRetryAfter(%q) = (%v, %v); want (%v, %v)", raw, gotD, gotOK, wantD, wantOK)
		}
	})
}

func FuzzRenderTemplateStringParity(f *testing.F) {
	f.Add("plain text")
	f.Add("{{a}}:{{ b }}")
	f.Add("{{a")
	f.Add("{{}}")
	f.Add("{{a}} {{missing}} {{b}}")

	vals := map[string]string{"a": "alpha", "b": "beta", "": "empty"}
	f.Fuzz(func(t *testing.T, tmpl string) {
		got := renderTemplateString(tmpl, vals)
		want := refRenderTemplateString(tmpl, vals)
		if got != want {
			t.Fatalf("renderTemplateString(%q) = %q; want %q", tmpl, got, want)
		}
	})
}

func refRenderTemplateString(tmpl string, values map[string]string) string {
	var b strings.Builder
	rest := tmpl
	for {
		start := strings.Index(rest, "{{")
		if start < 0 {
			b.WriteString(rest)
			return b.String()
		}
		b.WriteString(rest[:start])
		rest = rest[start+2:]
		end := strings.Index(rest, "}}")
		if end < 0 {
			b.WriteString("{{")
			b.WriteString(rest)
			return b.String()
		}
		key := strings.TrimSpace(rest[:end])
		if val, ok := values[key]; ok {
			b.WriteString(val)
		}
		rest = rest[end+2:]
	}
}
