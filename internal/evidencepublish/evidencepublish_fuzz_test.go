package evidencepublish

import (
	"net/url"
	"strings"
	"testing"
)

func FuzzWriteMarkdownCodeParity(f *testing.F) {
	for _, s := range []string{
		"",
		"go test ./...",
		`<script>alert("1") & 'x'</script>`,
		"line1\nline2\t\\slash\x00\x7f",
		"café 🚀 日本語",
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		var b strings.Builder
		writeMarkdownCode(&b, s)
		if got, want := b.String(), refMarkdownCode(s); got != want {
			t.Fatalf("writeMarkdownCode(%q) = %q, want %q", s, got, want)
		}
	})
}

func FuzzParseSequenceCursorParity(f *testing.F) {
	for _, s := range []string{
		"",
		"seq:",
		"seq:0",
		"seq:01",
		"seq:123456",
		"seq:9223372036854775807",
		"seq:9223372036854775808",
		"seq:-5",
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		got, gotErr := parseSequenceCursor(raw)
		want, wantErr := refParseSequenceCursor(raw)
		if (gotErr == nil) != (wantErr == nil) || got != want {
			t.Fatalf("parseSequenceCursor(%q)=(%d,%v), want (%d,%v)", raw, got, gotErr, want, wantErr)
		}
	})
}

func FuzzDecodeEvidenceCursorParity(f *testing.F) {
	for _, s := range []string{
		"",
		`{"version":2,"sequence_cursor":"seq:0"}`,
		`{"version":2,"sequence_cursor":"seq:999"}`,
		`{"version":2,"sequence_cursor":"seq:999"} extra`,
		`{"version":1,"processed_event_ids":["evt_01ARZ3NDEKTSV4RRFFQ69G5FAV"]}`,
		`{"version":2,"sequence_cursor":"seq:01"}`,
		`{"version":99}`,
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		got, gotErr := decodeEvidenceCursor(raw)
		want, wantErr := refDecodeEvidenceCursor(raw)
		if (gotErr == nil) != (wantErr == nil) {
			t.Fatalf("decodeEvidenceCursor(%q) err=%v, want err=%v", raw, gotErr, wantErr)
		}
		if gotErr == nil && (got.Version != want.Version || got.SequenceCursor != want.SequenceCursor || len(got.EventIDs) != len(want.EventIDs)) {
			t.Fatalf("decodeEvidenceCursor(%q)=%+v, want %+v", raw, got, want)
		}
	})
}

func FuzzBuildFilteredEventsPathParity(f *testing.F) {
	f.Add("seq:10", "attempt.completed", "job_1", 100, "seq")
	f.Add("", "", "", 0, "")
	f.Add("a b+c/d?e&f=g", "t y", "j/1", -1, "lex")
	f.Fuzz(func(t *testing.T, cursor, typ, jobID string, limit int, order string) {
		q := EventQuery{Cursor: cursor, Type: typ, JobID: jobID, Limit: limit, Order: order}
		if got, want := buildFilteredEventsPath(q), refBuildFilteredEventsPath(q); got != want {
			t.Fatalf("buildFilteredEventsPath(%+v) = %q, want %q", q, got, want)
		}
		if got, want := string(appendQueryEscaped(nil, cursor)), url.QueryEscape(cursor); got != want {
			t.Fatalf("appendQueryEscaped(%q) = %q, want %q", cursor, got, want)
		}
	})
}

func FuzzValidHTTPBaseURLParity(f *testing.F) {
	for _, s := range []string{
		"https://telemetry.example.test",
		"http://127.0.0.1:8080/v1",
		"http://[::1]:8080",
		"https://user:pass@example.test",
		"https://example.test?q=1",
		"https://example.test#f",
		"ftp://example.test",
		"",
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		trimmed := strings.TrimSuffix(raw, "/")
		if got, want := validHTTPBaseURL(trimmed), validHTTPBaseURLSlow(trimmed); got != want {
			t.Fatalf("validHTTPBaseURL(%q)=%v, want %v", trimmed, got, want)
		}
	})
}

func FuzzSplitRepositoryAndSHA1Parity(f *testing.F) {
	f.Add("GroepOnline/Smart-load-orchestra", "0123456789abcdef0123456789abcdef01234567")
	f.Add("a/b/c", "0123456789ABCDEF0123456789abcdef01234567")
	f.Add("", "")
	f.Fuzz(func(t *testing.T, repo, sha string) {
		o, r, err := splitRepository(repo)
		parts := strings.Split(repo, "/")
		wantOK := len(parts) == 2 && refRepositoryPartRe.MatchString(parts[0]) && refRepositoryPartRe.MatchString(parts[1])
		if (err == nil) != wantOK {
			t.Fatalf("splitRepository(%q) err=%v, wantOK=%v", repo, err, wantOK)
		}
		if wantOK && (o != parts[0] || r != parts[1]) {
			t.Fatalf("splitRepository(%q)=(%q,%q), want (%q,%q)", repo, o, r, parts[0], parts[1])
		}
		if got, want := isLowerHexSHA1(sha), refGitSHARe.MatchString(sha); got != want {
			t.Fatalf("isLowerHexSHA1(%q)=%v, want %v", sha, got, want)
		}
	})
}
