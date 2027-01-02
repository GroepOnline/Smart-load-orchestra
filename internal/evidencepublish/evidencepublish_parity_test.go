package evidencepublish

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"io"
	"math"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	githubbridge "github.com/GroepOnline/Smart-load-orchestra/internal/github"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
)

var (
	refRepositoryPartRe = regexp.MustCompile(`^[A-Za-z0-9_.-]+$`)
	refGitSHARe         = regexp.MustCompile(`^[0-9a-f]{40}$`)
)

func refMarkdownCode(value string) string {
	return "<code>" + html.EscapeString(strconv.Quote(value)) + "</code>"
}

func refBuildFilteredEventsPath(query EventQuery) string {
	path := "/v1/telemetry/events"
	q := url.Values{}
	if query.Cursor != "" {
		q.Set("cursor", query.Cursor)
	}
	if query.Type != "" {
		q.Set("type", query.Type)
	}
	if query.JobID != "" {
		q.Set("job_id", query.JobID)
	}
	if query.Limit > 0 {
		q.Set("limit", strconv.Itoa(query.Limit))
	}
	if query.Order != "" {
		q.Set("order", query.Order)
	}
	if len(q) > 0 {
		path += "?" + q.Encode()
	}
	return path
}

func refParseSequenceCursor(raw string) (int64, error) {
	if !strings.HasPrefix(raw, sequenceCursorPrefix) {
		return 0, fmt.Errorf("invalid sequence cursor %q", raw)
	}
	num := strings.TrimPrefix(raw, sequenceCursorPrefix)
	if num == "" || (len(num) > 1 && num[0] == '0') {
		return 0, fmt.Errorf("invalid sequence cursor %q", raw)
	}
	for i := range len(num) {
		if num[i] < '0' || num[i] > '9' {
			return 0, fmt.Errorf("invalid sequence cursor %q", raw)
		}
	}
	seq, err := strconv.ParseInt(num, 10, 64)
	if err != nil || seq < 0 {
		return 0, fmt.Errorf("invalid sequence cursor %q", raw)
	}
	return seq, nil
}

func refDecodeEvidenceCursor(raw string) (evidenceCursorState, error) {
	if raw == "" {
		return evidenceCursorState{}, nil
	}
	decoder := json.NewDecoder(strings.NewReader(raw))
	decoder.DisallowUnknownFields()
	var state evidenceCursorState
	if err := decoder.Decode(&state); err != nil {
		return evidenceCursorState{}, errors.New("evidence cursor must be the versioned sequence cursor JSON written by this projector, a version 1 cursor, or a canonical legacy event id")
	}
	var trailing json.RawMessage
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		return evidenceCursorState{}, errors.New("evidence cursor has trailing data")
	}
	switch state.Version {
	case 2:
		if len(state.EventIDs) > 0 {
			return evidenceCursorState{}, errors.New("version 2 evidence cursor must not carry processed_event_ids")
		}
		if _, err := refParseSequenceCursor(state.SequenceCursor); err != nil {
			return evidenceCursorState{}, fmt.Errorf("version 2 evidence cursor has invalid sequence_cursor: %w", err)
		}
		return state, nil
	case 1:
		if state.SequenceCursor != "" {
			return evidenceCursorState{}, errors.New("version 1 evidence cursor must not carry sequence_cursor")
		}
		seen := map[string]bool{}
		for _, id := range state.EventIDs {
			if domain.ValidateEntityID(domain.KindEvent, id) != nil || seen[id] {
				return evidenceCursorState{}, errors.New("evidence cursor processed event ids must be unique canonical event ids")
			}
			seen[id] = true
		}
		return state, nil
	default:
		return evidenceCursorState{}, errors.New("evidence cursor must be version 1 or 2")
	}
}

func refCheckOutput(ev CompletionEvidence, job domain.Job, conclusion string) *githubbridge.CheckRunOutput {
	impact := job.Impact
	command := impact.Command
	if len(command) > 2048 {
		command = command[:2048] + "…"
	}
	summary := fmt.Sprintf("terminal Smart execution evidence for %s on %s is %s", refMarkdownCode(impact.WorkloadID), refMarkdownCode(job.PoolID), refMarkdownCode(conclusion))
	lines := []string{
		"Exact local execution receipt metadata (raw logs are not embedded):",
		"",
		"- repository: " + refMarkdownCode(impact.Repo),
		"- head_sha: " + refMarkdownCode(impact.HeadSHA),
		"- tree_sha: " + refMarkdownCode(impact.TreeSHA),
		"- job_id: " + refMarkdownCode(job.ID),
		"- attempt_id: " + refMarkdownCode(ev.AttemptID),
		"- system_id: " + refMarkdownCode(ev.SystemID),
		"- pool_id: " + refMarkdownCode(job.PoolID),
		"- profile_id: " + refMarkdownCode(job.ProfileID),
		"- executor_digest: " + refMarkdownCode(ev.ExecutorDigest),
		"- command: " + refMarkdownCode(command),
		"- platform: " + refMarkdownCode(impact.Platform),
		"- outcome_class: " + refMarkdownCode(string(ev.OutcomeClass)),
		"- measured_usage: " + refMarkdownCode(fmt.Sprintf("%d", ev.MeasuredUsage)),
		"- measured_duration_ms: " + refMarkdownCode(fmt.Sprintf("%d", ev.MeasuredDurationMS)),
		"- log_complete: " + refMarkdownCode(strconv.FormatBool(ev.LogComplete)),
	}
	if impact.ExecutionTimeoutSec != nil {
		lines = append(lines, "- execution_timeout_sec: "+refMarkdownCode(fmt.Sprintf("%d", *impact.ExecutionTimeoutSec)))
	}
	return &githubbridge.CheckRunOutput{
		Title:   CheckName + " exact terminal evidence",
		Summary: summary,
		Text:    strings.Join(lines, "\n"),
	}
}

func TestWriteMarkdownCodeAndCheckOutputParity(t *testing.T) {
	samples := []string{
		"",
		"plain-ascii_123.45/67:89",
		`<script>alert("xss") & 'quote'</script>`,
		"line1\nline2\t\\backslash\x00\x1f\x7f",
		"unicode-🚀-café-日本語",
		strings.Repeat("a", 300),
		strings.Repeat(`"<>'&`, 60),
	}
	for _, s := range samples {
		var b strings.Builder
		writeMarkdownCode(&b, s)
		if got, want := b.String(), refMarkdownCode(s); got != want {
			t.Fatalf("writeMarkdownCode(%q)\n got=%q\nwant=%q", s, got, want)
		}
	}

	ev, err := DecodeCompletionEvidence(testCompletionEvent())
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name        string
		command     string
		logComplete bool
		timeout     *int64
	}{
		{"plain_true_no_timeout", "go test ./...", true, nil},
		{"plain_false_with_timeout", "go test -v ./...", false, new(int64(900))},
		{"escaped_long_command", strings.Repeat("<&>'\"\\", 400), true, new(int64(0))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			job := testJob()
			job.Impact.Command = tc.command
			job.Impact.ExecutionTimeoutSec = tc.timeout
			curEv := ev
			curEv.LogComplete = tc.logComplete
			got := checkOutput(curEv, job, domain.Attempt{}, "success")
			want := refCheckOutput(curEv, job, "success")
			if got.Title != want.Title || got.Summary != want.Summary || got.Text != want.Text {
				t.Fatalf("checkOutput mismatch:\n got=%#v\nwant=%#v", got, want)
			}
		})
	}
}

func TestSplitRepositoryAndGitSHAParity(t *testing.T) {
	repos := []string{
		"GroepOnline/Smart-load-orchestra",
		"a/b",
		"org.1_2-3/repo.4_5-6",
		"",
		"onlyone",
		"a/b/c",
		"/repo",
		"owner/",
		"owner/repo space",
		"owner/repo$",
		"owner/café",
	}
	for _, repo := range repos {
		o, r, err := splitRepository(repo)
		parts := strings.Split(repo, "/")
		wantOK := len(parts) == 2 && refRepositoryPartRe.MatchString(parts[0]) && refRepositoryPartRe.MatchString(parts[1])
		if (err == nil) != wantOK {
			t.Fatalf("splitRepository(%q) err=%v, wantOK=%v", repo, err, wantOK)
		}
		if wantOK && (o != parts[0] || r != parts[1]) {
			t.Fatalf("splitRepository(%q) = (%q,%q), want (%q,%q)", repo, o, r, parts[0], parts[1])
		}
	}

	shas := []string{
		"0123456789abcdef0123456789abcdef01234567",
		"0123456789ABCDEF0123456789abcdef01234567",
		"0123456789abcdef0123456789abcdef0123456",
		"0123456789abcdef0123456789abcdef012345678",
		"0123456789abcdef0123456789abcdef0123456g",
		"",
	}
	for _, sha := range shas {
		if got, want := isLowerHexSHA1(sha), refGitSHARe.MatchString(sha); got != want {
			t.Fatalf("isLowerHexSHA1(%q)=%v, want %v", sha, got, want)
		}
	}
}

func TestValidHTTPBaseURLParity(t *testing.T) {
	urls := []string{
		"https://telemetry.example.test",
		"https://telemetry.example.test/",
		"http://127.0.0.1:8080/api/v1",
		"http://[::1]:8080/base",
		"HTTP://EXAMPLE.TEST/path",
		"https://user:pass@example.test",
		"https://example.test?a=1",
		"https://example.test#frag",
		"https://example.test/path/@at",
		"https://example.test/path%20encoded",
		"https://",
		"http://:8080",
		"ftp://example.test",
		"://bad",
		"",
	}
	for _, raw := range urls {
		trimmed := strings.TrimSuffix(raw, "/")
		if got, want := validHTTPBaseURL(trimmed), validHTTPBaseURLSlow(trimmed); got != want {
			t.Fatalf("validHTTPBaseURL(%q)=%v, want %v", trimmed, got, want)
		}
	}
}

func TestBuildFilteredEventsPathAndQueryEscapeParity(t *testing.T) {
	queries := []EventQuery{
		{},
		{Cursor: "seq:123"},
		{Cursor: "seq:123", Type: CompletionEventType, JobID: "job_01", Limit: 100, Order: EventOrderSeq},
		{Cursor: "a b+c/d?e&f=g%h~i_j-k.l", Type: "attempt.completed", JobID: "job/1 2", Limit: 0, Order: EventOrderLex},
		{Limit: -5},
	}
	for _, q := range queries {
		if got, want := buildFilteredEventsPath(q), refBuildFilteredEventsPath(q); got != want {
			t.Fatalf("buildFilteredEventsPath(%+v)\n got=%q\nwant=%q", q, got, want)
		}
	}
}

func TestCursorCodecAndParseSequenceParity(t *testing.T) {
	seqInputs := []string{
		"",
		"seq:",
		"seq:0",
		"seq:1",
		"seq:00",
		"seq:01",
		"seq:-1",
		"seq:12a",
		"seq:9223372036854775807",
		"seq:9223372036854775808",
		"seq:99999999999999999999999",
		"evt_01ARZ3NDEKTSV4RRFFQ69G5FAV",
	}
	for _, raw := range seqInputs {
		got, gotErr := parseSequenceCursor(raw)
		want, wantErr := refParseSequenceCursor(raw)
		if (gotErr == nil) != (wantErr == nil) || got != want {
			t.Fatalf("parseSequenceCursor(%q)=(%d,%v), want (%d,%v)", raw, got, gotErr, want, wantErr)
		}
		if gotErr == nil {
			encoded, err := encodeEvidenceCursor(raw)
			if err != nil {
				t.Fatalf("encodeEvidenceCursor(%q): %v", raw, err)
			}
			wantBytes, _ := json.Marshal(evidenceCursorState{Version: 2, SequenceCursor: raw})
			if encoded != string(wantBytes) {
				t.Fatalf("encodeEvidenceCursor(%q)=%q, want %q", raw, encoded, string(wantBytes))
			}
		}
	}

	cursorInputs := []string{
		"",
		`{"version":2,"sequence_cursor":"seq:0"}`,
		`{"version":2,"sequence_cursor":"seq:42"}`,
		`{"sequence_cursor":"seq:42","version":2}`,
		`{"version":2,"sequence_cursor":"seq:42"} `,
		`{"version":2,"sequence_cursor":"seq:42"} trailing`,
		`{"version":2,"sequence_cursor":"seq:42","unknown":1}`,
		`{"version":2,"sequence_cursor":"seq:42","processed_event_ids":["evt_01ARZ3NDEKTSV4RRFFQ69G5FAV"]}`,
		`{"version":2,"sequence_cursor":"seq:01"}`,
		`{"version":1,"processed_event_ids":["evt_01ARZ3NDEKTSV4RRFFQ69G5FAV"]}`,
		`{"version":1,"processed_event_ids":["evt_01ARZ3NDEKTSV4RRFFQ69G5FAV","evt_01ARZ3NDEKTSV4RRFFQ69G5FAV"]}`,
		`{"version":1,"sequence_cursor":"seq:1"}`,
		`{"version":3}`,
		`not-json`,
	}
	for _, raw := range cursorInputs {
		got, gotErr := decodeEvidenceCursor(raw)
		want, wantErr := refDecodeEvidenceCursor(raw)
		if (gotErr == nil) != (wantErr == nil) {
			t.Fatalf("decodeEvidenceCursor(%q) err=%v, want err=%v", raw, gotErr, wantErr)
		}
		if gotErr != nil && gotErr.Error() != wantErr.Error() {
			t.Fatalf("decodeEvidenceCursor(%q) err=%q, want %q", raw, gotErr.Error(), wantErr.Error())
		}
		if got.Version != want.Version || got.SequenceCursor != want.SequenceCursor || len(got.EventIDs) != len(want.EventIDs) {
			t.Fatalf("decodeEvidenceCursor(%q)=%+v, want %+v", raw, got, want)
		}
	}
}

func TestParseServerMaxPageLimitBoundaries(t *testing.T) {
	cases := []struct {
		body string
		want int
	}{
		{`{"detail":"limit must be between 1 and 100"}`, 100},
		{`limit must be between 1 and 0`, 0},
		{`limit must be between 1 and abc`, 0},
		{`limit must be between 1 and 99999999999999999999999999999`, 0},
		{fmt.Sprintf("limit must be between 1 and %d", math.MaxInt), math.MaxInt},
		{`unrelated error`, 0},
	}
	for _, tc := range cases {
		if got := parseServerMaxPageLimit(tc.body); got != tc.want {
			t.Fatalf("parseServerMaxPageLimit(%q)=%d, want %d", tc.body, got, tc.want)
		}
	}
}

func TestAPIClientRenewBodyWireContractAndRedactionParity(t *testing.T) {
	tok := strings.Join([]string{"parity", "ep", "token", "9999"}, "-")
	var gotBody, gotIfMatch, gotAuth string
	doer := &parityCaptureDoer{
		fn: func(req *http.Request) (*http.Response, error) {
			b, _ := io.ReadAll(req.Body)
			gotBody = string(b)
			gotIfMatch = req.Header.Get("If-Match")
			gotAuth = req.Header.Get("Authorization")
			hdr := make(http.Header)
			hdr.Set("ETag", `"rev-2"`)
			respBody, _ := json.Marshal(domain.ExclusiveLease{
				ID: "exl_01ARZ3NDEKTSV4RRFFQ69G5FAV", SchemaVersion: domain.SchemaV1, Revision: 2,
				Key: "k", HolderID: "h", FenceToken: 1, ExpiresAt: time.Now().UTC().Add(time.Minute),
			})
			return &http.Response{StatusCode: http.StatusOK, Header: hdr, Body: io.NopCloser(strings.NewReader(string(respBody)))}, nil
		},
	}
	client := &APIClient{base: "https://control.example.test", tokens: auth.NewStaticTokenSource(tok), client: doer}
	if _, etag, err := client.RenewExclusiveLease(context.Background(), "exl_01ARZ3NDEKTSV4RRFFQ69G5FAV", 2500, `"rev-1"`); err != nil || etag != `"rev-2"` {
		t.Fatalf("RenewExclusiveLease: etag=%q err=%v", etag, err)
	}
	if gotBody != `{"ttl_ms":2500}` || gotIfMatch != `"rev-1"` || gotAuth != "Bearer "+tok {
		t.Fatalf("captured body=%q ifMatch=%q auth=%q", gotBody, gotIfMatch, gotAuth)
	}
}

type parityCaptureDoer struct {
	fn func(*http.Request) (*http.Response, error)
}

func (d *parityCaptureDoer) Do(req *http.Request) (*http.Response, error) {
	return d.fn(req)
}
