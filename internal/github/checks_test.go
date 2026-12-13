package github

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"
)

type recordedCall struct {
	method        string
	path          string
	userAgent     string
	authorization string
	contentType   string
	apiVersion    string
	accept        string
	body          []byte
}

type callRecorder struct {
	mu    sync.Mutex
	calls []recordedCall
}

func (r *callRecorder) handler(status int, response string) http.HandlerFunc {
	return func(w http.ResponseWriter, req *http.Request) {
		var body []byte
		if req.Body != nil {
			body, _ = io.ReadAll(req.Body)
			_ = req.Body.Close()
		}
		r.mu.Lock()
		r.calls = append(r.calls, recordedCall{
			method:        req.Method,
			path:          req.URL.Path,
			userAgent:     req.Header.Get("User-Agent"),
			authorization: req.Header.Get("Authorization"),
			contentType:   req.Header.Get("Content-Type"),
			apiVersion:    req.Header.Get("X-GitHub-Api-Version"),
			accept:        req.Header.Get("Accept"),
			body:          body,
		})
		r.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(response))
	}
}

func (r *callRecorder) snapshot() []recordedCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]recordedCall(nil), r.calls...)
}

func annotations(n int) []CheckRunAnnotation {
	out := make([]CheckRunAnnotation, n)
	for i := range out {
		out[i] = CheckRunAnnotation{
			Path:            "src/file.go",
			StartLine:       i + 1,
			EndLine:         i + 1,
			AnnotationLevel: AnnotationLevelWarning,
			Message:         fmt.Sprintf("finding %d", i),
		}
	}
	return out
}

func newTestClient(t *testing.T, handler http.HandlerFunc, token string) (*ChecksClient, *httptest.Server) {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	c, err := NewChecksClient(server.URL, token, "test-version", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	return c, server
}

func annotationCount(t *testing.T, body []byte) int {
	t.Helper()
	var payload struct {
		Output *struct {
			Annotations []json.RawMessage `json:"annotations"`
		} `json:"output"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		t.Fatalf("decode request body: %v", err)
	}
	if payload.Output == nil {
		return -1
	}
	return len(payload.Output.Annotations)
}

func TestUpdateCheckRunBatchesAnnotations(t *testing.T) {
	rec := &callRecorder{}
	c, _ := newTestClient(t, rec.handler(http.StatusOK, `{}`), "tok")

	in := UpdateCheckRunInput{
		Name: "build",
		Output: &CheckRunOutput{
			Title:       "title",
			Summary:     strings.Repeat("a", MaxCheckRunTextBytes-1) + "€",
			Text:        "details",
			Annotations: annotations(MaxAnnotationsPerRequest*2 + 25),
		},
	}
	if err := c.UpdateCheckRun(context.Background(), "acme", "widgets", 42, in); err != nil {
		t.Fatal(err)
	}

	calls := rec.snapshot()
	if len(calls) != 3 {
		t.Fatalf("requests = %d; want 3 (50 + 50 + 25)", len(calls))
	}
	for i, want := range []int{50, 50, 25} {
		call := calls[i]
		if call.method != http.MethodPatch || call.path != "/repos/acme/widgets/check-runs/42" {
			t.Fatalf("call %d = %s %s; want PATCH /repos/acme/widgets/check-runs/42", i, call.method, call.path)
		}
		if got := annotationCount(t, call.body); got != want {
			t.Fatalf("call %d annotations = %d; want %d", i, got, want)
		}
		if call.userAgent != "chefgroep-exec-bridge/test-version" {
			t.Fatalf("call %d User-Agent = %q", i, call.userAgent)
		}
		if call.authorization != "Bearer tok" {
			t.Fatalf("call %d Authorization = %q", i, call.authorization)
		}
		if call.apiVersion != GitHubAPIVersion {
			t.Fatalf("call %d X-GitHub-Api-Version = %q", i, call.apiVersion)
		}
	}

	// Only the first request carries the text; later batches must not
	// resend it.
	var first struct {
		Output struct {
			Text string `json:"text"`
		} `json:"output"`
	}
	if err := json.Unmarshal(calls[0].body, &first); err != nil {
		t.Fatal(err)
	}
	if first.Output.Text != "details" {
		t.Errorf("first request text = %q; want %q", first.Output.Text, "details")
	}
	var second map[string]any
	if err := json.Unmarshal(calls[1].body, &second); err != nil {
		t.Fatal(err)
	}
	out := second["output"].(map[string]any)
	if _, hasText := out["text"]; hasText {
		t.Error("second batch must not resend output.text")
	}
	if out["title"] != "title" || out["summary"] != strings.Repeat("a", MaxCheckRunTextBytes-1) {
		t.Error("annotation batches must repeat title and summary")
	}
}

func TestUpdateCheckRunSingleBatchAndNoOutput(t *testing.T) {
	rec := &callRecorder{}
	c, _ := newTestClient(t, rec.handler(http.StatusOK, `{}`), "")

	in := UpdateCheckRunInput{Output: &CheckRunOutput{
		Title:       "t",
		Summary:     "s",
		Annotations: annotations(10),
	}}
	if err := c.UpdateCheckRun(context.Background(), "o", "r", 7, in); err != nil {
		t.Fatal(err)
	}
	plain := UpdateCheckRunInput{Conclusion: CheckRunConclusionSuccess}
	if err := c.UpdateCheckRun(context.Background(), "o", "r", 7, plain); err != nil {
		t.Fatal(err)
	}

	calls := rec.snapshot()
	if len(calls) != 2 {
		t.Fatalf("requests = %d; want 2", len(calls))
	}
	if got := annotationCount(t, calls[0].body); got != 10 {
		t.Fatalf("annotations = %d; want 10", got)
	}
	if calls[0].authorization != "" {
		t.Error("empty token must not send Authorization")
	}
	if calls[1].authorization != "" {
		t.Error("empty token must not send Authorization on plain update")
	}
	if got := annotationCount(t, calls[1].body); got != -1 {
		t.Error("plain update must not carry output")
	}
}

func TestUpdateCheckRunOutputValidation(t *testing.T) {
	rec := &callRecorder{}
	c, _ := newTestClient(t, rec.handler(http.StatusOK, `{}`), "")
	for _, out := range []*CheckRunOutput{
		{Summary: "s"},
		{Title: "t"},
	} {
		if err := c.UpdateCheckRun(context.Background(), "o", "r", 1, UpdateCheckRunInput{Output: out}); err == nil {
			t.Errorf("output %+v accepted without title and summary", out)
		}
	}
	if n := len(rec.snapshot()); n != 0 {
		t.Fatalf("validation failures must not hit the API, got %d requests", n)
	}
}

func TestCreateCheckRun(t *testing.T) {
	rec := &callRecorder{}
	c, _ := newTestClient(t, rec.handler(http.StatusCreated, `{"id": 777}`), "tok")

	in := CreateCheckRunInput{
		Name:    "build",
		HeadSHA: "abc123",
		Status:  CheckRunStatusInProgress,
		Output: &CheckRunOutput{
			Title:       "t",
			Summary:     "s",
			Annotations: annotations(MaxAnnotationsPerRequest + 5),
		},
	}
	id, err := c.CreateCheckRun(context.Background(), "acme", "widgets", in)
	if err != nil {
		t.Fatal(err)
	}
	if id != 777 {
		t.Fatalf("id = %d; want 777", id)
	}

	calls := rec.snapshot()
	if len(calls) != 2 {
		t.Fatalf("requests = %d; want 2 (create + one annotation batch)", len(calls))
	}
	if calls[0].method != http.MethodPost || calls[0].path != "/repos/acme/widgets/check-runs" {
		t.Fatalf("create call = %s %s", calls[0].method, calls[0].path)
	}
	if got := annotationCount(t, calls[0].body); got != MaxAnnotationsPerRequest {
		t.Fatalf("create annotations = %d; want %d", got, MaxAnnotationsPerRequest)
	}
	if calls[1].method != http.MethodPatch || calls[1].path != "/repos/acme/widgets/check-runs/777" {
		t.Fatalf("batch call = %s %s", calls[1].method, calls[1].path)
	}
	if got := annotationCount(t, calls[1].body); got != 5 {
		t.Fatalf("batch annotations = %d; want 5", got)
	}
}

func TestCheckRunTextTruncation(t *testing.T) {
	rec := &callRecorder{}
	c, _ := newTestClient(t, rec.handler(http.StatusOK, `{}`), "")

	// A 3-byte rune straddles byte 65,000: 64,999 'a' bytes then '€'
	// occupies bytes 64,999-65,001, so the cut must back off to 64,999.
	text := strings.Repeat("a", MaxCheckRunTextBytes-1) + "€" + strings.Repeat("b", 100)
	in := UpdateCheckRunInput{Output: &CheckRunOutput{
		Title: "t", Summary: "s", Text: text,
	}}
	if err := c.UpdateCheckRun(context.Background(), "o", "r", 1, in); err != nil {
		t.Fatal(err)
	}
	calls := rec.snapshot()
	if len(calls) != 1 {
		t.Fatalf("requests = %d; want 1", len(calls))
	}
	var payload struct {
		Output struct {
			Text string `json:"text"`
		} `json:"output"`
	}
	if err := json.Unmarshal(calls[0].body, &payload); err != nil {
		t.Fatal(err)
	}
	got := payload.Output.Text
	if len(got) > MaxCheckRunTextBytes {
		t.Fatalf("truncated text = %d bytes; want <= %d", len(got), MaxCheckRunTextBytes)
	}
	if !utf8.ValidString(got) {
		t.Fatal("truncated text is not valid UTF-8")
	}
	if strings.ContainsRune(got, '€') {
		t.Error("truncated text must not contain the straddling rune")
	}
	if got != strings.Repeat("a", MaxCheckRunTextBytes-1) {
		t.Errorf("truncated text length = %d; want %d", len(got), MaxCheckRunTextBytes-1)
	}
}

func TestTruncateRunesTable(t *testing.T) {
	for _, tt := range []struct {
		name string
		in   string
		max  int
		want string
	}{
		{"empty", "", 10, ""},
		{"under limit", "abc", 10, "abc"},
		{"exact limit", "abcde", 5, "abcde"},
		{"ascii overflow", "abcdef", 5, "abcde"},
		{"multibyte straddle", "ab€cd", 3, "ab"},
		{"multibyte fits", "ab€cd", 4, "ab"},
		{"four-byte rune", "ab\U0001F600cd", 4, "ab"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := truncateRunes(tt.in, tt.max); got != tt.want {
				t.Errorf("truncateRunes(%q, %d) = %q; want %q", tt.in, tt.max, got, tt.want)
			}
		})
	}
}

func TestChecksClientAPIError(t *testing.T) {
	rec := &callRecorder{}
	c, _ := newTestClient(t, rec.handler(http.StatusUnprocessableEntity, `{"message":"Invalid request."}`), "")

	err := c.UpdateCheckRun(context.Background(), "o", "r", 9, UpdateCheckRunInput{Conclusion: CheckRunConclusionFailure})
	var apiErr *APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("error = %v; want *APIError", err)
	}
	if apiErr.StatusCode != http.StatusUnprocessableEntity {
		t.Errorf("StatusCode = %d; want 422", apiErr.StatusCode)
	}
	if !strings.Contains(apiErr.Error(), "status 422") {
		t.Errorf("Error() = %q", apiErr.Error())
	}
}

func TestChecksClientAPIErrorRedactsBearerToken(t *testing.T) {
	rec := &callRecorder{}
	c, _ := newTestClient(t, rec.handler(http.StatusUnprocessableEntity, `{"message":"echo secret-token"}`), "secret-token")

	err := c.UpdateCheckRun(context.Background(), "o", "r", 9, UpdateCheckRunInput{Conclusion: CheckRunConclusionFailure})
	var apiErr *APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("error = %v; want *APIError", err)
	}
	if strings.Contains(apiErr.Body, "secret-token") || !strings.Contains(apiErr.Body, "[redacted]") {
		t.Fatalf("api error body = %q", apiErr.Body)
	}
}

func TestChecksClientTransportError(t *testing.T) {
	server := httptest.NewServer(http.NotFoundHandler())
	url := server.URL
	server.Close()

	c, err := NewChecksClient(url, "", "test-version", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.UpdateCheckRun(context.Background(), "o", "r", 1, UpdateCheckRunInput{}); err == nil {
		t.Fatal("request to closed server must fail")
	}
}

func TestChecksClientDecodeError(t *testing.T) {
	rec := &callRecorder{}
	c, _ := newTestClient(t, rec.handler(http.StatusCreated, `{not json`), "")
	if _, err := c.CreateCheckRun(context.Background(), "o", "r", CreateCheckRunInput{Name: "n", HeadSHA: "s"}); err == nil {
		t.Fatal("invalid JSON response must fail")
	}
}

func TestNewChecksClientValidation(t *testing.T) {
	if _, err := NewChecksClient("", "", "v", time.Second); err == nil {
		t.Error("empty base URL accepted")
	}
	if _, err := NewChecksClient("https://api.github.com/", "", "bad version!", time.Second); err == nil {
		t.Error("invalid version accepted")
	}
	c, err := NewChecksClient("https://api.github.com/", "", "v1", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if c.base != "https://api.github.com" {
		t.Errorf("base = %q; want trailing slash trimmed", c.base)
	}
}

func TestPrepareOutputKeepsCallerSlice(t *testing.T) {
	anns := annotations(60)
	out := &CheckRunOutput{Title: "t", Summary: "s", Annotations: anns}
	first, rest, err := prepareOutput(out)
	if err != nil {
		t.Fatal(err)
	}
	if len(first.Annotations) != MaxAnnotationsPerRequest || len(rest) != 10 {
		t.Fatalf("split = %d + %d; want %d + 10", len(first.Annotations), len(rest), MaxAnnotationsPerRequest)
	}
	if len(out.Annotations) != 60 {
		t.Fatal("prepareOutput mutated the caller's annotation slice")
	}
}

func TestAnnotationBatchesSequentialFailure(t *testing.T) {
	// A failing second batch must surface the error after the first
	// request already succeeded.
	var mu sync.Mutex
	count := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		count++
		n := count
		mu.Unlock()
		if n == 1 {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()

	c, err := NewChecksClient(server.URL, "", "test-version", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	in := UpdateCheckRunInput{Output: &CheckRunOutput{
		Title: "t", Summary: "s", Annotations: annotations(MaxAnnotationsPerRequest + 1),
	}}
	err = c.UpdateCheckRun(context.Background(), "o", "r", 1, in)
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusInternalServerError {
		t.Fatalf("error = %v; want *APIError 500", err)
	}
}

func TestCompletedAtSerialization(t *testing.T) {
	rec := &callRecorder{}
	c, _ := newTestClient(t, rec.handler(http.StatusOK, `{}`), "")
	ts := time.Date(2026, 11, 24, 10, 0, 0, 0, time.UTC)
	if err := c.UpdateCheckRun(context.Background(), "o", "r", 1, UpdateCheckRunInput{CompletedAt: &ts}); err != nil {
		t.Fatal(err)
	}
	calls := rec.snapshot()
	if len(calls) != 1 {
		t.Fatalf("requests = %d; want 1", len(calls))
	}
	if !strings.Contains(string(calls[0].body), "2026-11-24T10:00:00Z") {
		t.Errorf("completed_at missing from body: %s", calls[0].body)
	}
}

func TestChecksTimeout(t *testing.T) {
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-release }))
	defer server.Close()
	defer close(release)
	if _, err := NewChecksClient(server.URL, "", "v1", 0); err == nil {
		t.Fatal("zero timeout accepted")
	}
	c, err := NewChecksClient(server.URL, "", "v1", 25*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	var timeout interface{ Timeout() bool }
	err = c.UpdateCheckRun(ctx, "acme", "widgets", 1, UpdateCheckRunInput{})
	if !errors.As(err, &timeout) || !timeout.Timeout() || ctx.Err() != nil {
		t.Fatalf("want HTTP client timeout before context: %v", err)
	}
}

func TestChecksInputContracts(t *testing.T) {
	rec := &callRecorder{}
	c, _ := newTestClient(t, rec.handler(http.StatusCreated, `{}`), "")
	ctx := context.Background()
	if err := c.UpdateCheckRun(ctx, "acme", "widgets", 0, UpdateCheckRunInput{}); err == nil {
		t.Error("zero ID accepted")
	}
	if _, err := c.CreateCheckRun(ctx, "", "widgets", CreateCheckRunInput{Name: "build", HeadSHA: "abc"}); err == nil {
		t.Error("empty owner accepted")
	}
	if len(rec.snapshot()) != 0 {
		t.Fatal("invalid inputs triggered a request")
	}
	in := CreateCheckRunInput{Name: "build", HeadSHA: "abc", Output: &CheckRunOutput{Title: "t", Summary: "s", Annotations: annotations(51)}}
	if _, err := c.CreateCheckRun(ctx, "acme", "widgets", in); err == nil {
		t.Error("missing response ID accepted")
	}
	if len(rec.snapshot()) != 1 {
		t.Fatal("missing response ID must not trigger annotation PATCH")
	}
}

// TestAnnotationBoundaryExactFifty pins the exact MaxAnnotationsPerRequest
// boundary: 50 annotations ride one request and nothing more is sent.
func TestAnnotationBoundaryExactFifty(t *testing.T) {
	rec := &callRecorder{}
	c, _ := newTestClient(t, rec.handler(http.StatusOK, `{}`), "")
	in := UpdateCheckRunInput{Output: &CheckRunOutput{
		Title: "t", Summary: "s", Annotations: annotations(MaxAnnotationsPerRequest),
	}}
	if err := c.UpdateCheckRun(context.Background(), "acme", "widgets", 9, in); err != nil {
		t.Fatal(err)
	}
	calls := rec.snapshot()
	if len(calls) != 1 {
		t.Fatalf("requests = %d; want 1", len(calls))
	}
	if got := annotationCount(t, calls[0].body); got != MaxAnnotationsPerRequest {
		t.Fatalf("annotations = %d; want %d", got, MaxAnnotationsPerRequest)
	}

	// Exactly 50 annotations on create must not trigger follow-up PATCHes.
	rec2 := &callRecorder{}
	c2, _ := newTestClient(t, rec2.handler(http.StatusCreated, `{"id": 5}`), "")
	cin := CreateCheckRunInput{Name: "build", HeadSHA: "abc", Output: &CheckRunOutput{
		Title: "t", Summary: "s", Annotations: annotations(MaxAnnotationsPerRequest),
	}}
	if _, err := c2.CreateCheckRun(context.Background(), "acme", "widgets", cin); err != nil {
		t.Fatal(err)
	}
	if got := len(rec2.snapshot()); got != 1 {
		t.Fatalf("create requests = %d; want 1", got)
	}
}

// TestAnnotationBoundaryExactHundred pins two full batches with no
// remainder: 100 annotations produce exactly two 50-annotation requests.
func TestAnnotationBoundaryExactHundred(t *testing.T) {
	rec := &callRecorder{}
	c, _ := newTestClient(t, rec.handler(http.StatusOK, `{}`), "")
	in := UpdateCheckRunInput{Output: &CheckRunOutput{
		Title: "t", Summary: "s", Annotations: annotations(2 * MaxAnnotationsPerRequest),
	}}
	if err := c.UpdateCheckRun(context.Background(), "acme", "widgets", 11, in); err != nil {
		t.Fatal(err)
	}
	calls := rec.snapshot()
	if len(calls) != 2 {
		t.Fatalf("requests = %d; want 2", len(calls))
	}
	for i, call := range calls {
		if got := annotationCount(t, call.body); got != MaxAnnotationsPerRequest {
			t.Fatalf("call %d annotations = %d; want %d", i, got, MaxAnnotationsPerRequest)
		}
	}
}

func TestWithBodyLimits(t *testing.T) {
	rec := &callRecorder{}
	server := httptest.NewServer(rec.handler(http.StatusTeapot, strings.Repeat("x", 40)))
	defer server.Close()
	c, err := NewChecksClient(server.URL, "", "v1", time.Second, WithBodyLimits(1<<20, 10))
	if err != nil {
		t.Fatal(err)
	}
	err = c.UpdateCheckRun(context.Background(), "acme", "widgets", 3, UpdateCheckRunInput{})
	apiErr, ok := err.(*APIError)
	if !ok {
		t.Fatalf("want *APIError, got %v", err)
	}
	if len(apiErr.Body) != 10 {
		t.Fatalf("error snippet = %d bytes; want 10", len(apiErr.Body))
	}
	if _, err := NewChecksClient(server.URL, "", "v1", time.Second, WithBodyLimits(0, 10)); err == nil {
		t.Error("zero response limit accepted")
	}
	if _, err := NewChecksClient(server.URL, "", "v1", time.Second, WithBodyLimits(1<<20, -1)); err == nil {
		t.Error("negative snippet limit accepted")
	}
}

func TestListCheckRunsForRefPaginatesBoundedAndFiltersAll(t *testing.T) {
	var paths []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		paths = append(paths, req.URL.RequestURI())
		if req.URL.Path != "/repos/acme/widgets/commits/abc123/check-runs" {
			t.Errorf("path = %q", req.URL.Path)
		}
		page := req.URL.Query().Get("page")
		w.Header().Set("Content-Type", "application/json")
		switch page {
		case "1":
			if req.URL.Query().Get("filter") != "all" || req.URL.Query().Get("per_page") != "100" {
				t.Errorf("query = %q", req.URL.RawQuery)
			}
			_, _ = w.Write([]byte(`{"total_count":2,"check_runs":[{"id":1,"name":"local/smart-ci","head_sha":"abc123","external_id":"e1","status":"completed"}]}`))
		case "2":
			_, _ = w.Write([]byte(`{"total_count":2,"check_runs":[{"id":2,"name":"other","head_sha":"abc123","status":"completed"}]}`))
		default:
			t.Errorf("unexpected page %q", page)
		}
	}))
	defer server.Close()
	c, err := NewChecksClient(server.URL, "tok", "test-version", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	runs, err := c.ListCheckRunsForRef(context.Background(), "acme", "widgets", "abc123")
	if err != nil {
		t.Fatal(err)
	}
	if len(runs) != 2 || runs[0].ID != 1 || runs[1].ID != 2 {
		t.Fatalf("runs = %#v", runs)
	}
	if len(paths) != 2 {
		t.Fatalf("requests = %#v; want exactly two pages", paths)
	}
}

func TestListCheckRunsForRefFailsClosedWhenPageExceedsDeclaredTotal(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"total_count":1,"check_runs":[{"id":1},{"id":2}]}`))
	}))
	defer server.Close()
	c, err := NewChecksClient(server.URL, "tok", "test-version", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if runs, err := c.ListCheckRunsForRef(context.Background(), "acme", "widgets", "abc123"); err == nil || runs != nil {
		t.Fatalf("runs=%#v err=%v; want fail-closed pagination error", runs, err)
	}
}

func TestListCheckRunsForRefFailsClosedOnMalformedPagination(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"total_count":101,"check_runs":[]}`))
	}))
	defer server.Close()
	c, err := NewChecksClient(server.URL, "tok", "test-version", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	runs, err := c.ListCheckRunsForRef(context.Background(), "acme", "widgets", "abc123")
	if err == nil {
		t.Fatal("empty page before declared total succeeded; want fail-closed pagination error")
	}
	if runs != nil {
		t.Fatalf("runs = %#v; want nil on fail-closed pagination error", runs)
	}
}
