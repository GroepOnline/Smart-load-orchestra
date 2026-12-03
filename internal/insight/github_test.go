package insight

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	ghapi "github.com/GroepOnline/Smart-load-orchestra/internal/github"
)

func newTestTracker(t *testing.T, handler http.HandlerFunc) (*GitHubTracker, *httptest.Server) {
	t.Helper()
	server := httptest.NewServer(handler)
	tracker, err := NewGitHubTracker(server.URL+"/", "test-token", "owner", "repo", "0.1.0", 5*time.Second)
	if err != nil {
		server.Close()
		t.Fatalf("NewGitHubTracker: %v", err)
	}
	t.Cleanup(server.Close)
	return tracker, server
}

func TestNewGitHubTrackerValidation(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		base    string
		token   string
		owner   string
		repo    string
		version string
		timeout time.Duration
	}{
		{"empty token", "https://api.github.com", "", "o", "r", "1", time.Second},
		{"bad owner", "https://api.github.com", "t", "bad/owner", "r", "1", time.Second},
		{"bad repo", "https://api.github.com", "t", "o", "", "1", time.Second},
		{"bad base", "ftp://example.test", "t", "o", "r", "1", time.Second},
		{"remote plaintext http", "http://api.example.test", "t", "o", "r", "1", time.Second},
		{"relative base", "/api", "t", "o", "r", "1", time.Second},
		{"short timeout", "https://api.github.com", "t", "o", "r", "1", time.Millisecond},
		{"bad version", "https://api.github.com", "t", "o", "r", "", time.Second},
	}
	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			_, err := NewGitHubTracker(test.base, test.token, test.owner, test.repo, test.version, test.timeout)
			if err == nil {
				t.Fatal("invalid tracker configuration accepted")
			}
		})
	}
}

func TestLoopbackHostRequiresAnActualLoopbackAddress(t *testing.T) {
	t.Parallel()
	for _, host := range []string{"localhost", "127.0.0.1", "::1", "[::1]"} {
		if !isLoopbackHost(host) {
			t.Fatalf("%s was not recognized as loopback", host)
		}
	}
	for _, host := range []string{"127.0.0.1.evil.example", "127.example.test", "10.0.0.8"} {
		if isLoopbackHost(host) {
			t.Fatalf("%s was incorrectly recognized as loopback", host)
		}
	}
}

func TestGitHubTrackerListOpen(t *testing.T) {
	t.Parallel()
	requests := 0
	tracker, _ := newTestTracker(t, func(writer http.ResponseWriter, request *http.Request) {
		requests++
		if got := request.Header.Get("Authorization"); got != "Bearer test-token" {
			t.Errorf("Authorization = %q", got)
		}
		if got := request.Header.Get("X-GitHub-Api-Version"); got != ghapi.GitHubAPIVersion {
			t.Errorf("API version = %q", got)
		}
		if got := request.Header.Get("User-Agent"); !strings.HasPrefix(got, "chefgroep-exec-insight/") {
			t.Errorf("User-Agent = %q", got)
		}
		query := request.URL.Query()
		if query.Get("state") != "open" || query.Get("labels") != "insight:auto" || query.Get("per_page") != "100" {
			t.Errorf("query = %v", query)
		}
		writer.Header().Set("Content-Type", "application/json")
		if query.Get("page") == "1" {
			_, _ = io.WriteString(writer, `[
				{"number":1,"title":"issue","body":"body"},
				{"number":2,"title":"pr","body":"","pull_request":{"url":"https://api.github.com/pulls/2"}}
			]`)
			return
		}
		_, _ = io.WriteString(writer, `[]`)
	})
	issues, err := tracker.ListOpen(context.Background(), "insight:auto")
	if err != nil {
		t.Fatalf("ListOpen: %v", err)
	}
	if len(issues) != 1 || issues[0].Number != 1 || issues[0].Title != "issue" {
		t.Fatalf("issues = %+v", issues)
	}
	if requests != 1 {
		t.Fatalf("requests = %d, want a single short page", requests)
	}
}

func TestGitHubTrackerListOpenPaginationLimit(t *testing.T) {
	t.Parallel()
	tracker, _ := newTestTracker(t, func(writer http.ResponseWriter, request *http.Request) {
		page := request.URL.Query().Get("page")
		_, _ = fmt.Fprint(writer, "[")
		for index := 0; index < defaultIssuePageSize; index++ {
			if index != 0 {
				_, _ = io.WriteString(writer, ",")
			}
			_, _ = fmt.Fprintf(writer, `{"number":%s%d,"title":"t","body":""}`, page, index)
		}
		_, _ = io.WriteString(writer, "]")
	})
	if _, err := tracker.ListOpen(context.Background(), "insight:auto"); err == nil || !strings.Contains(err.Error(), "pagination limit") {
		t.Fatalf("error = %v", err)
	}
}

func TestGitHubTrackerComments(t *testing.T) {
	t.Parallel()
	tracker, _ := newTestTracker(t, func(writer http.ResponseWriter, request *http.Request) {
		switch {
		case request.Method == http.MethodGet && request.URL.Path == "/repos/owner/repo/issues/7/comments":
			_, _ = io.WriteString(writer, `[{"body":"one"},{"body":"two"}]`)
		case request.Method == http.MethodPost && request.URL.Path == "/repos/owner/repo/issues/7/comments":
			var payload map[string]string
			if err := json.NewDecoder(request.Body).Decode(&payload); err != nil {
				t.Errorf("decode comment: %v", err)
			}
			if payload["body"] != "hello" {
				t.Errorf("comment body = %q", payload["body"])
			}
			writer.WriteHeader(http.StatusCreated)
			_, _ = io.WriteString(writer, `{"id":99}`)
		default:
			t.Errorf("unexpected request %s %s", request.Method, request.URL.Path)
			writer.WriteHeader(http.StatusNotFound)
		}
	})
	comments, err := tracker.ListComments(context.Background(), 7)
	if err != nil || len(comments) != 2 {
		t.Fatalf("ListComments = %v, %v", comments, err)
	}
	id, err := tracker.CreateComment(context.Background(), 7, "hello")
	if err != nil || id != 99 {
		t.Fatalf("CreateComment = %d, %v", id, err)
	}
	if _, err := tracker.ListComments(context.Background(), 0); err == nil {
		t.Fatal("zero issue number accepted")
	}
	if _, err := tracker.CreateComment(context.Background(), 0, "x"); err == nil {
		t.Fatal("zero issue number accepted for comment")
	}
}

func TestGitHubTrackerCommentsPaginationLimit(t *testing.T) {
	t.Parallel()
	tracker, _ := newTestTracker(t, func(writer http.ResponseWriter, request *http.Request) {
		page := request.URL.Query().Get("page")
		_, _ = fmt.Fprint(writer, "[")
		for index := 0; index < defaultIssuePageSize; index++ {
			if index != 0 {
				_, _ = io.WriteString(writer, ",")
			}
			_, _ = fmt.Fprintf(writer, `{"body":"%s-%d"}`, page, index)
		}
		_, _ = io.WriteString(writer, "]")
	})
	if _, err := tracker.ListComments(context.Background(), 1); err == nil || !strings.Contains(err.Error(), "pagination limit") {
		t.Fatalf("error = %v", err)
	}
}

func TestGitHubTrackerCreateIssue(t *testing.T) {
	t.Parallel()
	tracker, _ := newTestTracker(t, func(writer http.ResponseWriter, request *http.Request) {
		if request.Method != http.MethodPost || request.URL.Path != "/repos/owner/repo/issues" {
			t.Errorf("unexpected request %s %s", request.Method, request.URL.Path)
		}
		var payload struct {
			Title  string   `json:"title"`
			Body   string   `json:"body"`
			Labels []string `json:"labels"`
		}
		if err := json.NewDecoder(request.Body).Decode(&payload); err != nil {
			t.Errorf("decode issue: %v", err)
		}
		if payload.Title != "title" || payload.Body != "body" || len(payload.Labels) != 2 {
			t.Errorf("payload = %+v", payload)
		}
		writer.WriteHeader(http.StatusCreated)
		_, _ = io.WriteString(writer, `{"number":42}`)
	})
	number, err := tracker.CreateIssue(context.Background(), "title", "body", []string{"a", "b"})
	if err != nil || number != 42 {
		t.Fatalf("CreateIssue = %d, %v", number, err)
	}
	if _, err := tracker.CreateIssue(context.Background(), " ", "body", nil); err == nil {
		t.Fatal("empty title accepted")
	}
}

func TestGitHubTrackerAPIError(t *testing.T) {
	t.Parallel()
	tracker, _ := newTestTracker(t, func(writer http.ResponseWriter, _ *http.Request) {
		writer.WriteHeader(http.StatusUnprocessableEntity)
		_, _ = io.WriteString(writer, `{"message":"validation failed"}`)
	})
	_, err := tracker.CreateIssue(context.Background(), "title", "body", nil)
	var apiErr *APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("error = %v, want APIError", err)
	}
	if apiErr.StatusCode != http.StatusUnprocessableEntity || !strings.Contains(apiErr.Body, "validation failed") {
		t.Fatalf("APIError = %+v", apiErr)
	}
	if strings.Contains(err.Error(), "test-token") {
		t.Fatal("error text leaked the bearer token")
	}
}

func TestGitHubTrackerRejectsMalformedResponse(t *testing.T) {
	t.Parallel()
	tracker, _ := newTestTracker(t, func(writer http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(writer, `{`)
	})
	if _, err := tracker.ListOpen(context.Background(), "insight:auto"); err == nil {
		t.Fatal("malformed response accepted")
	}
}

func TestGitHubTrackerTransportError(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	tracker, err := NewGitHubTracker(server.URL, "token", "owner", "repo", "1", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	server.Close()
	if _, err := tracker.ListOpen(context.Background(), "insight:auto"); err == nil {
		t.Fatal("closed server did not produce an error")
	}
}

func TestGitHubTrackerIssueWithoutNumber(t *testing.T) {
	t.Parallel()
	tracker, _ := newTestTracker(t, func(writer http.ResponseWriter, _ *http.Request) {
		writer.WriteHeader(http.StatusCreated)
		_, _ = io.WriteString(writer, `{"number":0}`)
	})
	if _, err := tracker.CreateIssue(context.Background(), "title", "body", nil); err == nil {
		t.Fatal("issue without number accepted")
	}
}

func TestErrorSnippetTruncates(t *testing.T) {
	t.Parallel()
	long := strings.Repeat("a", defaultErrorSnippet+50)
	if got := errorSnippet([]byte(long)); len(got) != defaultErrorSnippet {
		t.Fatalf("snippet length = %d", len(got))
	}
	if got := errorSnippet([]byte{0xff, 'o', 'k'}); got == "" {
		t.Fatal("invalid UTF-8 snippet emptied unexpectedly")
	}
}
