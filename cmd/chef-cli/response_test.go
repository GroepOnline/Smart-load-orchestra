package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestResponseBodyCap(t *testing.T) {
	isolateEnv(t)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, strings.Repeat("x", maxResponseBytes+2))
	}))
	defer server.Close()
	if _, _, err := runCLI(t, []string{"whoami", "--endpoint", server.URL}, ""); err == nil {
		t.Error("oversized response succeeded; want error")
	}
}

func TestResponseErrorTruncatesSnippet(t *testing.T) {
	isolateEnv(t)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
		_, _ = io.WriteString(w, strings.Repeat("e", 1024))
	}))
	defer server.Close()
	_, _, err := runCLI(t, []string{"whoami", "--endpoint", server.URL}, "")
	if err == nil {
		t.Fatal("502 succeeded; want error")
	}
	if len(err.Error()) > 700 {
		t.Errorf("error not truncated: %d bytes", len(err.Error()))
	}
}

func TestResponseErrorRFC9457AndFallback(t *testing.T) {
	isolateEnv(t)
	const token = "rfc9457-secret-token"
	t.Setenv(envAuthToken, token)

	t.Run("formats full RFC 9457 problem cleanly", func(t *testing.T) {
		res := &http.Response{
			StatusCode: http.StatusConflict,
			Status:     "409 Conflict",
			Header:     http.Header{"Content-Type": {"application/problem+json; charset=utf-8"}},
		}
		body := []byte(`{"type":"about:blank","title":"Conflict","status":409,"code":"ERR_JOB_ACTIVE","detail":"job is already running","instance":"/v1/control/jobs/job_01/retry"}`)
		err := responseError(http.MethodPost, "/v1/control/jobs/job_01/retry", res, body)
		msg := err.Error()
		for _, want := range []string{
			"POST /v1/control/jobs/job_01/retry failed: 409 Conflict",
			"[ERR_JOB_ACTIVE] Conflict: job is already running (instance: /v1/control/jobs/job_01/retry)",
		} {
			if !strings.Contains(msg, want) {
				t.Errorf("got %q; want substring %q", msg, want)
			}
		}
		if strings.Contains(msg, `"title":`) || strings.Contains(msg, `about:blank`) {
			t.Errorf("expected formatted summary instead of raw JSON: %q", msg)
		}
	})

	t.Run("redacts auth token across all RFC 9457 fields", func(t *testing.T) {
		res := &http.Response{
			StatusCode: http.StatusUnprocessableEntity,
			Header:     http.Header{"Content-Type": {"application/problem+json"}},
		}
		body := []byte(`{"title":"bad ` + token + `","status":422,"code":"ERR_` + token + `","detail":"detail ` + token + `","instance":"/v1/` + token + `"}`)
		err := responseError(http.MethodPut, "/v1/control/policy", res, body)
		msg := err.Error()
		if strings.Contains(msg, token) {
			t.Fatalf("error leaked auth token: %q", msg)
		}
		for _, want := range []string{
			"422 Unprocessable Entity",
			"[ERR_[REDACTED]] bad [REDACTED]: detail [REDACTED] (instance: /v1/[REDACTED])",
		} {
			if !strings.Contains(msg, want) {
				t.Errorf("got %q; want substring %q", msg, want)
			}
		}
	})

	t.Run("handles code-only and instance-only problem payloads", func(t *testing.T) {
		res := &http.Response{
			StatusCode: http.StatusBadRequest,
			Status:     "400 Bad Request",
			Header:     http.Header{"Content-Type": {"application/problem+json"}},
		}
		err := responseError(http.MethodPost, "/v1/control/jobs/job_01/retry", res, []byte(`{"code":"ERR_INVALID","detail":"bad input"}`))
		if !strings.Contains(err.Error(), "[ERR_INVALID]: bad input") {
			t.Errorf("code-only error = %q; want [ERR_INVALID]: bad input", err.Error())
		}
		err = responseError(http.MethodPost, "/v1/control/jobs/job_01/retry", res, []byte(`{"instance":"/v1/control/jobs/job_01/retry"}`))
		if !strings.Contains(err.Error(), "(instance: /v1/control/jobs/job_01/retry)") {
			t.Errorf("instance-only error = %q; want instance summary", err.Error())
		}
	})

	t.Run("falls back to bounded redacted raw snippet for non-RFC-9457 responses", func(t *testing.T) {
		res := &http.Response{
			StatusCode: http.StatusBadGateway,
			Status:     "502 Bad Gateway",
			Header:     http.Header{"Content-Type": {"text/plain"}},
		}
		plain := []byte("upstream error " + token + " " + strings.Repeat("x", 600))
		err := responseError(http.MethodGet, "/v1/control/whoami", res, plain)
		msg := err.Error()
		if strings.Contains(msg, token) || !strings.Contains(msg, "[REDACTED]") {
			t.Errorf("plain fallback did not redact token: %q", msg)
		}
		if !strings.HasSuffix(msg, "...") || len(msg) > 700 {
			t.Errorf("plain fallback not bounded: len=%d msg=%q", len(msg), msg)
		}

		jsonRes := &http.Response{
			StatusCode: http.StatusBadRequest,
			Status:     "400 Bad Request",
			Header:     http.Header{"Content-Type": {"application/json"}},
		}
		err = responseError(http.MethodGet, "/v1/control/whoami", jsonRes, []byte(`{"error":"unexpected"}`))
		if !strings.Contains(err.Error(), `{"error":"unexpected"}`) {
			t.Errorf("non-problem JSON fallback = %q; want raw snippet", err.Error())
		}

		badProblemRes := &http.Response{
			StatusCode: http.StatusInternalServerError,
			Status:     "500 Internal Server Error",
			Header:     http.Header{"Content-Type": {"application/problem+json"}},
		}
		err = responseError(http.MethodGet, "/v1/control/whoami", badProblemRes, []byte(`{not valid json`))
		if !strings.Contains(err.Error(), `{not valid json`) {
			t.Errorf("malformed problem JSON fallback = %q; want raw snippet", err.Error())
		}
	})
}

func TestResponseErrorBoundsProblemDetails(t *testing.T) {
	body := []byte(`{"detail":"` + strings.Repeat("x", 1024) + `"}`)
	err := responseError(http.MethodGet, "/", &http.Response{StatusCode: http.StatusBadRequest}, body)
	if len(err.Error()) > 600 || !strings.HasSuffix(err.Error(), "...") {
		t.Fatalf("problem not truncated: %d bytes", len(err.Error()))
	}
}
