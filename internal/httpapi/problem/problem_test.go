package problem

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestWriteDefaultsAndAllowedFields(t *testing.T) {
	rec := httptest.NewRecorder()
	Write(rec, Problem{Code: "ERR_INTERNAL"})

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d; want 500", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/problem+json" {
		t.Fatalf("Content-Type = %q; want application/problem+json", ct)
	}

	var obj map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &obj); err != nil {
		t.Fatalf("unmarshal problem: %v", err)
	}
	if obj["type"] != TypeBlank || obj["title"] != "Internal Server Error" || obj["status"] != float64(500) || obj["code"] != "ERR_INTERNAL" {
		t.Fatalf("unexpected problem body: %v", obj)
	}
	for k := range obj {
		switch k {
		case "type", "title", "status", "detail", "instance", "code":
		default:
			t.Fatalf("unexpected problem field %q", k)
		}
	}
	if _, ok := obj["detail"]; ok {
		t.Fatalf("empty detail should be omitted: %v", obj)
	}
	if _, ok := obj["instance"]; ok {
		t.Fatalf("empty instance should be omitted: %v", obj)
	}
}

func TestWritePreservesPreSetHeaders(t *testing.T) {
	rec := httptest.NewRecorder()
	rec.Header().Set("WWW-Authenticate", `Bearer error="invalid_token"`)
	Write(rec, Problem{
		Status: http.StatusUnauthorized,
		Detail: "token expired",
		Code:   "token_expired",
	})

	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d; want 401", rec.Code)
	}
	if got := rec.Header().Get("WWW-Authenticate"); got != `Bearer error="invalid_token"` {
		t.Fatalf("WWW-Authenticate = %q", got)
	}
}

func TestWriteForRequestPopulatesEscapedPath(t *testing.T) {
	req := httptest.NewRequest(http.MethodPost, "/v1/control/pools/pool%201?token=secret", nil)
	rec := httptest.NewRecorder()
	WriteForRequest(rec, req, Problem{
		Status: http.StatusServiceUnavailable,
		Detail: "control plane module unavailable",
		Code:   "ERR_SERVICE_UNAVAILABLE",
	})

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d; want 503", rec.Code)
	}
	var got Problem
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("unmarshal problem: %v", err)
	}
	if got.Instance != "/v1/control/pools/pool%201" {
		t.Fatalf("instance = %q; want escaped path without query", got.Instance)
	}
	if got.Type != TypeBlank || got.Title != "Service Unavailable" || got.Code != "ERR_SERVICE_UNAVAILABLE" {
		t.Fatalf("unexpected problem: %+v", got)
	}
}

func TestWriteForRequestHandlesNilRequestAndExplicitInstance(t *testing.T) {
	recNil := httptest.NewRecorder()
	WriteForRequest(recNil, nil, Problem{Status: http.StatusBadRequest, Code: "ERR_BAD_REQUEST"})
	var gotNil Problem
	if err := json.Unmarshal(recNil.Body.Bytes(), &gotNil); err != nil {
		t.Fatal(err)
	}
	if gotNil.Instance != "" {
		t.Fatalf("nil request produced instance = %q", gotNil.Instance)
	}

	recExplicit := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/ignored", nil)
	WriteForRequest(recExplicit, req, Problem{
		Status:   http.StatusConflict,
		Instance: "/custom/instance",
		Code:     "ERR_STATE_CONFLICT",
	})
	var gotExplicit Problem
	if err := json.Unmarshal(recExplicit.Body.Bytes(), &gotExplicit); err != nil {
		t.Fatal(err)
	}
	if gotExplicit.Instance != "/custom/instance" {
		t.Fatalf("explicit instance overwritten: %q", gotExplicit.Instance)
	}
}

func TestWriteJSON(t *testing.T) {
	rec := httptest.NewRecorder()
	WriteJSON(rec, http.StatusCreated, map[string]string{"id": "job_1"})
	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d; want 201", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Fatalf("Content-Type = %q; want application/json", ct)
	}
	var body map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body["id"] != "job_1" {
		t.Fatalf("body = %v", body)
	}
}

func TestWriteJSONMarshalErrorWritesProblem(t *testing.T) {
	rec := httptest.NewRecorder()
	WriteJSON(rec, http.StatusOK, make(chan int))
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d; want 500", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/problem+json" {
		t.Fatalf("Content-Type = %q; want application/problem+json", ct)
	}
	var got Problem
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got.Status != http.StatusInternalServerError || got.Code != "ERR_INTERNAL" || got.Type != TypeBlank {
		t.Fatalf("problem = %+v", got)
	}
}

func TestWriteJSONFallback(t *testing.T) {
	recOK := httptest.NewRecorder()
	WriteJSONFallback(recOK, http.StatusOK, map[string]string{"status": "ok"}, http.StatusInternalServerError, []byte(`{"status":"error"}`))
	if recOK.Code != http.StatusOK || recOK.Header().Get("Content-Type") != "application/json" {
		t.Fatalf("ok response = %d %q", recOK.Code, recOK.Header().Get("Content-Type"))
	}

	recErr := httptest.NewRecorder()
	WriteJSONFallback(recErr, http.StatusOK, make(chan int), http.StatusInternalServerError, []byte(`{"status":"error"}`))
	if recErr.Code != http.StatusInternalServerError {
		t.Fatalf("fallback status = %d; want 500", recErr.Code)
	}
	if ct := recErr.Header().Get("Content-Type"); ct != "application/json" {
		t.Fatalf("fallback Content-Type = %q; want application/json", ct)
	}
	if got := recErr.Body.String(); got != `{"status":"error"}` {
		t.Fatalf("fallback body = %q; want %q", got, `{"status":"error"}`)
	}
}
