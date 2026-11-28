package control

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	chefRuntime "github.com/GroepOnline/Smart-load-orchestra/internal/runtime"
)

func TestProblemErrorHandlerMapsControlError(t *testing.T) {
	req := httptest.NewRequest(http.MethodPost, "/v1/control/pools?x=secret", nil)
	rec := httptest.NewRecorder()
	err := &controlsvc.ControlError{
		Code:       controlsvc.ErrCodeIdempotencyConflict,
		StatusHint: 409,
		Title:      "Conflict",
		Detail:     "same key still in flight",
	}
	ProblemErrorHandler(rec, req, err)
	if rec.Code != 409 {
		t.Fatalf("status=%d, want 409", rec.Code)
	}
	if got := rec.Header().Get("Content-Type"); got != "application/problem+json" {
		t.Fatalf("content-type=%q", got)
	}
	var body Problem
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body.Type != chefRuntime.ProblemTypeBlank || body.Title != "Conflict" || body.Status != 409 {
		t.Fatalf("problem=%+v", body)
	}
	if body.Detail == nil || *body.Detail != "same key still in flight" {
		t.Fatalf("detail=%v", body.Detail)
	}
	if body.Instance == nil || *body.Instance != "/v1/control/pools" {
		t.Fatalf("instance=%v", body.Instance)
	}
}

func TestProblemErrorHandlerHidesUnknownError(t *testing.T) {
	rec := httptest.NewRecorder()
	ProblemErrorHandler(rec, httptest.NewRequest(http.MethodGet, "/v1/control/pools", nil), errors.New("redis password leaked"))
	if rec.Code != 500 {
		t.Fatalf("status=%d, want 500", rec.Code)
	}
	if rec.Body.String() == "" || json.Valid(rec.Body.Bytes()) == false {
		t.Fatalf("invalid problem body %q", rec.Body.String())
	}
	if got := rec.Body.String(); got == "" || strings.Contains(got, "redis password") {
		t.Fatalf("unknown internals leaked: %q", got)
	}
}

func TestProblemErrorHandlerMapsApprovalRequiredToAccepted(t *testing.T) {
	rec := httptest.NewRecorder()
	approval := domain.Approval{ID: "apr_1", Status: domain.ApprovalPending}
	ProblemErrorHandler(rec, httptest.NewRequest(http.MethodDelete, "/v1/control/systems/sys_1", nil), &controlsvc.ApprovalRequiredError{Approval: approval})
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status=%d, want 202", rec.Code)
	}
	if got := rec.Header().Get("Content-Type"); got != "application/json" {
		t.Fatalf("content-type=%q", got)
	}
	var body struct {
		ID    string `json:"id"`
		State string `json:"state"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body.ID != "apr_1" || body.State != string(domain.ApprovalPending) {
		t.Fatalf("accepted body=%+v", body)
	}
}

func TestProblemErrorHandlerNormalizesInvalidControlError(t *testing.T) {
	rec := httptest.NewRecorder()
	err := &controlsvc.ControlError{
		StatusHint: 200,
		Detail:     "internal trace should not leak on invalid status",
	}
	ProblemErrorHandler(rec, nil, err)
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status=%d, want 500", rec.Code)
	}
	var body Problem
	if uerr := json.Unmarshal(rec.Body.Bytes(), &body); uerr != nil {
		t.Fatal(uerr)
	}
	if body.Code == nil || *body.Code != ProblemCode(controlsvc.ErrCodeInternal) {
		t.Fatalf("code=%v, want %s", body.Code, controlsvc.ErrCodeInternal)
	}
	if body.Detail != nil {
		t.Fatalf("detail=%q leaked on out-of-range status", *body.Detail)
	}
	if body.Instance != nil {
		t.Fatalf("nil request produced instance=%q", *body.Instance)
	}
}
