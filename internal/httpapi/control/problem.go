package control

import (
	"encoding/json"
	"errors"
	"net/http"

	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
)

// problemTypeBlank is the RFC 9457 default type for status-shaped problems.
// source: https://www.rfc-editor.org/rfc/rfc9457#section-3.1
// checked: 2026-11-28
const problemTypeBlank = "about:blank"

// ProblemErrorHandler is the central RFC 9457 mapper for Plane 1 strict-server
// errors. Unknown errors intentionally lose their internal detail.
func ProblemErrorHandler(w http.ResponseWriter, r *http.Request, err error) {
	var approval *controlsvc.ApprovalRequiredError
	if errors.As(err, &approval) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(map[string]string{
			"id":    approval.Approval.ID,
			"state": string(approval.Approval.Status),
		})
		return
	}

	status := http.StatusInternalServerError
	title := http.StatusText(status)
	code := string(controlsvc.ErrCodeInternal)
	detail := ""
	if ce, ok := controlsvc.AsControlError(err); ok {
		status = ce.StatusHint
		if status < 400 || status > 599 {
			status = http.StatusInternalServerError
		}
		if ce.Title != "" {
			title = ce.Title
		} else {
			title = http.StatusText(status)
		}
		code = string(ce.Code)
		detail = ce.Detail
	}

	typeAttr := problemTypeBlank
	problem := Problem{
		Type:   typeAttr,
		Title:  title,
		Status: status,
		Code:   &code,
	}
	if detail != "" {
		problem.Detail = &detail
	}
	if r != nil && r.URL != nil {
		instance := r.URL.EscapedPath()
		if instance != "" {
			problem.Instance = &instance
		}
	}
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(problem)
}

// Ensure the handler remains a pure response boundary rather than depending on
// request-scoped mutable state.
var _ func(http.ResponseWriter, *http.Request, error) = ProblemErrorHandler
