package control

import (
	"encoding/json"
	"errors"
	"net/http"

	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	chefRuntime "github.com/GroepOnline/Smart-load-orchestra/internal/runtime"
)

// ProblemErrorHandler is the central RFC 9457 mapper for Plane 1 strict-server
// errors. Unknown errors intentionally lose their internal detail.
func ProblemErrorHandler(w http.ResponseWriter, r *http.Request, err error) {
	var approval *controlsvc.ApprovalRequiredError
	if errors.As(err, &approval) && approval != nil {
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
	code := ProblemCode(controlsvc.ErrCodeInternal)
	detail := ""
	if ce, ok := controlsvc.AsControlError(err); ok && ce != nil {
		if ce.StatusHint >= 400 && ce.StatusHint <= 599 {
			status = ce.StatusHint
			detail = ce.Detail
		}
		if ce.Title != "" {
			title = ce.Title
		} else {
			title = http.StatusText(status)
		}
		if ce.Code != "" {
			code = ProblemCode(ce.Code)
		}
	}

	typeAttr := chefRuntime.ProblemTypeBlank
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
