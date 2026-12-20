package control

import (
	"errors"
	"net/http"

	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/problem"
	chefRuntime "github.com/GroepOnline/Smart-load-orchestra/internal/runtime"
)

// ProblemErrorHandler is the central RFC 9457 mapper for Plane 1 strict-server
// errors. Unknown errors intentionally lose their internal detail.
func ProblemErrorHandler(w http.ResponseWriter, r *http.Request, err error) {
	var approval *controlsvc.ApprovalRequiredError
	if errors.As(err, &approval) && approval != nil {
		problem.WriteJSON(w, http.StatusAccepted, map[string]string{
			"id":    approval.Approval.ID,
			"state": string(approval.Approval.Status),
		})
		return
	}

	status := http.StatusInternalServerError
	title := http.StatusText(status)
	code := string(controlsvc.ErrCodeInternal)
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
			code = string(ce.Code)
		}
	}

	problem.WriteForRequest(w, r, problem.Problem{
		Type:   chefRuntime.ProblemTypeBlank,
		Title:  title,
		Status: status,
		Detail: detail,
		Code:   code,
	})
}

// Ensure the handler remains a pure response boundary rather than depending on
// request-scoped mutable state.
var _ func(http.ResponseWriter, *http.Request, error) = ProblemErrorHandler
