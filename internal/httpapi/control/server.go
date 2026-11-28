package control

import (
	"errors"
	"net/http"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
)

// HandlerConfig carries the externally configured Control Plane HTTP boundary.
type HandlerConfig struct {
	Service          *controlsvc.Service
	Authenticator    auth.Authenticator
	DefaultPageLimit int
	WAF              WAFConfig
}

// NewStrictHTTPHandler wires the strict interface to the generated HTTP router
// and maps both bind failures and application errors through RFC 9457.
func NewStrictHTTPHandler(ssi StrictServerInterface) http.Handler {
	strict := NewStrictHandlerWithOptions(ssi, nil, StrictHTTPServerOptions{
		RequestErrorHandlerFunc:  requestProblemErrorHandler,
		ResponseErrorHandlerFunc: ProblemErrorHandler,
	})
	return HandlerWithOptions(strict, StdHTTPServerOptions{ErrorHandlerFunc: requestProblemErrorHandler})
}

func requestProblemErrorHandler(w http.ResponseWriter, r *http.Request, err error) {
	var maxBytes *http.MaxBytesError
	if errors.As(err, &maxBytes) {
		ProblemErrorHandler(w, r, &controlsvc.ControlError{
			Code:       controlsvc.ErrCodeBadRequest,
			StatusHint: http.StatusRequestEntityTooLarge,
			Title:      http.StatusText(http.StatusRequestEntityTooLarge),
			Detail:     "request body exceeds configured limit",
			Err:        err,
		})
		return
	}
	ProblemErrorHandler(w, r, &controlsvc.ControlError{
		Code:       controlsvc.ErrCodeBadRequest,
		StatusHint: http.StatusBadRequest,
		Title:      "Bad Request",
		Detail:     "request does not match the OpenAPI contract",
		Err:        err,
	})
}

// NewHandler composes the production Plane 1 chain: WAF outside, bearer
// authentication inside, then the generated strict-server router.
func NewHandler(cfg HandlerConfig) (http.Handler, error) {
	if cfg.Service == nil {
		return nil, errors.New("httpapi control: service is required")
	}
	if cfg.Authenticator == nil {
		return nil, errors.New("httpapi control: authenticator is required")
	}
	if cfg.DefaultPageLimit < 1 {
		return nil, errors.New("httpapi control: default page limit must be positive")
	}
	if err := cfg.WAF.validate(); err != nil {
		return nil, err
	}
	core := NewStrictHTTPHandler(NewTransport(cfg.Service, cfg.DefaultPageLimit))
	authed := auth.RequireAuthentication(cfg.Authenticator, core)
	return NewWAFMiddleware(cfg.WAF, authed)
}
