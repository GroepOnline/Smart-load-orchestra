package telemetryapi

import (
	"errors"
	"fmt"
	"net/http"

	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
)

// ReplayError carries structured RFC 9457 Problem metadata for a failed DLQ
// replay without exposing signing secrets, raw payloads, or downstream bodies.
type ReplayError struct {
	HTTPStatus       int
	Code             telemetryhttp.ProblemCode
	Title            string
	Detail           string
	FailureClass     telemetryhttp.ProblemFailureClass
	Retryable        bool
	DownstreamStatus int
	Sentinel         error
	Cause            error
}

func (e *ReplayError) Error() string {
	if e.Detail != "" {
		return fmt.Sprintf("telemetryapi: replay failed (%s): %s", e.FailureClass, e.Detail)
	}
	return fmt.Sprintf("telemetryapi: replay failed (%s)", e.FailureClass)
}

func (e *ReplayError) Unwrap() []error {
	out := make([]error, 0, 2)
	if e.Sentinel != nil {
		out = append(out, e.Sentinel)
	}
	if e.Cause != nil {
		out = append(out, e.Cause)
	}
	return out
}

func validDownstreamStatus(code int) int {
	if code >= 100 && code <= 599 {
		return code
	}
	return 0
}

func isRetryableReplayResult(result webhook.Result) bool {
	return result.Retryable ||
		result.StatusCode == http.StatusRequestTimeout ||
		result.StatusCode == http.StatusTooManyRequests ||
		result.StatusCode >= http.StatusInternalServerError
}

func classifyReplayFailure(result webhook.Result) error {
	switch {
	case errors.Is(result.Err, webhook.ErrNotFound):
		return &ReplayError{
			HTTPStatus:   http.StatusNotFound,
			Code:         telemetryhttp.ProblemCodeERRNOTFOUND,
			Title:        "Not Found",
			Detail:       "dead-letter entry not found",
			FailureClass: telemetryhttp.ProblemFailureClassNotFound,
			Retryable:    false,
			Sentinel:     ErrNotFound,
			Cause:        result.Err,
		}
	case errors.Is(result.Err, redisstore.ErrKey), errors.Is(result.Err, redisstore.ErrBadInput):
		return fmt.Errorf("%w: invalid subscription or event id", ErrBadRequest)
	case errors.Is(result.Err, webhook.ErrInvalidEndpoint), errors.Is(result.Err, webhook.ErrBlockedAddress):
		return &ReplayError{
			HTTPStatus:   http.StatusBadRequest,
			Code:         telemetryhttp.ProblemCodeERRBADREQUEST,
			Title:        "Bad Request",
			Detail:       "webhook delivery endpoint is invalid or blocked",
			FailureClass: telemetryhttp.ProblemFailureClassInvalidEndpoint,
			Retryable:    false,
			Sentinel:     ErrBadRequest,
			Cause:        result.Err,
		}
	case isRetryableReplayResult(result):
		downstream := validDownstreamStatus(result.StatusCode)
		detail := "downstream webhook delivery failed with a retryable error"
		if downstream > 0 {
			detail = fmt.Sprintf("downstream webhook endpoint returned retryable status %d", downstream)
		}
		return &ReplayError{
			HTTPStatus:       http.StatusServiceUnavailable,
			Code:             telemetryhttp.ProblemCodeERRSERVICEUNAVAILABLE,
			Title:            "Service Unavailable",
			Detail:           detail,
			FailureClass:     telemetryhttp.ProblemFailureClassDownstreamRetryable,
			Retryable:        true,
			DownstreamStatus: downstream,
			Sentinel:         ErrServiceUnavailable,
			Cause:            result.Err,
		}
	case result.StatusCode >= http.StatusMultipleChoices && result.StatusCode < http.StatusInternalServerError:
		return &ReplayError{
			HTTPStatus:       http.StatusUnprocessableEntity,
			Code:             telemetryhttp.ProblemCodeERRUNPROCESSABLE,
			Title:            "Unprocessable Entity",
			Detail:           fmt.Sprintf("downstream webhook endpoint rejected delivery with status %d", result.StatusCode),
			FailureClass:     telemetryhttp.ProblemFailureClassDownstreamRejected,
			Retryable:        false,
			DownstreamStatus: result.StatusCode,
			Sentinel:         ErrUnprocessable,
			Cause:            result.Err,
		}
	default:
		return &ReplayError{
			HTTPStatus:   http.StatusInternalServerError,
			Code:         telemetryhttp.ProblemCodeERRINTERNAL,
			Title:        "Internal Server Error",
			Detail:       "replay failed due to an internal error",
			FailureClass: telemetryhttp.ProblemFailureClassInternalError,
			Retryable:    false,
			Cause:        result.Err,
		}
	}
}
