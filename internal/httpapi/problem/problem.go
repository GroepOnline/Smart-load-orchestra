package problem

import (
	"encoding/json"
	"net/http"
)

// TypeBlank is the RFC 9457 default problem type URI for status-shaped errors.
const TypeBlank = "about:blank"

// Problem is the RFC 9457 application/problem+json wire envelope shared across
// all HTTP planes. It carries only the six fields permitted by the OpenAPI
// Problem schema (additionalProperties: false).
type Problem struct {
	Type     string `json:"type"`
	Title    string `json:"title"`
	Status   int    `json:"status"`
	Detail   string `json:"detail,omitempty"`
	Instance string `json:"instance,omitempty"`
	Code     string `json:"code,omitempty"`
}

// Write serializes p as an RFC 9457 application/problem+json response.
// Missing Status defaults to 500, missing Type defaults to TypeBlank, and
// missing Title defaults to http.StatusText(Status). Pre-set response headers
// such as WWW-Authenticate are preserved.
func Write(w http.ResponseWriter, p Problem) {
	if p.Status == 0 {
		p.Status = http.StatusInternalServerError
	}
	if p.Type == "" {
		p.Type = TypeBlank
	}
	if p.Title == "" {
		p.Title = http.StatusText(p.Status)
	}
	raw, err := json.Marshal(p)
	if err != nil {
		p.Status = http.StatusInternalServerError
		raw = []byte(`{"type":"about:blank","title":"Internal Server Error","status":500,"code":"ERR_INTERNAL"}`)
	}
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(p.Status)
	_, _ = w.Write(raw)
}

// WriteForRequest populates p.Instance from r.URL.EscapedPath() when p.Instance
// is empty and r has a non-nil URL, then delegates to Write.
func WriteForRequest(w http.ResponseWriter, r *http.Request, p Problem) {
	if p.Instance == "" && r != nil && r.URL != nil {
		p.Instance = r.URL.EscapedPath()
	}
	Write(w, p)
}

// WriteJSON marshals v as JSON and writes it with Content-Type application/json.
// If marshaling fails, it writes a 500 ERR_INTERNAL RFC 9457 problem response.
func WriteJSON(w http.ResponseWriter, status int, v any) {
	raw, err := json.Marshal(v)
	if err != nil {
		Write(w, Problem{
			Status: http.StatusInternalServerError,
			Code:   "ERR_INTERNAL",
		})
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(raw)
}

// WriteJSONFallback marshals v as JSON and writes it with Content-Type
// application/json. If marshaling fails, it writes fallbackStatus and fallback
// instead.
func WriteJSONFallback(w http.ResponseWriter, status int, v any, fallbackStatus int, fallback []byte) {
	raw, err := json.Marshal(v)
	if err != nil {
		status = fallbackStatus
		raw = fallback
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(raw)
}

// UnavailableHandler returns a 503 ERR_SERVICE_UNAVAILABLE RFC 9457 handler with
// the given detail message.
func UnavailableHandler(detail string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		WriteForRequest(w, r, Problem{
			Status: http.StatusServiceUnavailable,
			Title:  http.StatusText(http.StatusServiceUnavailable),
			Detail: detail,
			Code:   "ERR_SERVICE_UNAVAILABLE",
		})
	})
}
