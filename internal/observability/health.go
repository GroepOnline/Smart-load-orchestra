package observability

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
)

// CheckFunc probes one readiness dependency; a nil error means the check
// passes. Checks run on every /readyz request (and optionally at /metrics
// scrape time) so they must stay cheap and must not mutate state.
type CheckFunc func(ctx context.Context) error

// Check binds a name to a CheckFunc.
type Check struct {
	Name string
	Func CheckFunc
}

// Health serves the /healthz liveness and /readyz readiness endpoints.
type Health struct {
	planes []string
	checks []Check
}

// NewHealth validates the plane list and check configuration.
func NewHealth(planes []string, checks []Check) (*Health, error) {
	if len(planes) == 0 {
		return nil, fmt.Errorf("observability: at least one plane is required")
	}
	seen := make(map[string]bool, len(checks))
	for i, check := range checks {
		if check.Name == "" {
			return nil, fmt.Errorf("observability: readiness check %d has an empty name", i)
		}
		if check.Func == nil {
			return nil, fmt.Errorf("observability: readiness check %q has no function", check.Name)
		}
		if seen[check.Name] {
			return nil, fmt.Errorf("observability: duplicate readiness check %q", check.Name)
		}
		seen[check.Name] = true
	}
	return &Health{
		planes: append([]string(nil), planes...),
		checks: append([]Check(nil), checks...),
	}, nil
}

// Live implements GET /healthz: the process answers 200 OK with its configured
// planes. Liveness intentionally runs no checks — a running process is alive
// even while dependencies flap.
func (h *Health) Live(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"status": "ok",
		"planes": h.planes,
	})
}

// Ready implements GET /readyz: it runs every configured check and answers 200
// only when all pass. Any failure returns 503 plus a per-check status map so
// operators can see which dependency is down.
func (h *Health) Ready(w http.ResponseWriter, r *http.Request) {
	results := h.CheckAll(r.Context())
	detail := make(map[string]string, len(results))
	code := http.StatusOK
	status := "ok"
	for name, err := range results {
		if err != nil {
			code = http.StatusServiceUnavailable
			status = "unavailable"
			detail[name] = ScrubString(err.Error())
		} else {
			detail[name] = "ok"
		}
	}
	writeJSON(w, code, map[string]any{
		"status": status,
		"checks": detail,
	})
}

// CheckAll runs every readiness check once and returns per-name outcomes; it
// is also used by the metrics readiness gauge.
func (h *Health) CheckAll(ctx context.Context) map[string]error {
	results := make(map[string]error, len(h.checks))
	for _, check := range h.checks {
		results[check.Name] = check.Func(ctx)
	}
	return results
}

func writeJSON(w http.ResponseWriter, code int, body any) {
	data, err := json.Marshal(body)
	if err != nil {
		code = http.StatusInternalServerError
		data = []byte(`{"status":"error"}`)
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_, _ = w.Write(data)
}
