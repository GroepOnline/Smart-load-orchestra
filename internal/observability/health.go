package observability

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/problem"
)

var healthMarshalFallback = []byte(`{"status":"error"}`)

// DeploymentIdentity identifies the deployed blue-green color slot and release build.
type DeploymentIdentity struct {
	Color     string
	Version   string
	TargetSHA string
}

// DeploymentIdentityFromEnv reads deployment identity from ORCHESTRA_COLOR,
// ORCHESTRA_VERSION, and ORCHESTRA_TARGET_SHA environment variables.
func DeploymentIdentityFromEnv() DeploymentIdentity {
	return DeploymentIdentity{
		Color:     strings.TrimSpace(os.Getenv("ORCHESTRA_COLOR")),
		Version:   strings.TrimSpace(os.Getenv("ORCHESTRA_VERSION")),
		TargetSHA: strings.TrimSpace(os.Getenv("ORCHESTRA_TARGET_SHA")),
	}
}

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
	planes   []string
	checks   []Check
	identity DeploymentIdentity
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
		planes:   append([]string(nil), planes...),
		checks:   append([]Check(nil), checks...),
		identity: DeploymentIdentityFromEnv(),
	}, nil
}

// WithDeploymentIdentity overrides the deployment identity reported by /readyz.
func (h *Health) WithDeploymentIdentity(id DeploymentIdentity) *Health {
	h.identity = DeploymentIdentity{
		Color:     strings.TrimSpace(id.Color),
		Version:   strings.TrimSpace(id.Version),
		TargetSHA: strings.TrimSpace(id.TargetSHA),
	}
	return h
}

// Live implements GET /healthz: the process answers 200 OK with its configured
// planes. Liveness intentionally runs no checks — a running process is alive
// even while dependencies flap.
func (h *Health) Live(w http.ResponseWriter, r *http.Request) {
	problem.WriteJSONFallback(w, http.StatusOK, map[string]any{
		"status": "ok",
		"planes": h.planes,
	}, http.StatusInternalServerError, healthMarshalFallback)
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
	problem.WriteJSONFallback(w, code, map[string]any{
		"status":     status,
		"checks":     detail,
		"color":      h.identity.Color,
		"version":    h.identity.Version,
		"target_sha": h.identity.TargetSHA,
	}, http.StatusInternalServerError, healthMarshalFallback)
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
