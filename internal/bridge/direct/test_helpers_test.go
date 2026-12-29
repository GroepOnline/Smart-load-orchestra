package direct

import (
	"crypto/sha1"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const testHeadSHA = "0123456789abcdef0123456789abcdef01234567"

func gitBlobSHA1(content []byte) string {
	header := fmt.Sprintf("blob %d\x00", len(content))
	sum := sha1.Sum(append([]byte(header), content...))
	return hex.EncodeToString(sum[:])
}

func writeFile(t *testing.T, name, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func policyWith(mode string, percent int, selectors string) string {
	return policyWithVersion("1.1", mode, percent, selectors)
}

func policyWithVersion(version, mode string, percent int, selectors string) string {
	return fmt.Sprintf(`{"schema_version":%q,"dispatch_mode":%q,"canary_percent":%d,"selectors":%s}`,
		version, mode, percent, selectors)
}

func defaultSelectors() string {
	return `[{"name":"ci","repos":["org/repo"],"labels":["ci"],"label_mode":"all"}]`
}

func canaryPolicyPath(t *testing.T, mode string, percent int) string {
	t.Helper()
	return writeFile(t, "canary.json", policyWith(mode, percent, defaultSelectors()))
}

func admissionSelectors(handoff string) string {
	return fmt.Sprintf(`[{"name":"ci","repos":["org/repo"],"labels":["ci"],"label_mode":"all","admission":{"tenant_id":"chefgroep","pool_id":"polp_01KE5Q86002G7PT7N53C4F5A0S","source_id":"src_01KE5Q8600YP1F1M7WM20HANKA","profile_id":"prf_01KE5Q8600YP1F1M7WM20HANKA","priority":10,"trust_tier":"untrusted_ephemeral_ci","handoff_mode":%q,"estimated_units":900,"budget_id":"bud_01KE5Q8600YP1F1M7WM20HANKA"}}]`, handoff)
}

func admissionPolicyPath(t *testing.T, mode, handoff string) string {
	t.Helper()
	return writeFile(t, "canary-admission.json", policyWithVersion("1.2", mode, 100, admissionSelectors(handoff)))
}

func workflowJobAdmissionPayload(action, status, extra string) string {
	if status == "" {
		status = action
	}
	return fmt.Sprintf(`{"action":%q,"repository":{"full_name":"org/repo"}%s,"workflow_job":{"id":456,"run_id":123,"run_attempt":2,"status":%q,"workflow_name":"CI","name":"test-build","labels":["ci"],"head_sha":"%s"}}`,
		action, extra, status, testHeadSHA)
}

type dispatchRecorder struct {
	requests       []recordedRequest
	policyRequests int
	status         int
	body           string
	controlMode    string
}

type recordedRequest struct {
	Method string
	Path   string
	Query  string
	Header http.Header
	Body   []byte
}

func newDispatchServer(t *testing.T, rec *dispatchRecorder) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/v1/control/policy") {
			rec.policyRequests++
			mode := rec.controlMode
			if mode == "" {
				mode = "shadow"
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"dispatch_mode":"` + mode + `"}`))
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read request body: %v", err)
		}
		rec.requests = append(rec.requests, recordedRequest{
			Method: r.Method,
			Path:   r.URL.Path,
			Query:  r.URL.RawQuery,
			Header: r.Header.Clone(),
			Body:   body,
		})
		w.WriteHeader(rec.status)
		_, _ = w.Write([]byte(rec.body))
	}))
}
