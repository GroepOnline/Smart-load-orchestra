package telemetryapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
	"github.com/santhosh-tekuri/jsonschema/v6"
	"go.yaml.in/yaml/v3"
)

type stubReplayResultReplayer struct {
	results []webhook.Result
	calls   int
}

func (r *stubReplayResultReplayer) ReplaySubscription(_ context.Context, _, _ string) webhook.Result {
	idx := r.calls
	r.calls++
	if idx < len(r.results) {
		return r.results[idx]
	}
	return webhook.Result{OK: true}
}

func compileTelemetryProblemSchema(t *testing.T) *jsonschema.Schema {
	t.Helper()
	rawYAML, err := os.ReadFile(filepath.Join("..", "..", "api", "openapi", "telemetry-v1.yaml"))
	if err != nil {
		t.Fatalf("read telemetry-v1.yaml: %v", err)
	}
	var doc map[string]any
	if err := yaml.Unmarshal(rawYAML, &doc); err != nil {
		t.Fatalf("parse telemetry-v1.yaml: %v", err)
	}
	components, ok := doc["components"].(map[string]any)
	if !ok {
		t.Fatal("telemetry-v1.yaml missing components")
	}
	schemas, ok := components["schemas"].(map[string]any)
	if !ok {
		t.Fatal("telemetry-v1.yaml missing components.schemas")
	}
	problemSchema, ok := schemas["Problem"].(map[string]any)
	if !ok {
		t.Fatal("telemetry-v1.yaml missing Problem schema")
	}
	compiler := jsonschema.NewCompiler()
	if err := compiler.AddResource("problem.json", problemSchema); err != nil {
		t.Fatalf("add Problem schema resource: %v", err)
	}
	compiled, err := compiler.Compile("problem.json")
	if err != nil {
		t.Fatalf("compile Problem schema: %v", err)
	}
	return compiled
}

func TestReplayDeadLetterClassificationAndIdempotencyAbort(t *testing.T) {
	tests := []struct {
		name               string
		result             webhook.Result
		wantHTTPStatus     int
		wantCode           telemetryhttp.ProblemCode
		wantFailureClass   telemetryhttp.ProblemFailureClass
		wantRetryable      bool
		wantDownstreamCode int
		wantSentinel       error
	}{
		{
			name:             "not found",
			result:           webhook.Result{DeliveryID: "evt_1", Err: fmt.Errorf("webhook: replay: %w", webhook.ErrNotFound)},
			wantHTTPStatus:   http.StatusNotFound,
			wantCode:         telemetryhttp.ProblemCodeERRNOTFOUND,
			wantFailureClass: telemetryhttp.ProblemFailureClassNotFound,
			wantRetryable:    false,
			wantSentinel:     ErrNotFound,
		},
		{
			name:             "invalid endpoint",
			result:           webhook.Result{DeliveryID: "evt_1", Err: fmt.Errorf("%w: http://bad", webhook.ErrInvalidEndpoint)},
			wantHTTPStatus:   http.StatusBadRequest,
			wantCode:         telemetryhttp.ProblemCodeERRBADREQUEST,
			wantFailureClass: telemetryhttp.ProblemFailureClassInvalidEndpoint,
			wantRetryable:    false,
			wantSentinel:     ErrBadRequest,
		},
		{
			name:             "blocked ssrf address",
			result:           webhook.Result{DeliveryID: "evt_1", Err: fmt.Errorf("%w: 127.0.0.1", webhook.ErrBlockedAddress)},
			wantHTTPStatus:   http.StatusBadRequest,
			wantCode:         telemetryhttp.ProblemCodeERRBADREQUEST,
			wantFailureClass: telemetryhttp.ProblemFailureClassInvalidEndpoint,
			wantRetryable:    false,
			wantSentinel:     ErrBadRequest,
		},
		{
			name:               "downstream 503 retryable",
			result:             webhook.Result{DeliveryID: "evt_1", StatusCode: http.StatusServiceUnavailable, Retryable: true, DeadLettered: true, Err: errors.New("webhook: returned 503: raw-secret-body")},
			wantHTTPStatus:     http.StatusServiceUnavailable,
			wantCode:           telemetryhttp.ProblemCodeERRSERVICEUNAVAILABLE,
			wantFailureClass:   telemetryhttp.ProblemFailureClassDownstreamRetryable,
			wantRetryable:      true,
			wantDownstreamCode: http.StatusServiceUnavailable,
			wantSentinel:       ErrServiceUnavailable,
		},
		{
			name:               "downstream 429 retryable",
			result:             webhook.Result{DeliveryID: "evt_1", StatusCode: http.StatusTooManyRequests, Retryable: true, Err: errors.New("webhook: returned 429")},
			wantHTTPStatus:     http.StatusServiceUnavailable,
			wantCode:           telemetryhttp.ProblemCodeERRSERVICEUNAVAILABLE,
			wantFailureClass:   telemetryhttp.ProblemFailureClassDownstreamRetryable,
			wantRetryable:      true,
			wantDownstreamCode: http.StatusTooManyRequests,
			wantSentinel:       ErrServiceUnavailable,
		},
		{
			name:               "downstream 408 retryable",
			result:             webhook.Result{DeliveryID: "evt_1", StatusCode: http.StatusRequestTimeout, Retryable: true, Err: errors.New("webhook: returned 408")},
			wantHTTPStatus:     http.StatusServiceUnavailable,
			wantCode:           telemetryhttp.ProblemCodeERRSERVICEUNAVAILABLE,
			wantFailureClass:   telemetryhttp.ProblemFailureClassDownstreamRetryable,
			wantRetryable:      true,
			wantDownstreamCode: http.StatusRequestTimeout,
			wantSentinel:       ErrServiceUnavailable,
		},
		{
			name:             "network timeout retryable without downstream status",
			result:           webhook.Result{DeliveryID: "evt_1", StatusCode: 0, Retryable: true, Err: errors.New("webhook: dial timeout")},
			wantHTTPStatus:   http.StatusServiceUnavailable,
			wantCode:         telemetryhttp.ProblemCodeERRSERVICEUNAVAILABLE,
			wantFailureClass: telemetryhttp.ProblemFailureClassDownstreamRetryable,
			wantRetryable:    true,
			wantSentinel:     ErrServiceUnavailable,
		},
		{
			name:               "downstream 401 rejected",
			result:             webhook.Result{DeliveryID: "evt_1", StatusCode: http.StatusUnauthorized, Retryable: false, Err: errors.New("webhook: returned 401: invalid signature secret=xyz")},
			wantHTTPStatus:     http.StatusUnprocessableEntity,
			wantCode:           telemetryhttp.ProblemCodeERRUNPROCESSABLE,
			wantFailureClass:   telemetryhttp.ProblemFailureClassDownstreamRejected,
			wantRetryable:      false,
			wantDownstreamCode: http.StatusUnauthorized,
			wantSentinel:       ErrUnprocessable,
		},
		{
			name:               "downstream 400 rejected",
			result:             webhook.Result{DeliveryID: "evt_1", StatusCode: http.StatusBadRequest, Retryable: false, Err: errors.New("webhook: returned 400: bad payload")},
			wantHTTPStatus:     http.StatusUnprocessableEntity,
			wantCode:           telemetryhttp.ProblemCodeERRUNPROCESSABLE,
			wantFailureClass:   telemetryhttp.ProblemFailureClassDownstreamRejected,
			wantRetryable:      false,
			wantDownstreamCode: http.StatusBadRequest,
			wantSentinel:       ErrUnprocessable,
		},
		{
			name:               "downstream 302 redirect rejected",
			result:             webhook.Result{DeliveryID: "evt_1", StatusCode: http.StatusFound, Retryable: false, Err: errors.New("webhook: returned 302")},
			wantHTTPStatus:     http.StatusUnprocessableEntity,
			wantCode:           telemetryhttp.ProblemCodeERRUNPROCESSABLE,
			wantFailureClass:   telemetryhttp.ProblemFailureClassDownstreamRejected,
			wantRetryable:      false,
			wantDownstreamCode: http.StatusFound,
			wantSentinel:       ErrUnprocessable,
		},
		{
			name:             "internal redis delete failure",
			result:           webhook.Result{DeliveryID: "evt_1", StatusCode: http.StatusOK, OK: true, Err: errors.New("redis: connection refused secret_ref")},
			wantHTTPStatus:   http.StatusInternalServerError,
			wantCode:         telemetryhttp.ProblemCodeERRINTERNAL,
			wantFailureClass: telemetryhttp.ProblemFailureClassInternalError,
			wantRetryable:    false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			svc, _ := env(t)
			replayer := &stubReplayResultReplayer{results: []webhook.Result{tc.result, {DeliveryID: "evt_1", OK: true}}}
			svc.deps.Replayer = replayer

			_, _, err := svc.ReplayDeadLetter(context.Background(), "sub_1", "evt_1", "idem-1", []byte(`{"event_id":"evt_1"}`))
			if err == nil {
				t.Fatal("expected error, got nil")
			}
			if tc.wantSentinel != nil && !errors.Is(err, tc.wantSentinel) {
				t.Fatalf("err=%v, want errors.Is(_, %v)", err, tc.wantSentinel)
			}
			var re *ReplayError
			if !errors.As(err, &re) {
				t.Fatalf("err=%T, want *ReplayError", err)
			}
			if re.HTTPStatus != tc.wantHTTPStatus || re.Code != tc.wantCode || re.FailureClass != tc.wantFailureClass || re.Retryable != tc.wantRetryable || re.DownstreamStatus != tc.wantDownstreamCode {
				t.Fatalf("got %+v; want status=%d code=%s class=%s retryable=%v downstream=%d",
					re, tc.wantHTTPStatus, tc.wantCode, tc.wantFailureClass, tc.wantRetryable, tc.wantDownstreamCode)
			}

			// Verify Idempotency-Key was aborted so a subsequent retry with the same key succeeds.
			status, _, retryErr := svc.ReplayDeadLetter(context.Background(), "sub_1", "evt_1", "idem-1", []byte(`{"event_id":"evt_1"}`))
			if retryErr != nil || status != http.StatusAccepted || replayer.calls != 2 {
				t.Fatalf("retry after aborted failure status=%d err=%v calls=%d; want 202 nil 2", status, retryErr, replayer.calls)
			}
		})
	}
}

func TestReplayDeadLetterInvalidSubIDTranslatesToBadRequest(t *testing.T) {
	svc, _ := env(t)
	svc.deps.Replayer = &stubReplayResultReplayer{
		results: []webhook.Result{{DeliveryID: "evt_1", Err: fmt.Errorf("webhook: replay: %w", redisstore.ErrKey)}},
	}
	if _, _, err := svc.ReplayDeadLetter(context.Background(), "sub_bad", "evt_1", "idem-bad", []byte(`{"event_id":"evt_1"}`)); !errors.Is(err, ErrBadRequest) {
		t.Fatalf("err=%v, want ErrBadRequest", err)
	}
	if _, _, err := svc.ReplayDeadLetter(context.Background(), "", "evt_1", "idem-empty", []byte(`{"event_id":"evt_1"}`)); !errors.Is(err, ErrBadRequest) {
		t.Fatalf("empty subID err=%v, want ErrBadRequest", err)
	}
}

func TestReplayDeadLetterHTTPContractAgainstOpenAPISchema(t *testing.T) {
	schema := compileTelemetryProblemSchema(t)

	cases := []struct {
		name               string
		result             webhook.Result
		wantStatus         int
		wantCode           string
		wantFailureClass   string
		wantRetryable      bool
		wantDownstreamCode int
		forbiddenSubstr    string
	}{
		{
			name:             "404 not found",
			result:           webhook.Result{DeliveryID: "evt_1", Err: fmt.Errorf("missing: %w", webhook.ErrNotFound)},
			wantStatus:       http.StatusNotFound,
			wantCode:         "ERR_NOT_FOUND",
			wantFailureClass: "not_found",
			wantRetryable:    false,
		},
		{
			name:             "400 invalid endpoint",
			result:           webhook.Result{DeliveryID: "evt_1", Err: fmt.Errorf("%w: https://169.254.169.254/secret", webhook.ErrBlockedAddress)},
			wantStatus:       http.StatusBadRequest,
			wantCode:         "ERR_BAD_REQUEST",
			wantFailureClass: "invalid_endpoint",
			wantRetryable:    false,
			forbiddenSubstr:  "169.254.169.254",
		},
		{
			name:               "422 downstream rejected",
			result:             webhook.Result{DeliveryID: "evt_1", StatusCode: http.StatusUnauthorized, Retryable: false, Err: errors.New("webhook: returned 401: whsec_topsecret_leak")},
			wantStatus:         http.StatusUnprocessableEntity,
			wantCode:           "ERR_UNPROCESSABLE",
			wantFailureClass:   "downstream_rejected",
			wantRetryable:      false,
			wantDownstreamCode: http.StatusUnauthorized,
			forbiddenSubstr:    "whsec_topsecret_leak",
		},
		{
			name:               "503 downstream retryable with status",
			result:             webhook.Result{DeliveryID: "evt_1", StatusCode: http.StatusServiceUnavailable, Retryable: true, Err: errors.New("webhook: returned 503: internal upstream body")},
			wantStatus:         http.StatusServiceUnavailable,
			wantCode:           "ERR_SERVICE_UNAVAILABLE",
			wantFailureClass:   "downstream_retryable",
			wantRetryable:      true,
			wantDownstreamCode: http.StatusServiceUnavailable,
			forbiddenSubstr:    "internal upstream body",
		},
		{
			name:             "503 downstream retryable timeout omits downstream_status",
			result:           webhook.Result{DeliveryID: "evt_1", StatusCode: 0, Retryable: true, Err: errors.New("webhook: context deadline exceeded")},
			wantStatus:       http.StatusServiceUnavailable,
			wantCode:         "ERR_SERVICE_UNAVAILABLE",
			wantFailureClass: "downstream_retryable",
			wantRetryable:    true,
		},
		{
			name:             "500 internal error",
			result:           webhook.Result{DeliveryID: "evt_1", Err: errors.New("valkey driver credential=secret")},
			wantStatus:       http.StatusInternalServerError,
			wantCode:         "ERR_INTERNAL",
			wantFailureClass: "internal_error",
			wantRetryable:    false,
			forbiddenSubstr:  "credential=secret",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			svc, _ := env(t)
			svc.deps.Replayer = &stubReplayResultReplayer{results: []webhook.Result{tc.result}}
			h := authedHandler(t, svc)

			req := httptest.NewRequest(http.MethodPost, "/v1/telemetry/dlq/sub_1/replay", strings.NewReader(`{"event_id":"evt_1"}`))
			req.Header.Set("Authorization", "Bearer ok")
			req.Header.Set("Idempotency-Key", "contract-"+tc.name)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)

			if rec.Code != tc.wantStatus {
				t.Fatalf("status=%d, want %d; body=%s", rec.Code, tc.wantStatus, rec.Body.String())
			}
			if ct := rec.Header().Get("Content-Type"); ct != "application/problem+json" {
				t.Fatalf("Content-Type=%q, want application/problem+json", ct)
			}
			if tc.forbiddenSubstr != "" && strings.Contains(rec.Body.String(), tc.forbiddenSubstr) {
				t.Fatalf("response leaked sensitive substring %q: %s", tc.forbiddenSubstr, rec.Body.String())
			}

			var raw any
			if err := json.Unmarshal(rec.Body.Bytes(), &raw); err != nil {
				t.Fatalf("unmarshal Problem JSON: %v", err)
			}
			if err := schema.Validate(raw); err != nil {
				t.Fatalf("Problem payload failed OpenAPI schema validation: %v\nbody=%s", err, rec.Body.String())
			}

			var problem telemetryhttp.Problem
			if err := json.Unmarshal(rec.Body.Bytes(), &problem); err != nil {
				t.Fatalf("unmarshal typed Problem: %v", err)
			}
			if problem.Code == nil || string(*problem.Code) != tc.wantCode {
				t.Fatalf("code=%v, want %q", problem.Code, tc.wantCode)
			}
			if problem.FailureClass == nil || string(*problem.FailureClass) != tc.wantFailureClass {
				t.Fatalf("failure_class=%v, want %q", problem.FailureClass, tc.wantFailureClass)
			}
			if problem.Retryable == nil || *problem.Retryable != tc.wantRetryable {
				t.Fatalf("retryable=%v, want %v", problem.Retryable, tc.wantRetryable)
			}
			if tc.wantDownstreamCode == 0 {
				if problem.DownstreamStatus != nil {
					t.Fatalf("downstream_status=%d, want omitted", *problem.DownstreamStatus)
				}
			} else if problem.DownstreamStatus == nil || *problem.DownstreamStatus != tc.wantDownstreamCode {
				t.Fatalf("downstream_status=%v, want %d", problem.DownstreamStatus, tc.wantDownstreamCode)
			}
		})
	}
}

func TestReplayBadInputIsBadRequest(t *testing.T) {
	err := classifyReplayFailure(webhook.Result{Err: fmt.Errorf("invalid identifier: %w", redisstore.ErrBadInput)})
	if !errors.Is(err, ErrBadRequest) {
		t.Fatalf("bad event identifier: %v", err)
	}
}
