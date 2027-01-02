package control

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestOnboardingTransportEndpoints(t *testing.T) {
	t.Parallel()
	stub := &customStubService{}
	transport := NewCustomTransport(stub, 50)

	t.Run("GET /v1/control/onboarding/status", func(t *testing.T) {
		resp, err := transport.GetOnboardingStatus(t.Context(), GetOnboardingStatusRequestObject{})
		if err != nil {
			t.Fatalf("GetOnboardingStatus: %v", err)
		}
		okResp, ok := resp.(GetOnboardingStatus200JSONResponse)
		if !ok {
			t.Fatalf("unexpected response type %T", resp)
		}
		if okResp.Headers.ETag == nil || *okResp.Headers.ETag != `"rev-1"` {
			t.Fatalf("unexpected ETag header: %v", okResp.Headers.ETag)
		}
		if !okResp.Body.Bootstrapped || okResp.Body.ConfigRevision != 1 {
			t.Fatalf("unexpected status body: %+v", okResp.Body)
		}
	})

	t.Run("POST /v1/control/onboarding/ci-repository", func(t *testing.T) {
		body := OnboardCIRepositoryJSONRequestBody{
			Repository: "acme/service",
			Labels:     []string{"self-hosted", "linux"},
		}
		resp, err := transport.OnboardCIRepository(t.Context(), OnboardCIRepositoryRequestObject{
			Params: OnboardCIRepositoryParams{
				IfMatch:        `"rev-1"`,
				IdempotencyKey: "onboard-1",
			},
			Body: &body,
		})
		if err != nil {
			t.Fatalf("OnboardCIRepository: %v", err)
		}
		created, ok := resp.(OnboardCIRepository201JSONResponse)
		if !ok {
			t.Fatalf("unexpected response type %T", resp)
		}
		if created.Headers.ETag == nil || *created.Headers.ETag != `"rev-2"` {
			t.Fatalf("unexpected ETag header: %v", created.Headers.ETag)
		}
		if stub.lastOpts.IdempotencyKey != "onboard-1" || stub.lastOpts.Precondition.IfMatch == nil || *stub.lastOpts.Precondition.IfMatch != `"rev-1"` {
			t.Fatalf("unexpected mutate opts: %+v", stub.lastOpts)
		}
		if created.Body.Repository != "acme/service" || created.Body.ConfigRevision != 2 {
			t.Fatalf("unexpected created body: %+v", created.Body)
		}
	})

	t.Run("POST /v1/control/onboarding/ci-repository rejects nil body", func(t *testing.T) {
		_, err := transport.OnboardCIRepository(t.Context(), OnboardCIRepositoryRequestObject{
			Params: OnboardCIRepositoryParams{IfMatch: `"rev-1"`, IdempotencyKey: "onboard-nil"},
		})
		if err == nil {
			t.Fatal("expected error for nil body")
		}
	})

	t.Run("single JSON value guard rejects trailing payload", func(t *testing.T) {
		h := requireSingleJobAdmissionJSONBody(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusCreated)
		}))
		req := httptest.NewRequest(http.MethodPost, "/v1/control/onboarding/ci-repository", bytes.NewBufferString(`{"repository":"a/b","labels":["x"]}{"extra":1}`))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("got status %d, want 400", rec.Code)
		}
		var prob map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &prob); err != nil {
			t.Fatalf("decode problem: %v", err)
		}
	})
}

func TestOnboardingStatusConditionalTransport(t *testing.T) {
	t.Parallel()
	transport := NewCustomTransport(&customStubService{}, 50)

	t.Run("returns 304 Not Modified with ETag on matching If-None-Match", func(t *testing.T) {
		resp, err := transport.GetOnboardingStatus(t.Context(), GetOnboardingStatusRequestObject{
			Params: GetOnboardingStatusParams{IfNoneMatch: new(`"rev-1"`)},
		})
		if err != nil {
			t.Fatalf("GetOnboardingStatus 304: %v", err)
		}
		notMod, ok := resp.(GetOnboardingStatus304Response)
		if !ok {
			t.Fatalf("unexpected response type %T, want GetOnboardingStatus304Response", resp)
		}
		if notMod.Headers.ETag == nil || *notMod.Headers.ETag != `"rev-1"` {
			t.Fatalf("unexpected 304 ETag header: %v", notMod.Headers.ETag)
		}
		rec := httptest.NewRecorder()
		if err := notMod.VisitGetOnboardingStatusResponse(rec); err != nil {
			t.Fatalf("VisitGetOnboardingStatusResponse: %v", err)
		}
		if rec.Code != http.StatusNotModified || rec.Header().Get("ETag") != `"rev-1"` || rec.Body.Len() != 0 {
			t.Fatalf("unexpected 304 HTTP response: code=%d etag=%q body=%q", rec.Code, rec.Header().Get("ETag"), rec.Body.String())
		}
	})

	t.Run("returns 200 OK on mismatched If-None-Match", func(t *testing.T) {
		resp, err := transport.GetOnboardingStatus(t.Context(), GetOnboardingStatusRequestObject{
			Params: GetOnboardingStatusParams{IfNoneMatch: new(`"rev-0"`)},
		})
		if err != nil {
			t.Fatalf("GetOnboardingStatus stale ETag: %v", err)
		}
		okResp, ok := resp.(GetOnboardingStatus200JSONResponse)
		if !ok {
			t.Fatalf("unexpected response type %T, want GetOnboardingStatus200JSONResponse", resp)
		}
		if okResp.Headers.ETag == nil || *okResp.Headers.ETag != `"rev-1"` {
			t.Fatalf("unexpected ETag header: %v", okResp.Headers.ETag)
		}
	})
}
