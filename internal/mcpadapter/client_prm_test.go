package mcpadapter

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/authz"
)

func TestNewRemoteRequestFunc(t *testing.T) {
	controlSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "Bearer tok-1" {
			t.Errorf("Authorization = %q, want Bearer tok-1", got)
		}
		if got := r.Header.Get("Accept"); got != "application/json" {
			t.Errorf("Accept = %q, want application/json", got)
		}
		if got := r.Header.Get("X-Custom"); got != "val" {
			t.Errorf("X-Custom = %q, want val", got)
		}
		if r.Method == http.MethodPost {
			if got := r.Header.Get("Content-Type"); got != "application/json" {
				t.Errorf("Content-Type = %q, want application/json", got)
			}
			body, _ := io.ReadAll(r.Body)
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write(body)
			return
		}
		w.Header().Set("ETag", `"rev-1"`)
		_, _ = w.Write([]byte(`{"plane":"control"}`))
	}))
	defer controlSrv.Close()

	telemetrySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"plane":"telemetry"}`))
	}))
	defer telemetrySrv.Close()

	reqFn := NewRemoteRequestFunc(RemoteRequestConfig{
		Client:            controlSrv.Client(),
		TokenSource:       auth.NewStaticTokenSource("tok-1"),
		ControlEndpoint:   controlSrv.URL,
		TelemetryEndpoint: telemetrySrv.URL,
	})

	resp, err := reqFn(context.Background(), APIRequest{
		Plane:   PlaneControl,
		Method:  http.MethodGet,
		Path:    "/v1/control/whoami",
		Headers: http.Header{"X-Custom": []string{"val"}},
	})
	if err != nil {
		t.Fatalf("control GET: %v", err)
	}
	if resp.StatusCode != http.StatusOK || string(resp.Body) != `{"plane":"control"}` {
		t.Fatalf("unexpected control response: %d %s", resp.StatusCode, resp.Body)
	}
	if resp.Headers.Get("ETag") != `"rev-1"` {
		t.Fatalf("ETag = %q, want %q", resp.Headers.Get("ETag"), `"rev-1"`)
	}

	postResp, err := reqFn(context.Background(), APIRequest{
		Plane:   PlaneControl,
		Method:  http.MethodPost,
		Path:    "/v1/control/jobs",
		Headers: http.Header{"X-Custom": []string{"val"}},
		Body:    []byte(`{"id":"job-1"}`),
	})
	if err != nil {
		t.Fatalf("control POST: %v", err)
	}
	if postResp.StatusCode != http.StatusCreated || string(postResp.Body) != `{"id":"job-1"}` {
		t.Fatalf("unexpected POST response: %d %s", postResp.StatusCode, postResp.Body)
	}

	telResp, err := reqFn(context.Background(), APIRequest{
		Plane:  PlaneTelemetry,
		Method: http.MethodGet,
		Path:   "/v1/telemetry/overview",
	})
	if err != nil {
		t.Fatalf("telemetry GET: %v", err)
	}
	if string(telResp.Body) != `{"plane":"telemetry"}` {
		t.Fatalf("unexpected telemetry response: %s", telResp.Body)
	}

	errFn := NewRemoteRequestFunc(RemoteRequestConfig{
		Client:          controlSrv.Client(),
		TokenSource:     auth.NewStaticTokenSource("tok-1"),
		ControlEndpoint: "http://127.0.0.1:1",
		WrapTransportErr: func(method, _ string, _ error) error {
			return errors.New("wrapped-" + method)
		},
	})
	if _, err := errFn(context.Background(), APIRequest{Method: http.MethodGet, Path: "/v1/control/whoami"}); err == nil || !strings.Contains(err.Error(), "wrapped-GET") {
		t.Fatalf("expected wrapped transport error, got %v", err)
	}
}

func TestProtectedResourceMetadata(t *testing.T) {
	if got := MCPResourceURL(" https://orchestra.chefgroep.online/ "); got != "https://orchestra.chefgroep.online/mcp" {
		t.Fatalf("MCPResourceURL = %q", got)
	}
	if got := MCPResourceURL("https://orchestra.chefgroep.online/mcp"); got != "https://orchestra.chefgroep.online/mcp" {
		t.Fatalf("MCPResourceURL idempotent = %q", got)
	}
	if got := MCPResourceURL("   "); got != "" {
		t.Fatalf("MCPResourceURL empty = %q", got)
	}
	if got := MCPResourceMetadataURL("https://orchestra.chefgroep.online/api"); got != "https://orchestra.chefgroep.online/.well-known/oauth-protected-resource/mcp" {
		t.Fatalf("MCPResourceMetadataURL = %q", got)
	}
	if got := MCPResourceMetadataURL("://bad"); got != "" {
		t.Fatalf("MCPResourceMetadataURL invalid = %q", got)
	}

	scopes := authz.ScopePolicy{
		Read:        []string{"control:read", "control:read"},
		Write:       []string{"control:write"},
		Approve:     []string{"control:approve"},
		LeaseWrite:  []string{"control:lease:deploy"},
		WorkerLease: []string{"control:lease:worker"},
	}
	if NewProtectedResourceMetadata("", "https://auth.chefgroep.online", scopes) != nil {
		t.Fatal("expected nil for empty resource")
	}
	if NewProtectedResourceMetadata("https://orchestra.chefgroep.online", "", scopes) != nil {
		t.Fatal("expected nil for empty issuer")
	}
	if NewProtectedResourceMetadata("https://orchestra.chefgroep.online", "https://auth.chefgroep.online", authz.ScopePolicy{}) != nil {
		t.Fatal("expected nil for empty scopes")
	}

	h := NewProtectedResourceMetadata("https://orchestra.chefgroep.online/api/v1/", "https://auth.chefgroep.online", scopes)
	if h == nil {
		t.Fatal("expected non-nil PRM handler")
	}
	mux := http.NewServeMux()
	h.Mount(mux)

	for _, tc := range []struct {
		path         string
		wantResource string
	}{
		{ProtectedResourceMetadataPath, "https://orchestra.chefgroep.online/api/v1/"},
		{ProtectedResourceMetadataPath + "/api/v1", "https://orchestra.chefgroep.online/api/v1/"},
		{ProtectedResourceMetadataPath + "/api/v1/", "https://orchestra.chefgroep.online/api/v1/"},
		{ProtectedResourceMetadataMCPPath, "https://orchestra.chefgroep.online/api/v1/mcp"},
	} {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, tc.path, nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s status = %d, want 200", tc.path, rec.Code)
		}
		var doc ProtectedResourceMetadataDocument
		if err := json.Unmarshal(rec.Body.Bytes(), &doc); err != nil {
			t.Fatalf("unmarshal %s: %v", tc.path, err)
		}
		if doc.Resource != tc.wantResource {
			t.Errorf("GET %s resource = %q, want %q", tc.path, doc.Resource, tc.wantResource)
		}
		wantScopes := []string{"control:read", "control:write", "control:approve", "control:lease:deploy", "control:lease:worker"}
		if !reflect.DeepEqual(doc.ScopesSupported, wantScopes) {
			t.Errorf("scopes_supported = %v, want %v", doc.ScopesSupported, wantScopes)
		}
	}

	headRec := httptest.NewRecorder()
	h.ServeHTTP(headRec, httptest.NewRequest(http.MethodHead, ProtectedResourceMetadataPath, nil))
	if headRec.Code != http.StatusOK || headRec.Body.Len() != 0 {
		t.Fatalf("HEAD status=%d body=%d", headRec.Code, headRec.Body.Len())
	}

	optRec := httptest.NewRecorder()
	h.ServeHTTP(optRec, httptest.NewRequest(http.MethodOptions, ProtectedResourceMetadataMCPPath, nil))
	if optRec.Code != http.StatusNoContent {
		t.Fatalf("OPTIONS status=%d", optRec.Code)
	}

	queryRec := httptest.NewRecorder()
	h.ServeHTTP(queryRec, httptest.NewRequest(http.MethodGet, ProtectedResourceMetadataPath+"?a=1", nil))
	if queryRec.Code != http.StatusBadRequest {
		t.Fatalf("query status=%d", queryRec.Code)
	}

	postRec := httptest.NewRecorder()
	h.ServeHTTP(postRec, httptest.NewRequest(http.MethodPost, ProtectedResourceMetadataPath, nil))
	if postRec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST status=%d", postRec.Code)
	}
}

type failingTokenSource struct {
	err error
}

func (f failingTokenSource) Token(context.Context) (string, error) { return "", f.err }
func (f failingTokenSource) Invalidate(string) bool                { return false }

func TestRemoteRequestErrorClassificationAndRedaction(t *testing.T) {
	const rawSecret = "secret-bearer-token-98765"

	t.Run("missing telemetry endpoint returns telemetry_unavailable", func(t *testing.T) {
		reqFn := NewRemoteRequestFunc(RemoteRequestConfig{
			Client:          http.DefaultClient,
			ControlEndpoint: "http://127.0.0.1:8080",
		})
		_, err := reqFn(context.Background(), APIRequest{Plane: PlaneTelemetry, Method: http.MethodGet, Path: "/v1/telemetry/overview"})
		payload := classifyToolError(err)
		if payload["code"] != "telemetry_unavailable" || payload["retryable"] != false || payload["hint"] == "" {
			t.Fatalf("unexpected payload: %v", payload)
		}
	})

	t.Run("token source failure returns auth_error without leaking secrets", func(t *testing.T) {
		reqFn := NewRemoteRequestFunc(RemoteRequestConfig{
			Client:          http.DefaultClient,
			TokenSource:     failingTokenSource{err: errors.New("token exchange failed: Bearer " + rawSecret)},
			ControlEndpoint: "http://127.0.0.1:8080",
		})
		_, err := reqFn(context.Background(), APIRequest{Plane: PlaneControl, Method: http.MethodGet, Path: "/v1/control/whoami"})
		payload := classifyToolError(err)
		if payload["code"] != "auth_error" || payload["retryable"] != false || payload["hint"] == "" {
			t.Fatalf("unexpected payload: %v", payload)
		}
		if strings.Contains(payload["detail"].(string), rawSecret) {
			t.Fatalf("secret leaked in auth_error detail: %v", payload)
		}
	})

	t.Run("context deadline exceeded returns retryable timeout", func(t *testing.T) {
		ctx, cancel := context.WithCancelCause(context.Background())
		cancel(context.DeadlineExceeded)
		reqFn := NewRemoteRequestFunc(RemoteRequestConfig{
			Client:          http.DefaultClient,
			TokenSource:     failingTokenSource{err: context.DeadlineExceeded},
			ControlEndpoint: "http://127.0.0.1:8080",
		})
		_, err := reqFn(ctx, APIRequest{Plane: PlaneControl, Method: http.MethodGet, Path: "/v1/control/whoami"})
		payload := classifyToolError(err)
		if payload["code"] != "timeout" || payload["retryable"] != true || payload["hint"] == "" {
			t.Fatalf("unexpected payload: %v", payload)
		}
	})

	t.Run("unreachable endpoint returns retryable network_error without token leakage", func(t *testing.T) {
		reqFn := NewRemoteRequestFunc(RemoteRequestConfig{
			Client:          http.DefaultClient,
			TokenSource:     auth.NewStaticTokenSource(rawSecret),
			ControlEndpoint: "http://127.0.0.1:1",
		})
		_, err := reqFn(context.Background(), APIRequest{Plane: PlaneControl, Method: http.MethodGet, Path: "/v1/control/whoami"})
		payload := classifyToolError(err)
		if payload["code"] != "network_error" || payload["retryable"] != true || payload["hint"] == "" {
			t.Fatalf("unexpected payload: %v", payload)
		}
		if strings.Contains(payload["detail"].(string), rawSecret) {
			t.Fatalf("secret leaked in network_error detail: %v", payload)
		}
	})

	t.Run("oversize remote response returns response_too_large", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"data":"ok"}`))
		}))
		defer srv.Close()

		reqFn := NewRemoteRequestFunc(RemoteRequestConfig{
			Client:          srv.Client(),
			TokenSource:     auth.NewStaticTokenSource(rawSecret),
			ControlEndpoint: srv.URL,
			ReadBody: func(*http.Response) ([]byte, error) {
				return nil, ErrResponseTooLarge
			},
		})
		_, err := reqFn(context.Background(), APIRequest{Plane: PlaneControl, Method: http.MethodGet, Path: "/v1/control/whoami"})
		payload := classifyToolError(err)
		if payload["code"] != "response_too_large" || payload["retryable"] != false || payload["hint"] == "" {
			t.Fatalf("unexpected payload: %v", payload)
		}
	})
}
