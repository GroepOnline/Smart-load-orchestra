package serverapp

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestMountPlanesIsolatesAudiences(t *testing.T) {
	mux := http.NewServeMux()
	control := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	if err := mountPlanes(mux, []string{"control"}, planeHandlers{control: control}); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		path string
		want int
	}{
		{"/v1/control/pools", http.StatusNoContent},
		{"/v1/control", http.StatusTemporaryRedirect},
		{"/v1/node/sys/systems", http.StatusNotFound},
		{"/v1/telemetry/events", http.StatusNotFound},
	} {
		res := httptest.NewRecorder()
		mux.ServeHTTP(res, httptest.NewRequest(http.MethodGet, tc.path, nil))
		if res.Code != tc.want {
			t.Errorf("%s = %d; want %d", tc.path, res.Code, tc.want)
		}
	}
}

func TestMountPlanesRegisteredHandlerSeesCanonicalPath(t *testing.T) {
	mux := http.NewServeMux()
	seen := make(chan string, 1)
	control := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen <- r.URL.Path
		w.WriteHeader(http.StatusNoContent)
	})
	if err := mountPlanes(mux, []string{"control"}, planeHandlers{control: control}); err != nil {
		t.Fatal(err)
	}
	res := httptest.NewRecorder()
	mux.ServeHTTP(res, httptest.NewRequest(http.MethodGet, "/v1/control/pools/pool-1", nil))
	if got := <-seen; got != "/v1/control/pools/pool-1" {
		t.Fatalf("handler path = %q", got)
	}
}

func TestMountPlanesUnavailableModuleFailsClosed(t *testing.T) {
	mux := http.NewServeMux()
	if err := mountPlanes(mux, []string{"node"}, planeHandlers{}); err != nil {
		t.Fatal(err)
	}
	res := httptest.NewRecorder()
	mux.ServeHTTP(res, httptest.NewRequest(http.MethodGet, "/v1/node/sys/systems", nil))
	if res.Code != http.StatusServiceUnavailable {
		t.Fatalf("unregistered node plane = %d; want 503", res.Code)
	}
	body, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	if ct := res.Header().Get("Content-Type"); ct != "application/problem+json" {
		t.Fatalf("content-type = %q", ct)
	}
	var obj map[string]any
	if err := json.Unmarshal(body, &obj); err != nil {
		t.Fatalf("unmarshal problem body %q: %v", string(body), err)
	}
	for k := range obj {
		switch k {
		case "type", "title", "status", "detail", "instance", "code":
		default:
			t.Fatalf("unexpected problem field %q (additionalProperties: false): %s", k, string(body))
		}
	}
	if _, hasPlane := obj["plane"]; hasPlane {
		t.Fatalf("body must not contain non-standard plane key: %s", string(body))
	}
	if obj["type"] != "about:blank" || obj["title"] != "Service Unavailable" || obj["status"] != float64(http.StatusServiceUnavailable) {
		t.Fatalf("unexpected problem envelope: %v", obj)
	}
	if obj["code"] != "ERR_SERVICE_UNAVAILABLE" {
		t.Fatalf("code = %v; want ERR_SERVICE_UNAVAILABLE", obj["code"])
	}
	if obj["instance"] != "/v1/node/sys/systems" {
		t.Fatalf("instance = %v; want /v1/node/sys/systems", obj["instance"])
	}
	if detail, _ := obj["detail"].(string); !strings.Contains(detail, "node") {
		t.Fatalf("detail = %q; want plane name included", detail)
	}
}

func TestMountPlanesRejectsInvalidPlanes(t *testing.T) {
	mux := http.NewServeMux()
	if err := mountPlanes(mux, []string{"unknown"}, planeHandlers{}); err == nil {
		t.Fatal("invalid plane = nil error")
	}
}
