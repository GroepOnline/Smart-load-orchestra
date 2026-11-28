package main

import (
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
	for _, fragment := range []string{`"type":"about:blank"`, `"status":503`, `"plane":"node"`} {
		if !strings.Contains(string(body), fragment) {
			t.Fatalf("body = %s, missing %s", string(body), fragment)
		}
	}
}

func TestMountPlanesRejectsInvalidPlanes(t *testing.T) {
	mux := http.NewServeMux()
	if err := mountPlanes(mux, []string{"unknown"}, planeHandlers{}); err == nil {
		t.Fatal("invalid plane = nil error")
	}
}
