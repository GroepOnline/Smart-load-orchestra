package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestProtectedResourceMetadataMatchesControlPlaneContract(t *testing.T) {
	cfg, err := loadControlPlaneFile(filepath.Join("..", "..", "configs", "control-plane.json"))
	if err != nil {
		t.Fatalf("loadControlPlaneFile: %v", err)
	}
	t.Setenv("CHEF_BOOTSTRAP_OIDC_ISSUER", "https://auth.chefgroep.online/")
	t.Setenv("CHEF_AUTH_RESOURCE", "")

	meta := newProtectedResourceMetadata(cfg)
	if meta == nil {
		t.Fatal("expected non-nil protectedResourceMetadata")
	}
	if meta.Resource != "https://orchestra.chefgroep.online" {
		t.Fatalf("resource = %q, want https://orchestra.chefgroep.online", meta.Resource)
	}
	wantServers := []string{"https://auth.chefgroep.online"}
	if !reflect.DeepEqual(meta.AuthorizationServers, wantServers) {
		t.Fatalf("authorization_servers = %v, want %v", meta.AuthorizationServers, wantServers)
	}
	wantScopes := []string{
		"control:read",
		"control:write",
		"control:approve",
		"control:lease:deploy",
		"control:lease:worker",
	}
	if !reflect.DeepEqual(meta.ScopesSupported, wantScopes) {
		t.Fatalf("scopes_supported = %v, want %v", meta.ScopesSupported, wantScopes)
	}

	mux := http.NewServeMux()
	mountProtectedResourceMetadata(mux, meta)

	req := httptest.NewRequest(http.MethodGet, protectedResourceMetadataPath, nil)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET status = %d, want 200", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Fatalf("Content-Type = %q, want application/json", ct)
	}
	if rec.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("Cache-Control = %q, want no-store", rec.Header().Get("Cache-Control"))
	}
	var got protectedResourceMetadata
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("unmarshal body: %v", err)
	}
	if !reflect.DeepEqual(&got, meta) {
		t.Fatalf("decoded metadata = %+v, want %+v", &got, meta)
	}

	headRec := httptest.NewRecorder()
	mux.ServeHTTP(headRec, httptest.NewRequest(http.MethodHead, protectedResourceMetadataPath, nil))
	if headRec.Code != http.StatusOK || headRec.Body.Len() != 0 {
		t.Fatalf("HEAD status=%d bodyLen=%d, want 200 empty", headRec.Code, headRec.Body.Len())
	}

	optRec := httptest.NewRecorder()
	mux.ServeHTTP(optRec, httptest.NewRequest(http.MethodOptions, protectedResourceMetadataPath, nil))
	if optRec.Code != http.StatusNoContent {
		t.Fatalf("OPTIONS status = %d, want 204", optRec.Code)
	}

	queryRec := httptest.NewRecorder()
	mux.ServeHTTP(queryRec, httptest.NewRequest(http.MethodGet, protectedResourceMetadataPath+"?foo=bar", nil))
	if queryRec.Code != http.StatusBadRequest {
		t.Fatalf("query GET status = %d, want 400", queryRec.Code)
	}
}

func TestProtectedResourceMetadataDevOverrideAndServe(t *testing.T) {
	cfg, err := loadControlPlaneFile(filepath.Join("..", "..", "configs", "control-plane.json"))
	if err != nil {
		t.Fatalf("loadControlPlaneFile: %v", err)
	}
	t.Setenv("CHEF_BOOTSTRAP_OIDC_ISSUER", "https://auth-dev.chefgroep.online")
	t.Setenv("CHEF_AUTH_RESOURCE", "https://orchestra-dev.chefgroep.online/")

	meta := newProtectedResourceMetadata(cfg)
	if meta == nil {
		t.Fatal("expected non-nil dev protectedResourceMetadata")
	}
	if meta.Resource != "https://orchestra-dev.chefgroep.online" {
		t.Fatalf("dev resource = %q, want https://orchestra-dev.chefgroep.online", meta.Resource)
	}
	if !reflect.DeepEqual(meta.AuthorizationServers, []string{"https://auth-dev.chefgroep.online"}) {
		t.Fatalf("dev authorization_servers = %v", meta.AuthorizationServers)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		done <- serve(ctx, ln, serverConfig{
			planes:            []string{"control"},
			level:             slog.LevelError,
			contract:          validTestContract(),
			protectedResource: meta,
		})
	}()

	base := "http://" + ln.Addr().String()
	res := waitForHTTP(t, base+protectedResourceMetadataPath)
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("serve %s status = %d, want 200", protectedResourceMetadataPath, res.StatusCode)
	}
	var got protectedResourceMetadata
	if err := json.NewDecoder(res.Body).Decode(&got); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if got.Resource != "https://orchestra-dev.chefgroep.online" || len(got.ScopesSupported) != 5 {
		t.Fatalf("unexpected live metadata: %+v", got)
	}

	cancel()
	if err := <-done; err != nil {
		t.Fatalf("serve returned %v", err)
	}
}
