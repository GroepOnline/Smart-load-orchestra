package release

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestCheckGHCRTags(t *testing.T) {
	t.Parallel()

	t.Run("both tags present returns 0", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("User-Agent") != sloToolUserAgent {
				t.Errorf("unexpected User-Agent: %q", r.Header.Get("User-Agent"))
			}
			switch r.URL.Path {
			case "/token":
				if !strings.HasPrefix(r.Header.Get("Authorization"), "Basic ") {
					t.Errorf("missing Basic auth on /token")
				}
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"token":"tok123"}`))
			case "/v2/groeponline/chef-relay/manifests/1.2.3",
				"/v2/groeponline/chef-relay/manifests/v1.2.3":
				if r.Method != http.MethodHead || r.Header.Get("Authorization") != "Bearer tok123" {
					w.WriteHeader(http.StatusUnauthorized)
					return
				}
				w.WriteHeader(http.StatusOK)
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer srv.Close()

		var stderr bytes.Buffer
		rc := CheckGHCRTags(context.Background(), GHCRConfig{
			Owner:        "groeponline",
			ImageVersion: "1.2.3",
			Actor:        "bot",
			Token:        "secret",
			BaseURL:      srv.URL,
			Client:       srv.Client(),
		}, &stderr)
		if rc != 0 {
			t.Fatalf("rc=%d, want 0 (stderr=%s)", rc, stderr.String())
		}
	})

	t.Run("missing tag returns 1", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/token" {
				_, _ = w.Write([]byte(`{"token":"tok"}`))
				return
			}
			if r.URL.Path == "/v2/groeponline/chef-relay/manifests/1.2.3" {
				w.WriteHeader(http.StatusOK)
				return
			}
			w.WriteHeader(http.StatusNotFound)
		}))
		defer srv.Close()

		var stderr bytes.Buffer
		rc := CheckGHCRTags(context.Background(), GHCRConfig{
			Owner:        "groeponline",
			ImageVersion: "1.2.3",
			BaseURL:      srv.URL,
			Client:       srv.Client(),
		}, &stderr)
		if rc != 1 || !strings.Contains(stderr.String(), "missing required OCI tag(s)") {
			t.Fatalf("rc=%d, want 1 (stderr=%s)", rc, stderr.String())
		}
	})

	t.Run("token failure or 500 returns 2", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
		}))
		defer srv.Close()

		var stderr bytes.Buffer
		rc := CheckGHCRTags(context.Background(), GHCRConfig{
			Owner:        "groeponline",
			ImageVersion: "1.2.3",
			BaseURL:      srv.URL,
			Client:       srv.Client(),
		}, &stderr)
		if rc != 2 {
			t.Fatalf("token 500 rc=%d, want 2", rc)
		}

		srv2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/token" {
				_, _ = w.Write([]byte(`{"token":"tok"}`))
				return
			}
			w.WriteHeader(http.StatusServiceUnavailable)
		}))
		defer srv2.Close()

		stderr.Reset()
		rc = CheckGHCRTags(context.Background(), GHCRConfig{
			Owner:        "groeponline",
			ImageVersion: "1.2.3",
			BaseURL:      srv2.URL,
			Client:       srv2.Client(),
		}, &stderr)
		if rc != 2 {
			t.Fatalf("manifest 503 rc=%d, want 2", rc)
		}
	})
}
