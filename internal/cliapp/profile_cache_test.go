package cliapp

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestProfileListAndGetCommands(t *testing.T) {
	isolateEnv(t)
	var lastPath, lastQuery string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lastPath = r.URL.Path
		lastQuery = r.URL.RawQuery
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/control/profiles":
			if r.URL.Query().Get("cursor") == "empty" {
				_, _ = io.WriteString(w, `{"items":[]}`)
				return
			}
			_, _ = io.WriteString(w, `{"items":[{"id":"prf_01","revision":2,"cache_policy":"read_write","cache_store_id":"csh_01","timeout_sec":900,"service_templates":{"postgres":{"image":"postgres@sha256:0000000000000000000000000000000000000000000000000000000000000001","ports":[5432],"resources":{"cpu_millis":500,"memory_bytes":536870912}}}}],"next_cursor":"prf_01"}`)
		case "/v1/control/profiles/prf_01":
			_, _ = io.WriteString(w, `{"id":"prf_01","revision":2,"preferred_isolation_order":["oci","microvm"],"cache_policy":"read_write","cache_store_id":"csh_01","timeout_sec":900,"service_templates":{"postgres":{"image":"postgres@sha256:0000000000000000000000000000000000000000000000000000000000000001","ports":[5432],"resources":{"cpu_millis":500,"memory_bytes":536870912}}}}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	out, _, err := runCLI(t, []string{"profile", "list", "--endpoint", srv.URL, "--cursor", "prf_00"}, "")
	if err != nil {
		t.Fatalf("profile list: %v", err)
	}
	if lastPath != "/v1/control/profiles" || lastQuery != "cursor=prf_00" {
		t.Fatalf("unexpected request %s?%s", lastPath, lastQuery)
	}
	for _, want := range []string{"prf_01", "read_write", "csh_01", "postgres", "Next cursor: prf_01"} {
		if !strings.Contains(out, want) {
			t.Fatalf("profile list missing %q:\n%s", want, out)
		}
	}

	emptyOut, _, err := runCLI(t, []string{"profile", "list", "--endpoint", srv.URL, "--cursor", "empty"}, "")
	if err != nil || !strings.Contains(emptyOut, "(no profiles)") {
		t.Fatalf("profile list empty = (%q, %v)", emptyOut, err)
	}

	jsonOut, _, err := runCLI(t, []string{"profile", "list", "--endpoint", srv.URL, "--json"}, "")
	if err != nil || !strings.Contains(jsonOut, `"cache_store_id":"csh_01"`) {
		t.Fatalf("profile list --json = (%q, %v)", jsonOut, err)
	}

	getOut, _, err := runCLI(t, []string{"profile", "get", "prf_01", "--endpoint", srv.URL}, "")
	if err != nil {
		t.Fatalf("profile get: %v", err)
	}
	for _, want := range []string{"Profile: prf_01 (rev 2)", "Cache store: csh_01", "Isolation: oci,microvm", "postgres", "5432"} {
		if !strings.Contains(getOut, want) {
			t.Fatalf("profile get missing %q:\n%s", want, getOut)
		}
	}

	shorthandOut, _, err := runCLI(t, []string{"profile", "prf_01", "--endpoint", srv.URL, "--json"}, "")
	if err != nil || !strings.Contains(shorthandOut, `"id":"prf_01"`) {
		t.Fatalf("profile <id> --json = (%q, %v)", shorthandOut, err)
	}

	if helpOut, _, err := runCLI(t, []string{"profile", "--help"}, ""); err != nil || !strings.Contains(helpOut, "chef-cli profile list") {
		t.Fatalf("profile --help = (%q, %v)", helpOut, err)
	}
	if _, _, err := runCLI(t, []string{"profile"}, ""); err == nil {
		t.Fatal("expected error for bare profile command")
	}
}

func TestCacheStoreListAndGetCommands(t *testing.T) {
	isolateEnv(t)
	var lastPath, lastQuery string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lastPath = r.URL.Path
		lastQuery = r.URL.RawQuery
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/control/cache-stores":
			if r.URL.Query().Get("cursor") == "empty" {
				_, _ = io.WriteString(w, `{"items":[]}`)
				return
			}
			_, _ = io.WriteString(w, `{"items":[{"id":"csh_01","revision":3,"endpoint":"https://cas.example.com","bucket":"slo-cache","secret_ref":"sec_01","presign_ttl_sec":300,"part_size_bytes":16777216,"namespace_policy":{"trusted":"trusted/","untrusted":"pr/"}}],"next_cursor":"csh_01"}`)
		case "/v1/control/cache-stores/csh_01":
			_, _ = io.WriteString(w, `{"id":"csh_01","revision":3,"endpoint":"https://cas.example.com","bucket":"slo-cache","secret_ref":"sec_01","presign_ttl_sec":300,"part_size_bytes":16777216,"namespace_policy":{"trusted":"trusted/","untrusted":"pr/"}}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	out, _, err := runCLI(t, []string{"cache-store", "list", "--endpoint", srv.URL, "--cursor", "csh_00"}, "")
	if err != nil {
		t.Fatalf("cache-store list: %v", err)
	}
	if lastPath != "/v1/control/cache-stores" || lastQuery != "cursor=csh_00" {
		t.Fatalf("unexpected request %s?%s", lastPath, lastQuery)
	}
	for _, want := range []string{"csh_01", "https://cas.example.com", "slo-cache", "trusted/", "pr/", "Next cursor: csh_01"} {
		if !strings.Contains(out, want) {
			t.Fatalf("cache-store list missing %q:\n%s", want, out)
		}
	}

	emptyOut, _, err := runCLI(t, []string{"cache-store", "list", "--endpoint", srv.URL, "--cursor", "empty"}, "")
	if err != nil || !strings.Contains(emptyOut, "(no cache stores)") {
		t.Fatalf("cache-store list empty = (%q, %v)", emptyOut, err)
	}

	jsonOut, _, err := runCLI(t, []string{"cache-store", "list", "--endpoint", srv.URL, "--json"}, "")
	if err != nil || !strings.Contains(jsonOut, `"bucket":"slo-cache"`) {
		t.Fatalf("cache-store list --json = (%q, %v)", jsonOut, err)
	}

	getOut, _, err := runCLI(t, []string{"cache-store", "get", "csh_01", "--endpoint", srv.URL}, "")
	if err != nil {
		t.Fatalf("cache-store get: %v", err)
	}
	for _, want := range []string{"Cache store: csh_01 (rev 3)", "Bucket: slo-cache", "Secret ref: sec_01", "Part size: 16777216 bytes"} {
		if !strings.Contains(getOut, want) {
			t.Fatalf("cache-store get missing %q:\n%s", want, getOut)
		}
	}

	shorthandOut, _, err := runCLI(t, []string{"cache-store", "csh_01", "--endpoint", srv.URL, "--json"}, "")
	if err != nil || !strings.Contains(shorthandOut, `"id":"csh_01"`) {
		t.Fatalf("cache-store <id> --json = (%q, %v)", shorthandOut, err)
	}

	if helpOut, _, err := runCLI(t, []string{"cache-store", "--help"}, ""); err != nil || !strings.Contains(helpOut, "chef-cli cache-store list") {
		t.Fatalf("cache-store --help = (%q, %v)", helpOut, err)
	}
	if _, _, err := runCLI(t, []string{"cache-store"}, ""); err == nil {
		t.Fatal("expected error for bare cache-store command")
	}
}
