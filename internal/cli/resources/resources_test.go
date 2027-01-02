package resources

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
)

func testDeps(t *testing.T, handler func(path string) ([]byte, error)) Deps {
	t.Helper()
	return Deps{
		ControlEnvName: "CHEF_CONTROL_ENDPOINT",
		ResolveEndpoint: func(flagValue string) (string, error) {
			if flagValue != "" {
				return flagValue, nil
			}
			return "http://127.0.0.1:8080", nil
		},
		Read: func(_ context.Context, _ string, path string) ([]byte, error) {
			return handler(path)
		},
		ValidateID: func(raw, label string) (string, error) {
			if strings.TrimSpace(raw) == "" {
				return "", errors.New("empty " + label)
			}
			return raw, nil
		},
	}
}

func TestProfileListAndGetTableAndJSON(t *testing.T) {
	listBody := `{"items":[{"id":"prf_01","revision":2,"cache_policy":"read_write","cache_store_id":"csh_01","timeout_sec":900,"service_templates":{"postgres":{"image":"postgres@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef","ports":[5432],"resources":{"cpu_millis":500,"memory_bytes":536870912}}}}],"next_cursor":"prf_01"}`
	getBody := `{"id":"prf_01","revision":2,"cache_policy":"read_write","cache_store_id":"csh_01","timeout_sec":900,"preferred_isolation_order":["container"],"service_templates":{"postgres":{"image":"postgres@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef","ports":[5432],"resources":{"cpu_millis":500,"memory_bytes":536870912}}}}`

	var gotPaths []string
	cmd := ProfileCommand(testDeps(t, func(path string) ([]byte, error) {
		gotPaths = append(gotPaths, path)
		if strings.HasPrefix(path, "/v1/control/profiles/") {
			return []byte(getBody), nil
		}
		return []byte(listBody), nil
	}))

	var out, errBuf bytes.Buffer
	if err := cmd(context.Background(), []string{"list", "--cursor", "prf_00"}, nil, &out, &errBuf); err != nil {
		t.Fatalf("profile list: %v", err)
	}
	for _, want := range []string{"ID", "CACHE_STORE_ID", "SERVICE_TEMPLATES", "prf_01", "csh_01", "postgres", "next_cursor: prf_01"} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("profile list missing %q:\n%s", want, out.String())
		}
	}
	if gotPaths[0] != "/v1/control/profiles?cursor=prf_00" {
		t.Fatalf("list path = %q", gotPaths[0])
	}

	out.Reset()
	if err := cmd(context.Background(), []string{"get", "prf_01"}, nil, &out, &errBuf); err != nil {
		t.Fatalf("profile get: %v", err)
	}
	for _, want := range []string{"CACHE_STORE_ID", "csh_01", "SERVICE_TEMPLATES:", "postgres", "5432"} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("profile get missing %q:\n%s", want, out.String())
		}
	}

	out.Reset()
	if err := cmd(context.Background(), []string{"get", "prf_01", "--json"}, nil, &out, &errBuf); err != nil {
		t.Fatalf("profile get --json: %v", err)
	}
	if !strings.Contains(out.String(), `"cache_store_id":"csh_01"`) {
		t.Fatalf("profile get --json unexpected: %s", out.String())
	}
}

func TestCacheStoreListAndGetTableAndJSON(t *testing.T) {
	listBody := `{"items":[{"id":"csh_01","revision":1,"endpoint":"https://r2.example.com","bucket":"cas-prod","secret_ref":"sec_01","presign_ttl_sec":300,"part_size_bytes":8388608,"namespace_policy":{"trusted":"prod","untrusted":"pr"}}]}`
	getBody := `{"id":"csh_01","revision":1,"endpoint":"https://r2.example.com","bucket":"cas-prod","secret_ref":"sec_01","presign_ttl_sec":300,"part_size_bytes":8388608,"namespace_policy":{"trusted":"prod","untrusted":"pr"}}`

	cmd := CacheStoreCommand(testDeps(t, func(path string) ([]byte, error) {
		if strings.HasPrefix(path, "/v1/control/cache-stores/") {
			return []byte(getBody), nil
		}
		return []byte(listBody), nil
	}))

	var out, errBuf bytes.Buffer
	if err := cmd(context.Background(), []string{"list"}, nil, &out, &errBuf); err != nil {
		t.Fatalf("cache-store list: %v", err)
	}
	for _, want := range []string{"ID", "ENDPOINT", "BUCKET", "csh_01", "cas-prod", "trusted=prod,untrusted=pr"} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("cache-store list missing %q:\n%s", want, out.String())
		}
	}

	out.Reset()
	if err := cmd(context.Background(), []string{"get", "csh_01"}, nil, &out, &errBuf); err != nil {
		t.Fatalf("cache-store get: %v", err)
	}
	for _, want := range []string{"TRUSTED_NAMESPACE", "prod", "PART_SIZE_BYTES", "8388608"} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("cache-store get missing %q:\n%s", want, out.String())
		}
	}

	out.Reset()
	if err := cmd(context.Background(), []string{"list", "--json"}, nil, &out, &errBuf); err != nil {
		t.Fatalf("cache-store list --json: %v", err)
	}
	if !strings.Contains(out.String(), `"bucket":"cas-prod"`) {
		t.Fatalf("cache-store list --json unexpected: %s", out.String())
	}

	if err := cmd(context.Background(), nil, nil, &out, &errBuf); err == nil {
		t.Fatal("expected error for missing subcommand")
	}
}
