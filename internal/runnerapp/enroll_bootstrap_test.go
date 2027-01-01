package runnerapp

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
)

func TestEnrollAutoProbesHostCapacityWhenOmitted(t *testing.T) {
	isolateRunnerAuthEnv(t)
	var (
		mu       sync.Mutex
		lastBody map[string]any
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/node/enroll" {
			http.NotFound(w, r)
			return
		}
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		mu.Lock()
		lastBody = body
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"id":"reg_probe","schema_version":"1.0","revision":1,"status":"pending","resources":{"cpu_millis":1000,"memory_bytes":1024,"disk_bytes":2048},"capabilities":["linux"]}`))
	}))
	defer srv.Close()

	tokFile := writeTestTokenFile(t, "probe-jwt")
	code, _, errOut := runCLI(t,
		"--enroll",
		"--node-endpoints", srv.URL,
		"--token-file", tokFile,
		"--capabilities", "linux",
		"--request-timeout", "5s",
		"--node-max-response-bytes", "65536",
	)
	if code != 0 {
		t.Fatalf("code=%d stderr=%q", code, errOut)
	}

	mu.Lock()
	defer mu.Unlock()
	res, _ := lastBody["resources"].(map[string]any)
	cpu, _ := res["cpu_millis"].(float64)
	mem, _ := res["memory_bytes"].(float64)
	disk, _ := res["disk_bytes"].(float64)
	if cpu < 1 || mem < 1 || disk < 0 {
		t.Fatalf("expected auto-probed positive capacity, got cpu=%v mem=%v disk=%v (payload=%+v)", cpu, mem, disk, lastBody)
	}
}

func TestEnrollExplicitCapacityOverridesAutoProbe(t *testing.T) {
	isolateRunnerAuthEnv(t)
	var (
		mu       sync.Mutex
		lastBody map[string]any
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		mu.Lock()
		lastBody = body
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"id":"reg_ovr","schema_version":"1.0","revision":1,"status":"pending","resources":{"cpu_millis":3500,"memory_bytes":1024},"capabilities":["linux"]}`))
	}))
	defer srv.Close()

	tokFile := writeTestTokenFile(t, "ovr-jwt")
	code, _, errOut := runCLI(t,
		"--enroll",
		"--node-endpoints", srv.URL,
		"--token-file", tokFile,
		"--capabilities", "linux",
		"--cpu-millis", "3500",
		"--request-timeout", "5s",
		"--node-max-response-bytes", "65536",
	)
	if code != 0 {
		t.Fatalf("code=%d stderr=%q", code, errOut)
	}

	mu.Lock()
	defer mu.Unlock()
	res, _ := lastBody["resources"].(map[string]any)
	if res["cpu_millis"] != float64(3500) {
		t.Fatalf("cpu_millis = %v; want explicit 3500", res["cpu_millis"])
	}
	if mem, _ := res["memory_bytes"].(float64); mem < 1 {
		t.Fatalf("memory_bytes = %v; want auto-probed >= 1", mem)
	}
}

func TestEnrollWaitWriteEnvFileMode0640NoSecrets(t *testing.T) {
	isolateRunnerAuthEnv(t)
	dir := t.TempDir()
	clientKey := writeTestEd25519KeyPEM(t, dir, "client-assertion.pem")
	dpopKey := writeTestEd25519KeyPEM(t, dir, "dpop-signing.pem")

	oauthSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"access_token":"super-secret-oauth-access-token","token_type":"DPoP","expires_in":300}`))
	}))
	defer oauthSrv.Close()

	var polls atomic.Int32
	nodeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/node/enroll":
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"id":"reg_env","schema_version":"1.0","revision":1,"status":"pending","resources":{"cpu_millis":4000,"memory_bytes":8192},"capabilities":["linux"]}`))
		case r.Method == http.MethodGet && r.URL.Path == "/v1/node/enroll/reg_env/status":
			polls.Add(1)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"id":"reg_env","schema_version":"1.0","revision":2,"status":"approved","resources":{"cpu_millis":4000,"memory_bytes":8192},"capabilities":["linux"],"system_id":"sys_01JBOUNDENV000000000000000"}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer nodeSrv.Close()

	t.Setenv(auth.EnvAuthTokenURL, oauthSrv.URL+"/oauth/token")
	t.Setenv(auth.EnvAuthClientID, "chef-runner-host-1")
	t.Setenv(auth.EnvAuthMethod, "private_key_jwt")
	t.Setenv(auth.EnvAuthPrivateKeyFile, clientKey)
	t.Setenv(auth.EnvAuthDPoPKeyFile, dpopKey)
	t.Setenv(auth.EnvAuthToken, "raw-bearer-token-must-never-be-written")

	envOutPath := filepath.Join(dir, "chef-runner.env")
	code, _, errOut := runCLI(t,
		"--enroll",
		"--node-endpoints", nodeSrv.URL,
		"--capabilities", "linux",
		"--request-timeout", "5s",
		"--node-max-response-bytes", "65536",
		"--wait",
		"--poll-interval", "10ms",
		"--wait-timeout", "2s",
		"--write-env-file", envOutPath,
	)
	if code != 0 {
		t.Fatalf("code=%d stderr=%q", code, errOut)
	}

	info, err := os.Stat(envOutPath)
	if err != nil {
		t.Fatalf("stat env file: %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0o640 {
		t.Fatalf("env file mode = %04o; want 0640", perm)
	}

	raw, err := os.ReadFile(envOutPath)
	if err != nil {
		t.Fatalf("read env file: %v", err)
	}
	content := string(raw)
	for _, want := range []string{
		"CHEF_RUNNER_NODE_ENDPOINTS=" + nodeSrv.URL,
		"CHEF_RUNNER_SYSTEM_ID=sys_01JBOUNDENV000000000000000",
		"CHEF_RUNNER_CPU_MILLIS=",
		"CHEF_RUNNER_MEMORY_BYTES=",
		"CHEF_RUNNER_DISK_BYTES=",
		"CHEF_AUTH_TOKEN_URL=" + oauthSrv.URL + "/oauth/token",
		"CHEF_AUTH_CLIENT_ID=chef-runner-host-1",
		"CHEF_AUTH_PRIVATE_KEY_FILE=" + clientKey,
		"CHEF_AUTH_DPOP_KEY_FILE=" + dpopKey,
	} {
		if !strings.Contains(content, want) {
			t.Errorf("generated env file missing %q:\n%s", want, content)
		}
	}
	for _, forbidden := range []string{
		"PRIVATE KEY",
		"super-secret-oauth-access-token",
		"raw-client-secret-must-never-be-written",
		"raw-bearer-token-must-never-be-written",
		"CHEF_AUTH_CLIENT_SECRET=",
		"CHEF_AUTH_TOKEN=",
	} {
		if strings.Contains(content, forbidden) {
			t.Errorf("generated env file leaked forbidden secret %q:\n%s", forbidden, content)
		}
	}
}

func TestEnrollWriteEnvFileWithLegacyTokenFileAndFailClosed(t *testing.T) {
	isolateRunnerAuthEnv(t)
	dir := t.TempDir()
	tokFile := writeTestTokenFile(t, "legacy-secret-jwt-value")

	// 1. --write-env-file without --wait fails closed with code 2.
	envPath := filepath.Join(dir, "should-not-exist.env")
	code, _, errOut := runCLI(t,
		"--enroll",
		"--node-endpoints", "http://127.0.0.1:8080",
		"--token-file", tokFile,
		"--capabilities", "linux",
		"--request-timeout", "5s",
		"--node-max-response-bytes", "65536",
		"--write-env-file", envPath,
	)
	if code != 2 || !strings.Contains(errOut, "--write-env-file requires --wait") {
		t.Fatalf("code=%d stderr=%q; want 2 containing --write-env-file requires --wait", code, errOut)
	}
	if _, err := os.Stat(envPath); !os.IsNotExist(err) {
		t.Fatalf("env file should not be created when validation fails")
	}

	// 2. Approved with legacy --token-file writes CHEF_RUNNER_TOKEN_FILE path only.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"id":"reg_leg","schema_version":"1.0","revision":2,"status":"approved","resources":{"cpu_millis":2000,"memory_bytes":4096},"capabilities":["linux"],"system_id":"sys_legacy_01"}`))
	}))
	defer srv.Close()

	code, _, errOut = runCLI(t,
		"--enroll",
		"--node-endpoints", srv.URL,
		"--token-file", tokFile,
		"--capabilities", "linux",
		"--request-timeout", "5s",
		"--node-max-response-bytes", "65536",
		"--wait",
		"--poll-interval", "10ms",
		"--wait-timeout", "1s",
		"--write-env-file", envPath,
	)
	if code != 0 {
		t.Fatalf("code=%d stderr=%q", code, errOut)
	}
	raw, err := os.ReadFile(envPath)
	if err != nil {
		t.Fatalf("read env file: %v", err)
	}
	content := string(raw)
	if !strings.Contains(content, "CHEF_RUNNER_TOKEN_FILE="+tokFile) {
		t.Errorf("expected CHEF_RUNNER_TOKEN_FILE path in:\n%s", content)
	}
	if strings.Contains(content, "legacy-secret-jwt-value") {
		t.Errorf("leaked raw legacy JWT into env file:\n%s", content)
	}
}

func TestEnrollWriteEnvFilePreservesEnvOnlyAuthToken(t *testing.T) {
	isolateRunnerAuthEnv(t)
	dir := t.TempDir()
	t.Setenv(auth.EnvAuthToken, "env-only-enroll-token")

	var gotAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"id":"reg_envtok","schema_version":"1.0","revision":2,"status":"approved","resources":{"cpu_millis":2000,"memory_bytes":4096},"capabilities":["linux"],"system_id":"sys_envtok_01"}`))
	}))
	defer srv.Close()

	envPath := filepath.Join(dir, "chef-runner.env")
	code, out, errOut := runCLI(t,
		"--enroll",
		"--node-endpoints", srv.URL,
		"--capabilities", "linux",
		"--request-timeout", "5s",
		"--node-max-response-bytes", "65536",
		"--wait",
		"--poll-interval", "10ms",
		"--wait-timeout", "1s",
		"--write-env-file", envPath,
	)
	if code != 0 {
		t.Fatalf("code=%d stderr=%q", code, errOut)
	}
	if gotAuth != "Bearer env-only-enroll-token" {
		t.Fatalf("Authorization = %q; want Bearer env-only-enroll-token", gotAuth)
	}
	if strings.Contains(out, "env-only-enroll-token") || strings.Contains(errOut, "env-only-enroll-token") {
		t.Fatalf("token leaked to CLI output: stdout=%q stderr=%q", out, errOut)
	}

	raw, err := os.ReadFile(envPath)
	if err != nil {
		t.Fatalf("read env file: %v", err)
	}
	content := string(raw)
	if !strings.Contains(content, "CHEF_AUTH_TOKEN=env-only-enroll-token\n") {
		t.Fatalf("expected active CHEF_AUTH_TOKEN in generated env file:\n%s", content)
	}
}
