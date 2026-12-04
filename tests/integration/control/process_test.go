//go:build integration

package control

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	controlhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/control"
)

// startControl builds the real chef-server binary and runs it as a child
// process against the given Valkey endpoint and JWKS trust roots. The
// environment is scrubbed of inherited CHEF_/OTEL_ entries so no live
// credentials or operator configuration leak into the test process. It
// returns the base URL once the structured startup log reports the bound
// loopback address; there is no bind/free race because the kernel assigns
// the port while the process owns it.
func startControl(t *testing.T, valkeyAddr, issuer, jwksURL, introspectionURL string) string {
	t.Helper()
	return startControlPlanes(t, valkeyAddr, issuer, jwksURL, introspectionURL, "control")
}

func startControlPlanes(t *testing.T, valkeyAddr, issuer, jwksURL, introspectionURL, planes string) string {
	t.Helper()
	root, err := filepath.Abs("../../..")
	if err != nil {
		t.Fatal(err)
	}
	bin := filepath.Join(t.TempDir(), "chef-server")
	buildCtx, buildCancel := context.WithTimeout(t.Context(), 4*time.Minute)
	defer buildCancel()
	build := exec.CommandContext(buildCtx, "go", "build", "-o", bin, "./cmd/chef-server")
	build.Dir = root
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build chef-server: %v\n%s", err, out)
	}

	logFile, err := os.Create(filepath.Join(t.TempDir(), "chef-server.log"))
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), bin, "--planes="+planes, "--listen=127.0.0.1:0", "--log-level=info")
	cmd.Dir = root
	env := make([]string, 0)
	for _, entry := range os.Environ() {
		if strings.HasPrefix(entry, "CHEF_") || strings.HasPrefix(entry, "OTEL_") {
			continue
		}
		env = append(env, entry)
	}
	env = append(env,
		"CHEF_REDIS_ADDR="+valkeyAddr,
		"CHEF_REDIS_READINESS_TIMEOUT_MS=1500",
		"CHEF_BOOTSTRAP_OIDC_ISSUER="+issuer,
		"CHEF_BOOTSTRAP_OIDC_JWKS_URL="+jwksURL,
		"CHEF_AUTH_INTROSPECT_URL="+introspectionURL,
	)
	cmd.Env = env
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	// Ask for a graceful stop first: SIGTERM instead of the default Kill, and
	// never wait longer than WaitDelay for the process to exit after cancel.
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	cmd.WaitDelay = 3 * time.Second
	if err := cmd.Start(); err != nil {
		if closeErr := logFile.Close(); closeErr != nil {
			t.Error(closeErr)
		}
		t.Fatal(err)
	}
	// Exactly one consumer waits on the process; closing stopped is the single
	// synchronization point for both startup polling and cleanup.
	var waitErr error
	stopped := make(chan struct{})
	go func() {
		waitErr = cmd.Wait()
		close(stopped)
	}()
	t.Cleanup(func() {
		if t.Failed() {
			if data, err := os.ReadFile(logFile.Name()); err == nil {
				t.Logf("chef-server log:\n%s", data)
			}
		}
	})
	t.Cleanup(func() {
		select {
		case <-stopped:
		case <-time.After(10 * time.Second):
			t.Error("chef-server cleanup did not finish in time")
		}
		if err := logFile.Close(); err != nil {
			t.Errorf("close chef-server log: %v", err)
		}
	})
	return awaitControl(t, logFile.Name(), stopped, func() error { return waitErr })
}

// awaitControl polls the process log for the structured listening record,
// bounded to 15 seconds, exiting early when the process dies first.
func awaitControl(t *testing.T, logPath string, stopped <-chan struct{}, earlyExit func() error) string {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		select {
		case <-stopped:
			data, _ := os.ReadFile(logPath)
			t.Fatalf("chef-server exited during startup: %v\n%s", earlyExit(), data)
		default:
		}
		if time.Now().After(deadline) {
			data, _ := os.ReadFile(logPath)
			t.Fatalf("chef-server did not report listening within 15s\n%s", data)
		}
		if data, err := os.ReadFile(logPath); err == nil {
			if addr := listeningAddr(data); addr != "" {
				host, port, err := net.SplitHostPort(addr)
				if err != nil {
					t.Fatalf("listening addr %q: %v", addr, err)
				}
				if host != "127.0.0.1" || port == "0" || port == "" {
					t.Fatalf("listening addr %q is not a bound loopback endpoint", addr)
				}
				return "http://" + addr
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
}

// listeningAddr extracts the bound address from the one structured startup
// record, ignoring everything else the process logs.
func listeningAddr(log []byte) string {
	for _, line := range strings.Split(string(log), "\n") {
		var record struct {
			Msg  string `json:"msg"`
			Addr string `json:"addr"`
		}
		if json.Unmarshal([]byte(line), &record) != nil || record.Msg != "chef-server listening" {
			continue
		}
		return record.Addr
	}
	return ""
}

// TestControlProcessLocalJWKS is the first A2.5 process slice: a real
// chef-server child process authenticates control-plane reads through the
// local JWKS branch against a real Valkey. It deliberately covers only
// startup, readiness, capabilities, identity and the 401 boundary — auth
// algorithms beyond EdDSA, introspection, idempotency and writes are not
// claimed here.
func TestControlProcessLocalJWKS(t *testing.T) {
	valkeyAddr := startValkey(t)
	jwks, key, correctUA := startJWKS(t)
	base := startControl(t, valkeyAddr, jwks.URL, jwks.URL+"/jwks.json", "")
	token := controlToken(t, key, jwks.URL, "control:read")

	status, _, _, _ := httpGet(t, base+"/readyz", "")
	if status != http.StatusOK {
		t.Fatalf("GET /readyz status = %d, want 200 with a reachable Valkey", status)
	}

	status, body, _, _ := httpGet(t, base+"/v1/control/meta/capabilities", token)
	if status != http.StatusOK {
		t.Fatalf("GET capabilities status = %d, want 200", status)
	}
	var caps controlhttp.Capabilities
	if err := json.Unmarshal(body, &caps); err != nil {
		t.Fatalf("decode capabilities: %v", err)
	}
	if caps.SchemaCount != 20 {
		t.Fatalf("schema_count = %d, want 20", caps.SchemaCount)
	}
	if len(caps.Planes) != 1 || caps.Planes[0] != "control" {
		t.Fatalf("planes = %v, want exactly [control]", caps.Planes)
	}

	status, body, _, _ = httpGet(t, base+"/v1/control/whoami", token)
	if status != http.StatusOK {
		t.Fatalf("GET whoami status = %d, want 200", status)
	}
	var identity controlhttp.Identity
	if err := json.Unmarshal(body, &identity); err != nil {
		t.Fatalf("decode whoami: %v", err)
	}
	if identity.Subject != "a25-operator" {
		t.Fatalf("subject = %q, want a25-operator", identity.Subject)
	}
	if len(identity.Scopes) != 1 || identity.Scopes[0] != "control:read" {
		t.Fatalf("scopes = %v, want exactly [control:read]", identity.Scopes)
	}

	if !correctUA.Load() {
		t.Fatal("JWKS fetch did not use the required chefgroep-exec-server/ User-Agent")
	}

	wrongIssuerToken := controlToken(t, key, "https://wrong-issuer.example.test", "control:read")
	for _, tc := range []struct {
		name   string
		bearer string
	}{
		{name: "missing token"},
		{name: "wrong issuer", bearer: wrongIssuerToken},
	} {
		t.Run(tc.name, func(t *testing.T) {
			status, body, mediaType, challenge := httpGet(t, base+"/v1/control/whoami", tc.bearer)
			if status != http.StatusUnauthorized {
				t.Fatalf("status = %d, want 401", status)
			}
			if mediaType != "application/problem+json" {
				t.Fatalf("media type = %q, want application/problem+json", mediaType)
			}
			var problem controlhttp.Problem
			if err := json.Unmarshal(body, &problem); err != nil {
				t.Fatalf("decode problem: %v", err)
			}
			if problem.Status != 401 || problem.Type != "about:blank" || problem.Title != "Unauthorized" {
				t.Fatalf("problem = %+v, want status 401 type about:blank title Unauthorized", problem)
			}
			if !strings.HasPrefix(challenge, "Bearer") {
				t.Fatalf("WWW-Authenticate = %q, want Bearer challenge", challenge)
			}
		})
	}
}
