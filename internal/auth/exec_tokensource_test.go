package auth

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pkgauth "github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
)

func writeTestHelperScript(t *testing.T, body string) string {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("shell script helper test requires unix")
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "cred-helper")
	content := "#!/bin/sh\n" + body + "\n"
	if err := os.WriteFile(path, []byte(content), 0o700); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestExecTokenSourcePathValidation(t *testing.T) {
	dir := t.TempDir()
	nonExec := filepath.Join(dir, "not-exec")
	if err := os.WriteFile(nonExec, []byte("#!/bin/sh\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name string
		path string
		want string
	}{
		{name: "empty", path: "", want: "required"},
		{name: "nul byte", path: "/bin/sh\x00evil", want: "NUL"},
		{name: "relative", path: "./helper", want: "absolute"},
		{name: "bare command", path: "sh", want: "absolute"},
		{name: "shell command line", path: "/bin/sh -c echo", want: "not accessible"},
		{name: "directory", path: dir, want: "regular"},
		{name: "not executable", path: nonExec, want: "not executable"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := NewExecTokenSource(ExecTokenSourceConfig{Executable: tc.path})
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("NewExecTokenSource(%q) = %v; want error containing %q", tc.path, err, tc.want)
			}
		})
	}
}

func TestExecTokenSourceContractCachingAnd401Retry(t *testing.T) {
	var nowMu sync.Mutex
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time {
		nowMu.Lock()
		defer nowMu.Unlock()
		return now
	}

	counterFile := filepath.Join(t.TempDir(), "count")
	stdinCapture := filepath.Join(t.TempDir(), "stdin.json")
	helper := writeTestHelperScript(t, fmt.Sprintf(`
cat > %q
c=0
if [ -f %q ]; then c=$(cat %q); fi
c=$((c + 1))
echo "$c" > %q
printf '{"access_token":"exec-tok-%%d","expires_at":"2026-06-01T12:10:00Z","token_type":"Bearer"}\n' "$c"
`, stdinCapture, counterFile, counterFile, counterFile))

	ts, err := NewExecTokenSource(ExecTokenSourceConfig{
		Executable: helper,
		Resource:   "https://orchestra.chefgroep.online",
		Scope:      "control:read",
		Endpoint:   "https://ctrl.example.invalid",
		Clock:      clock,
	})
	if err != nil {
		t.Fatal(err)
	}

	tok1, err := ts.Token(context.Background())
	if err != nil {
		t.Fatalf("Token #1 failed: %v", err)
	}
	if tok1 != "exec-tok-1" {
		t.Fatalf("tok1 = %q; want exec-tok-1", tok1)
	}

	// Verify stdin JSON contract.
	rawStdin, err := os.ReadFile(stdinCapture)
	if err != nil {
		t.Fatal(err)
	}
	var req execHelperRequest
	if err := json.Unmarshal(rawStdin, &req); err != nil {
		t.Fatalf("stdin not valid JSON: %v (%s)", err, rawStdin)
	}
	if req.Version != 1 || req.Resource != "https://orchestra.chefgroep.online" || req.Scope != "control:read" || req.Endpoint != "https://ctrl.example.invalid" {
		t.Fatalf("unexpected helper request: %+v", req)
	}

	// Cached call should not re-invoke helper.
	tok2, err := ts.Token(context.Background())
	if err != nil || tok2 != "exec-tok-1" {
		t.Fatalf("cached Token = %q, %v; want exec-tok-1", tok2, err)
	}

	// 401 retry invalidates and invokes helper a second time.
	var apiCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := apiCalls.Add(1)
		if n == 1 {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if r.Header.Get("Authorization") != "Bearer exec-tok-2" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)

	res, used, err := pkgauth.DoWithAuthRetry(context.Background(), ts, func(tok string) (*http.Request, error) {
		r, reqErr := http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL, nil)
		if reqErr != nil {
			return nil, reqErr
		}
		r.Header.Set("Authorization", "Bearer "+tok)
		return r, nil
	}, srv.Client().Do)
	if err != nil {
		t.Fatalf("DoWithAuthRetry failed: %v", err)
	}
	_ = res.Body.Close()
	if res.StatusCode != http.StatusOK || used != "exec-tok-2" {
		t.Fatalf("status=%d used=%q; want 200, exec-tok-2", res.StatusCode, used)
	}

	// SecretRedactor must redact remembered tokens.
	redacted := pkgauth.RedactTokenSource(ts, "leaked exec-tok-1 and exec-tok-2", "")
	if strings.Contains(redacted, "exec-tok-1") || strings.Contains(redacted, "exec-tok-2") {
		t.Fatalf("tokens leaked after redaction: %q", redacted)
	}

	// Advance clock past refresh window; helper should be invoked again.
	nowMu.Lock()
	now = time.Date(2026, 6, 1, 12, 9, 45, 0, time.UTC)
	nowMu.Unlock()
	tok3, err := ts.Token(context.Background())
	if err != nil || tok3 != "exec-tok-3" {
		t.Fatalf("refreshed Token = %q, %v; want exec-tok-3", tok3, err)
	}
}

func TestExecTokenSourceTimeoutAndOutputCap(t *testing.T) {
	slowHelper := writeTestHelperScript(t, "sleep 5")
	tsSlow, err := NewExecTokenSource(ExecTokenSourceConfig{
		Executable: slowHelper,
		Timeout:    150 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tsSlow.Token(context.Background()); err == nil || !strings.Contains(err.Error(), "timed out") {
		t.Fatalf("slow helper err = %v; want timeout error", err)
	}

	bigHelper := writeTestHelperScript(t, "dd if=/dev/zero bs=1024 count=4 2>/dev/null | tr '\\0' 'A'")
	tsBig, err := NewExecTokenSource(ExecTokenSourceConfig{
		Executable:     bigHelper,
		MaxOutputBytes: 512,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tsBig.Token(context.Background()); err == nil || !strings.Contains(err.Error(), "byte limit") {
		t.Fatalf("oversized helper err = %v; want byte limit error", err)
	}
}

func TestExecTokenSourceInvalidResponsesAndStderrRedaction(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }

	cases := []struct {
		name   string
		script string
		want   string
	}{
		{name: "empty output", script: ":", want: "empty output"},
		{name: "malformed json", script: `printf '{bad'`, want: "malformed JSON"},
		{name: "unknown field", script: `printf '{"access_token":"t","expires_at":"2026-06-01T13:00:00Z","extra":1}'`, want: "malformed JSON"},
		{name: "trailing data", script: `printf '{"access_token":"t","expires_at":"2026-06-01T13:00:00Z"} {"a":1}'`, want: "trailing data"},
		{name: "missing access_token", script: `printf '{"expires_at":"2026-06-01T13:00:00Z"}'`, want: "missing access_token"},
		{name: "control char token", script: `printf '{"access_token":"bad\\ntok","expires_at":"2026-06-01T13:00:00Z"}'`, want: "control character"},
		{name: "wrong token_type", script: `printf '{"access_token":"t","expires_at":"2026-06-01T13:00:00Z","token_type":"Basic"}'`, want: "unsupported token_type"},
		{name: "missing expires_at", script: `printf '{"access_token":"t"}'`, want: "missing expires_at"},
		{name: "invalid expires_at", script: `printf '{"access_token":"t","expires_at":"not-a-date"}'`, want: "RFC3339"},
		{name: "expired token", script: `printf '{"access_token":"t","expires_at":"2026-06-01T11:59:59Z"}'`, want: "expired token"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			helper := writeTestHelperScript(t, tc.script)
			ts, err := NewExecTokenSource(ExecTokenSourceConfig{
				Executable: helper,
				Clock:      clock,
			})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := ts.Token(context.Background()); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Token() err = %v; want error containing %q", err, tc.want)
			}
		})
	}

	t.Run("redacts leaked token from stderr on failure", func(t *testing.T) {
		const secret = "super-secret-helper-token-xyz"
		helper := writeTestHelperScript(t, fmt.Sprintf(`
printf '{"access_token":"%s","expires_at":"2026-06-01T13:00:00Z"}\n'
printf 'boom with %s\n' >&2
exit 1
`, secret, secret))
		ts, err := NewExecTokenSource(ExecTokenSourceConfig{Executable: helper, Clock: clock})
		if err != nil {
			t.Fatal(err)
		}
		_, err = ts.Token(context.Background())
		if err == nil {
			t.Fatal("expected error from failing helper")
		}
		if strings.Contains(err.Error(), secret) {
			t.Fatalf("secret leaked in error: %v", err)
		}
		if !strings.Contains(err.Error(), "[redacted]") {
			t.Fatalf("expected [redacted] marker in error: %v", err)
		}
	})
}

func TestExecTokenSourceLRUSecretRetentionAndSinglePassRedact(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	counterFile := filepath.Join(t.TempDir(), "count")
	helper := writeTestHelperScript(t, fmt.Sprintf(`
c=0
if [ -f %q ]; then c=$(cat %q); fi
c=$((c + 1))
echo "$c" > %q
case "$c" in
  1) tok="exec-lru-1" ;;
  2) tok="exec-lru-2" ;;
  3) tok="exec-lru-3" ;;
  4) tok="exec-lru-4" ;;
  5) tok="exec-lru-1" ;;
  *) tok="exec-lru-5" ;;
esac
printf '{"access_token":"%%s","expires_at":"2026-06-01T13:00:00Z"}\n' "$tok"
`, counterFile, counterFile, counterFile))

	ts, err := NewExecTokenSource(ExecTokenSourceConfig{
		Executable: helper,
		Clock:      func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}

	wantSeq := []string{"exec-lru-1", "exec-lru-2", "exec-lru-3", "exec-lru-4", "exec-lru-1", "exec-lru-5"}
	for _, want := range wantSeq {
		tok, err := ts.Token(t.Context())
		if err != nil || tok != want {
			t.Fatalf("Token = (%q, %v); want %q", tok, err, want)
		}
		ts.Invalidate(tok)
	}

	// exec-lru-1 was re-observed before exec-lru-5, so exec-lru-2 is evicted
	// while exec-lru-1, exec-lru-3, exec-lru-4, and exec-lru-5 stay retained.
	got := pkgauth.RedactTokenSource(ts, "exec-lru-1 exec-lru-2 exec-lru-3 exec-lru-4 exec-lru-5 used-extra", "used-extra")
	want := "[redacted] exec-lru-2 [redacted] [redacted] [redacted] [redacted]"
	if got != want {
		t.Fatalf("LRU RedactTokenSource = %q; want %q", got, want)
	}

	// Single-pass guarantee: usedToken="redacted" must not re-scan "[redacted]"
	// produced for a remembered exec token.
	gotSingle := pkgauth.RedactTokenSource(ts, "tok=exec-lru-5", "redacted")
	if gotSingle != "tok=[redacted]" {
		t.Fatalf("single-pass ExecTokenSource RedactTokenSource = %q; want %q", gotSingle, "tok=[redacted]")
	}
}

func TestExecTokenSourceConcurrentInvalidate(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	helper := writeTestHelperScript(t, `printf '{"access_token":"exec-conc-tok","expires_at":"2026-06-01T13:00:00Z"}\n'`)

	ts, err := NewExecTokenSource(ExecTokenSourceConfig{
		Executable: helper,
		Clock:      func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 16)
	for range 8 {
		wg.Go(func() {
			for range 3 {
				tok, err := ts.Token(t.Context())
				if err != nil {
					errCh <- err
					return
				}
				ts.Invalidate(tok)
			}
		})
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent ExecTokenSource Token/Invalidate error: %v", err)
	}
}
