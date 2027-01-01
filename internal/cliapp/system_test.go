package cliapp

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
)

func TestSystemListAndInspectFallback(t *testing.T) {
	isolateEnv(t)
	type captured struct {
		method string
		path   string
		query  string
		ua     string
	}
	var (
		mu  sync.Mutex
		got captured
	)
	lastReq := func() captured {
		mu.Lock()
		defer mu.Unlock()
		return got
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		got = captured{
			method: r.Method,
			path:   r.URL.Path,
			query:  r.URL.RawQuery,
			ua:     r.Header.Get("User-Agent"),
		}
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/v1/control/systems" {
			_, _ = io.WriteString(w, `{"items":[{"id":"sys_01"}],"next_cursor":"cur_2"}`)
			return
		}
		_, _ = io.WriteString(w, `{"id":"`+strings.TrimPrefix(r.URL.Path, "/v1/control/systems/")+`"}`)
	}))
	defer server.Close()

	// system list without cursor
	out, _, err := runCLI(t, []string{"system", "list", "--endpoint", server.URL}, "")
	if err != nil {
		t.Fatalf("system list: %v", err)
	}
	if !strings.Contains(out, `"sys_01"`) {
		t.Fatalf("system list output = %q", out)
	}
	req := lastReq()
	if req.method != http.MethodGet || req.path != "/v1/control/systems" || req.query != "" {
		t.Fatalf("unexpected list request: %+v", req)
	}
	if !strings.HasPrefix(req.ua, "chefgroep-exec-cli/") {
		t.Fatalf("User-Agent = %q; want chefgroep-exec-cli/*", req.ua)
	}

	// system list with --cursor and leading --endpoint
	out, _, err = runCLI(t, []string{"system", "--endpoint", server.URL, "list", "--cursor", "cur+2/next"}, "")
	if err != nil {
		t.Fatalf("system list with cursor: %v", err)
	}
	if !strings.Contains(out, `"next_cursor":"cur_2"`) {
		t.Fatalf("system list cursor output = %q", out)
	}
	req = lastReq()
	if req.method != http.MethodGet || req.path != "/v1/control/systems" || req.query != "cursor=cur%2B2%2Fnext" {
		t.Fatalf("unexpected cursor list request: %+v", req)
	}

	// system <id> fallback preserved
	out, _, err = runCLI(t, []string{"system", "sys_01", "--endpoint", server.URL}, "")
	if err != nil {
		t.Fatalf("system inspect fallback: %v", err)
	}
	if !strings.Contains(out, `"id":"sys_01"`) {
		t.Fatalf("system inspect output = %q", out)
	}
	req = lastReq()
	if req.method != http.MethodGet || req.path != "/v1/control/systems/sys_01" {
		t.Fatalf("unexpected inspect request: %+v", req)
	}

	// "--" allows inspecting a system whose ID matches a subcommand name.
	out, _, err = runCLI(t, []string{"system", "--endpoint", server.URL, "--", "drain"}, "")
	if err != nil {
		t.Fatalf("system -- drain: %v", err)
	}
	if !strings.Contains(out, `"id":"drain"`) {
		t.Fatalf("system -- drain output = %q", out)
	}
	req = lastReq()
	if req.method != http.MethodGet || req.path != "/v1/control/systems/drain" {
		t.Fatalf("unexpected -- drain request: %+v", req)
	}
}

func TestSystemLifecycleActions(t *testing.T) {
	isolateEnv(t)
	type captured struct {
		method  string
		path    string
		key     string
		ifMatch string
		ua      string
	}
	var (
		mu  sync.Mutex
		got captured
	)
	lastReq := func() captured {
		mu.Lock()
		defer mu.Unlock()
		return got
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		got = captured{
			method:  r.Method,
			path:    r.URL.Path,
			key:     r.Header.Get("Idempotency-Key"),
			ifMatch: r.Header.Get("If-Match"),
			ua:      r.Header.Get("User-Agent"),
		}
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_, _ = io.WriteString(w, `{"id":"sys_01","state":"accepted"}`)
	}))
	defer server.Close()

	// All four non-precondition actions with auto-generated Idempotency-Key.
	for _, action := range []string{"pause", "resume", "drain", "test"} {
		out, _, err := runCLI(t, []string{"system", action, "sys_01", "--endpoint", server.URL}, "")
		if err != nil {
			t.Fatalf("system %s: %v", action, err)
		}
		if !strings.Contains(out, `"state":"accepted"`) {
			t.Fatalf("system %s output = %q", action, out)
		}
		req := lastReq()
		wantPath := "/v1/control/systems/sys_01/" + action
		if req.method != http.MethodPost || req.path != wantPath {
			t.Fatalf("system %s request = %s %s; want POST %s", action, req.method, req.path, wantPath)
		}
		if !strings.HasPrefix(req.key, "cli-"+action+"-") {
			t.Fatalf("system %s Idempotency-Key = %q; want cli-%s-*", action, req.key, action)
		}
		if req.ifMatch != "" {
			t.Fatalf("system %s If-Match = %q; want empty", action, req.ifMatch)
		}
		if !strings.HasPrefix(req.ua, "chefgroep-exec-cli/") {
			t.Fatalf("User-Agent = %q; want chefgroep-exec-cli/*", req.ua)
		}
	}

	// Explicit Idempotency-Key and leading flags before action.
	if _, _, err := runCLI(t, []string{
		"system", "--endpoint", server.URL, "--idempotency-key", "pause-k1", "pause", "sys_01",
	}, ""); err != nil {
		t.Fatalf("system pause with leading flags: %v", err)
	}
	req := lastReq()
	if req.method != http.MethodPost || req.path != "/v1/control/systems/sys_01/pause" || req.key != "pause-k1" {
		t.Fatalf("leading-flag pause request = %+v", req)
	}

	// approve and reject require --if-match and normalize it to "rev-<n>".
	for _, tc := range []struct {
		action  string
		ifMatch string
		want    string
	}{
		{"approve", "rev-3", `"rev-3"`},
		{"approve", "4", `"rev-4"`},
		{"reject", `"rev-5"`, `"rev-5"`},
	} {
		if _, _, err := runCLI(t, []string{
			"system", "--endpoint=" + server.URL, "--if-match", tc.ifMatch, tc.action, "sys_01",
		}, ""); err != nil {
			t.Fatalf("system %s --if-match %s: %v", tc.action, tc.ifMatch, err)
		}
		req := lastReq()
		wantPath := "/v1/control/systems/sys_01/" + tc.action
		if req.method != http.MethodPost || req.path != wantPath || req.ifMatch != tc.want {
			t.Fatalf("system %s request = %+v; want path %s If-Match %s", tc.action, req, wantPath, tc.want)
		}
		if !strings.HasPrefix(req.key, "cli-"+tc.action+"-") {
			t.Fatalf("system %s Idempotency-Key = %q; want cli-%s-*", tc.action, req.key, tc.action)
		}
	}
}

func TestSystemValidationAndErrors(t *testing.T) {
	isolateEnv(t)
	t.Setenv(envAuthToken, "super-secret-bearer")
	noRequestServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("unexpected HTTP request during CLI validation: %s %s", r.Method, r.URL.Path)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer noRequestServer.Close()

	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"system", "list", "extra", "--endpoint", noRequestServer.URL}, "unexpected arguments"},
		{[]string{"system", "pause", "--endpoint", noRequestServer.URL}, "system pause requires exactly one system id"},
		{[]string{"system", "resume", "sys_01", "extra", "--endpoint", noRequestServer.URL}, "system resume requires exactly one system id"},
		{[]string{"system", "pause", "../policy", "--endpoint", noRequestServer.URL}, "invalid system id"},
		{[]string{"system", "drain", "sys/01", "--endpoint", noRequestServer.URL}, "invalid system id"},
		{[]string{"system", "test", "sys_01", "--idempotency-key", "", "--endpoint", noRequestServer.URL}, "invalid --idempotency-key"},
		{[]string{"system", "test", "sys_01", "--idempotency-key", "bad\nkey", "--endpoint", noRequestServer.URL}, "invalid --idempotency-key"},
		{[]string{"system", "approve", "sys_01", "--endpoint", noRequestServer.URL}, "system approve requires --if-match"},
		{[]string{"system", "reject", "sys_01", "--endpoint", noRequestServer.URL}, "system reject requires --if-match"},
		{[]string{"system", "approve", "sys_01", "--if-match", "bogus", "--endpoint", noRequestServer.URL}, "invalid --if-match"},
		{[]string{"system", "reject", "sys_01", "--if-match", "   ", "--endpoint", noRequestServer.URL}, "system reject requires --if-match"},
		{[]string{"system", "pause", "sys_01", "--if-match", "rev-1", "--endpoint", noRequestServer.URL}, "unknown flag: --if-match"},
		{[]string{"system", "resume", "sys_01", "--if-match", "rev-1", "--endpoint", noRequestServer.URL}, "unknown flag: --if-match"},
		{[]string{"system", "drain", "sys_01", "--if-match", "rev-1", "--endpoint", noRequestServer.URL}, "unknown flag: --if-match"},
		{[]string{"system", "test", "sys_01", "--if-match", "rev-1", "--endpoint", noRequestServer.URL}, "unknown flag: --if-match"},
		{[]string{"system", "--if-match", "rev-1", "pause", "sys_01", "--endpoint", noRequestServer.URL}, "unknown flag: --if-match"},
	} {
		_, _, err := runCLI(t, tc.args, "")
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%v err = %v; want error containing %q", tc.args, err, tc.want)
		}
	}

	// Command-level help prints complete subcommand usage to stdout without making requests.
	for _, args := range [][]string{
		{"system", "help"},
		{"system", "-h"},
		{"system", "--help"},
		{"system", "--endpoint", noRequestServer.URL, "--help"},
		{"system", "--endpoint=" + noRequestServer.URL, "-h"},
		{"system", "--endpoint", noRequestServer.URL, "help"},
	} {
		out, errOut, err := runCLI(t, args, "")
		if err != nil {
			t.Errorf("%v = %v; want nil", args, err)
			continue
		}
		if errOut != "" {
			t.Errorf("%v stderr = %q; want empty", args, errOut)
		}
		for _, want := range []string{
			"chef-cli system <systemId>",
			"chef-cli system list",
			"chef-cli system pause",
			"chef-cli system resume",
			"chef-cli system drain",
			"chef-cli system test",
			"chef-cli system approve",
			"chef-cli system reject",
		} {
			if !strings.Contains(out, want) {
				t.Errorf("%v stdout missing %q:\n%s", args, want, out)
			}
		}
	}

	// Empty arguments print usage to stderr and return an error.
	if out, errOut, err := runCLI(t, []string{"system"}, ""); err == nil || out != "" || !strings.Contains(errOut, "chef-cli system list") {
		t.Fatalf("system (no args) = out:%q stderr:%q err:%v; want usage on stderr and error", out, errOut, err)
	}

	// Subcommand-level help flags exit cleanly without making requests.
	for _, args := range [][]string{
		{"system", "list", "--help"},
		{"system", "list", "-h"},
		{"system", "pause", "-h"},
		{"system", "approve", "-h"},
	} {
		if _, _, err := runCLI(t, args, ""); err != nil {
			t.Errorf("%v = %v; want nil", args, err)
		}
	}

	// Transport failures with auto-generated keys surface the generated key for safe replay.
	closed := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	closedURL := closed.URL
	closed.Close()
	if _, _, err := runCLI(t, []string{"system", "drain", "sys_01", "--endpoint", closedURL}, ""); err == nil || !strings.Contains(err.Error(), "--idempotency-key cli-drain-") {
		t.Fatalf("transport error = %v; want generated --idempotency-key hint", err)
	}
	if _, _, err := runCLI(t, []string{"system", "drain", "sys_01", "--idempotency-key", "explicit-k1", "--endpoint", closedURL}, ""); err == nil ||
		strings.Contains(err.Error(), "--idempotency-key cli-drain-") ||
		strings.Contains(err.Error(), "retry safely") {
		t.Fatalf("explicit-key transport error = %v; want error without generated key hint", err)
	}

	// Non-2xx HTTP error redacts bearer token.
	errServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusPreconditionFailed)
		_, _ = io.WriteString(w, `{"title":"Precondition Failed","detail":"stale rev super-secret-bearer"}`)
	}))
	defer errServer.Close()
	_, _, err := runCLI(t, []string{"system", "approve", "sys_01", "--if-match", "rev-1", "--endpoint", errServer.URL}, "")
	if err == nil || !strings.Contains(err.Error(), "412") {
		t.Fatalf("system approve 412 err = %v; want 412 error", err)
	}
	if strings.Contains(err.Error(), "super-secret-bearer") || !strings.Contains(err.Error(), "[REDACTED]") {
		t.Fatalf("system approve error did not redact bearer token: %v", err)
	}
}

type failingWriter struct {
	err error
}

func (f failingWriter) Write([]byte) (int, error) {
	return 0, f.err
}

func TestSystemActionReplayHintsOnServerAndWriteErrors(t *testing.T) {
	isolateEnv(t)

	// 500 after a committed mutation must still surface the generated Idempotency-Key.
	var (
		mu      sync.Mutex
		lastKey string
	)
	getLastKey := func() string {
		mu.Lock()
		defer mu.Unlock()
		return lastKey
	}
	err500Server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		lastKey = r.Header.Get("Idempotency-Key")
		mu.Unlock()
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = io.WriteString(w, `{"title":"Internal Server Error","detail":"committed mutation failed before response"}`)
	}))
	defer err500Server.Close()

	_, _, err := runCLI(t, []string{"system", "pause", "sys_01", "--endpoint", err500Server.URL}, "")
	wantHint := "retry safely with --idempotency-key " + getLastKey()
	if err == nil || !strings.Contains(err.Error(), "500") || !strings.Contains(err.Error(), wantHint) {
		t.Fatalf("500-after-commit error = %v; want 500 with %q", err, wantHint)
	}
	_, _, err = runCLI(t, []string{"system", "pause", "sys_01", "--idempotency-key", "pause-err-k1", "--endpoint", err500Server.URL}, "")
	if err == nil || !strings.Contains(err.Error(), "500") ||
		strings.Contains(err.Error(), "--idempotency-key cli-pause-") ||
		strings.Contains(err.Error(), "retry safely") {
		t.Fatalf("explicit-key 500 error = %v; want 500 without generated key hint", err)
	}

	// Failing stdout write on an accepted action must surface the generated Idempotency-Key.
	okServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		lastKey = r.Header.Get("Idempotency-Key")
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_, _ = io.WriteString(w, `{"id":"sys_01","state":"accepted"}`)
	}))
	defer okServer.Close()

	errStdoutWrite := errors.New("stdout broken pipe")
	var stderr bytes.Buffer
	err = run(
		[]string{"system", "drain", "sys_01", "--endpoint", okServer.URL},
		strings.NewReader(""),
		failingWriter{err: errStdoutWrite},
		&stderr,
	)
	wantHint = "retry safely with --idempotency-key " + getLastKey()
	if !errors.Is(err, errStdoutWrite) || !strings.Contains(err.Error(), wantHint) {
		t.Fatalf("stdout write error = %v; want wrapped %v with %q", err, errStdoutWrite, wantHint)
	}

	stderr.Reset()
	err = run(
		[]string{"system", "drain", "sys_01", "--idempotency-key", "explicit-write-k1", "--endpoint", okServer.URL},
		strings.NewReader(""),
		failingWriter{err: errStdoutWrite},
		&stderr,
	)
	if !errors.Is(err, errStdoutWrite) ||
		strings.Contains(err.Error(), "--idempotency-key cli-drain-") ||
		strings.Contains(err.Error(), "retry safely") {
		t.Fatalf("explicit-key stdout write error = %v; want wrapped %v without generated key hint", err, errStdoutWrite)
	}

	// Non-HTTP read errors (e.g. oversized 2xx response body) must also preserve the generated key hint.
	oversizedErr := errors.New("response body exceeds 1048576 bytes")
	wrapped := withGeneratedKeyHint(oversizedErr, "cli-drain-oversized", true, false)
	if !errors.Is(wrapped, oversizedErr) || !strings.Contains(wrapped.Error(), "retry safely with --idempotency-key cli-drain-oversized") {
		t.Fatalf("oversized response error = %v; want generated key hint", wrapped)
	}
	if dryWrapped := withGeneratedKeyHint(oversizedErr, "cli-drain-oversized", true, true); strings.Contains(dryWrapped.Error(), "retry safely") {
		t.Fatalf("dry-run oversized response unexpectedly included hint: %v", dryWrapped)
	}
}

func TestSystemActionReplayHintsStatusFiltering(t *testing.T) {
	isolateEnv(t)
	var (
		mu         sync.Mutex
		statusCode int
		lastKey    string
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		code := statusCode
		lastKey = r.Header.Get("Idempotency-Key")
		mu.Unlock()
		w.WriteHeader(code)
		_, _ = io.WriteString(w, `{"title":"Error","detail":"status test"}`)
	}))
	defer server.Close()

	// Non-retryable 4xx and permanent 501/505 responses must not include a generated --idempotency-key hint.
	for _, code := range []int{
		http.StatusBadRequest,
		http.StatusForbidden,
		http.StatusNotFound,
		http.StatusConflict,
		http.StatusPreconditionFailed,
		http.StatusUnprocessableEntity,
		http.StatusPreconditionRequired,
		http.StatusNotImplemented,
		http.StatusHTTPVersionNotSupported,
	} {
		mu.Lock()
		statusCode = code
		mu.Unlock()
		_, _, err := runCLI(t, []string{"system", "approve", "sys_01", "--if-match", "rev-1", "--endpoint", server.URL}, "")
		if err == nil || !strings.Contains(err.Error(), strconv.Itoa(code)) {
			t.Fatalf("status %d err = %v; want error containing %d", code, err, code)
		}
		if strings.Contains(err.Error(), "retry safely") || strings.Contains(err.Error(), "--idempotency-key") {
			t.Errorf("status %d unexpectedly included retry hint: %v", code, err)
		}
	}

	// Retryable 408 and 429 responses preserve the generated --idempotency-key hint.
	for _, code := range []int{http.StatusRequestTimeout, http.StatusTooManyRequests} {
		mu.Lock()
		statusCode = code
		mu.Unlock()
		_, _, err := runCLI(t, []string{"system", "pause", "sys_01", "--endpoint", server.URL}, "")
		mu.Lock()
		wantHint := "retry safely with --idempotency-key " + lastKey
		mu.Unlock()
		if err == nil || !strings.Contains(err.Error(), wantHint) {
			t.Errorf("status %d err = %v; want hint %q", code, err, wantHint)
		}
	}
}
