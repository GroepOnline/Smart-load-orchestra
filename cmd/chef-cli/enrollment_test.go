package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

func TestEnrollmentListAndInspectFallback(t *testing.T) {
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
		if r.URL.Path == "/v1/control/registrations" {
			_, _ = io.WriteString(w, `{"items":[{"id":"reg_01","status":"pending"}],"next_cursor":"reg_01"}`)
			return
		}
		_, _ = io.WriteString(w, `{"path":"`+r.URL.Path+`"}`)
	}))
	defer server.Close()

	// enrollment list without filters
	out, _, err := runCLI(t, []string{"enrollment", "list", "--endpoint", server.URL}, "")
	if err != nil {
		t.Fatalf("enrollment list: %v", err)
	}
	if !strings.Contains(out, `"reg_01"`) {
		t.Fatalf("enrollment list output = %q", out)
	}
	req := lastReq()
	if req.method != http.MethodGet || req.path != "/v1/control/registrations" || req.query != "" {
		t.Fatalf("unexpected list request: %+v", req)
	}
	if !strings.HasPrefix(req.ua, "chefgroep-exec-cli/") {
		t.Fatalf("User-Agent = %q; want chefgroep-exec-cli/*", req.ua)
	}

	// enrollment list with --status, --cursor, --limit and leading --endpoint
	out, _, err = runCLI(t, []string{
		"enrollment", "--endpoint", server.URL, "list",
		"--status", "pending", "--cursor", "reg_00", "--limit", "5",
	}, "")
	if err != nil {
		t.Fatalf("enrollment list with filters: %v", err)
	}
	if !strings.Contains(out, `"next_cursor":"reg_01"`) {
		t.Fatalf("enrollment list filtered output = %q", out)
	}
	req = lastReq()
	if req.method != http.MethodGet || req.path != "/v1/control/registrations" || req.query != "cursor=reg_00&limit=5&status=pending" {
		t.Fatalf("unexpected filtered list request: %+v", req)
	}

	// Backward-compatible single-ID lookup preserved on /v1/node/enroll/{id}/status.
	out, _, err = runCLI(t, []string{"enrollment", "reg_01", "--endpoint", server.URL}, "")
	if err != nil {
		t.Fatalf("enrollment inspect fallback: %v", err)
	}
	if !strings.Contains(out, `"/v1/node/enroll/reg_01/status"`) {
		t.Fatalf("enrollment inspect output = %q", out)
	}
	req = lastReq()
	if req.method != http.MethodGet || req.path != "/v1/node/enroll/reg_01/status" {
		t.Fatalf("unexpected inspect request: %+v", req)
	}

	// "--" allows inspecting an ID matching a subcommand name.
	out, _, err = runCLI(t, []string{"enrollment", "--endpoint", server.URL, "--", "list"}, "")
	if err != nil {
		t.Fatalf("enrollment -- list: %v", err)
	}
	if !strings.Contains(out, `"/v1/node/enroll/list/status"`) {
		t.Fatalf("enrollment -- list output = %q", out)
	}
	req = lastReq()
	if req.method != http.MethodGet || req.path != "/v1/node/enroll/list/status" {
		t.Fatalf("unexpected -- list request: %+v", req)
	}
}

func TestEnrollmentApproveAndReject(t *testing.T) {
	isolateEnv(t)
	type captured struct {
		method      string
		path        string
		key         string
		ifMatch     string
		contentType string
		ua          string
		body        string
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
		raw, _ := io.ReadAll(r.Body)
		mu.Lock()
		got = captured{
			method:      r.Method,
			path:        r.URL.Path,
			key:         r.Header.Get("Idempotency-Key"),
			ifMatch:     r.Header.Get("If-Match"),
			contentType: r.Header.Get("Content-Type"),
			ua:          r.Header.Get("User-Agent"),
			body:        string(raw),
		}
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		if strings.HasSuffix(r.URL.Path, "/reject") {
			_, _ = io.WriteString(w, `{"id":"reg_01","state":"rejected"}`)
			return
		}
		_, _ = io.WriteString(w, `{"id":"reg_01","state":"approved"}`)
	}))
	defer server.Close()

	// approve with auto-generated Idempotency-Key and JSON binding payload.
	out, _, err := runCLI(t, []string{
		"enrollment", "approve", "reg_01",
		"--if-match", "rev-1",
		"--system-id", "sys_01",
		"--system-revision", "2",
		"--endpoint", server.URL,
	}, "")
	if err != nil {
		t.Fatalf("enrollment approve: %v", err)
	}
	if !strings.Contains(out, `"state":"approved"`) {
		t.Fatalf("enrollment approve output = %q", out)
	}
	req := lastReq()
	if req.method != http.MethodPost || req.path != "/v1/control/registrations/reg_01/approve" || req.ifMatch != `"rev-1"` {
		t.Fatalf("unexpected approve request: %+v", req)
	}
	if !strings.HasPrefix(req.key, "cli-approve-") {
		t.Fatalf("Idempotency-Key = %q; want cli-approve-*", req.key)
	}
	if req.contentType != "application/json" {
		t.Fatalf("Content-Type = %q; want application/json", req.contentType)
	}
	var payload enrollmentApprovalPayload
	if err := json.Unmarshal([]byte(req.body), &payload); err != nil {
		t.Fatalf("decode approve body %q: %v", req.body, err)
	}
	if payload.SystemID != "sys_01" || payload.SystemRevision != 2 {
		t.Fatalf("approve payload = %+v; want sys_01 rev 2", payload)
	}

	// approve with leading flags, numeric --if-match, and explicit --idempotency-key.
	if _, _, err := runCLI(t, []string{
		"enrollment", "--endpoint=" + server.URL, "--idempotency-key", "approve-k1",
		"--if-match", "3", "--system-id", "sys_02", "--system-revision", "4",
		"approve", "reg_02",
	}, ""); err != nil {
		t.Fatalf("enrollment approve leading flags: %v", err)
	}
	req = lastReq()
	if req.method != http.MethodPost || req.path != "/v1/control/registrations/reg_02/approve" || req.ifMatch != `"rev-3"` || req.key != "approve-k1" {
		t.Fatalf("unexpected leading-flag approve request: %+v", req)
	}

	// reject with auto-generated Idempotency-Key and empty body.
	out, _, err = runCLI(t, []string{
		"enrollment", "reject", "reg_01",
		"--if-match", `"rev-2"`,
		"--endpoint", server.URL,
	}, "")
	if err != nil {
		t.Fatalf("enrollment reject: %v", err)
	}
	if !strings.Contains(out, `"state":"rejected"`) {
		t.Fatalf("enrollment reject output = %q", out)
	}
	req = lastReq()
	if req.method != http.MethodPost || req.path != "/v1/control/registrations/reg_01/reject" || req.ifMatch != `"rev-2"` || req.body != "" {
		t.Fatalf("unexpected reject request: %+v", req)
	}
	if !strings.HasPrefix(req.key, "cli-reject-") {
		t.Fatalf("reject Idempotency-Key = %q; want cli-reject-*", req.key)
	}
}

func TestEnrollmentValidationAndReplayHints(t *testing.T) {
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
		{[]string{"enrollment", "list", "extra", "--endpoint", noRequestServer.URL}, "unexpected arguments"},
		{[]string{"enrollment", "list", "--status", "bogus", "--endpoint", noRequestServer.URL}, "invalid --status"},
		{[]string{"enrollment", "list", "--limit", "0", "--endpoint", noRequestServer.URL}, "--limit must be at least 1"},
		{[]string{"enrollment", "approve", "--endpoint", noRequestServer.URL}, "enrollment approve requires exactly one registration id"},
		{[]string{"enrollment", "reject", "reg_01", "extra", "--endpoint", noRequestServer.URL}, "enrollment reject requires exactly one registration id"},
		{[]string{"enrollment", "approve", "../policy", "--if-match", "rev-1", "--system-id", "sys_01", "--system-revision", "1", "--endpoint", noRequestServer.URL}, "invalid registration id"},
		{[]string{"enrollment", "approve", "reg_01", "--system-id", "sys_01", "--system-revision", "1", "--endpoint", noRequestServer.URL}, "enrollment approve requires --if-match"},
		{[]string{"enrollment", "approve", "reg_01", "--if-match", "bogus", "--system-id", "sys_01", "--system-revision", "1", "--endpoint", noRequestServer.URL}, "invalid --if-match"},
		{[]string{"enrollment", "approve", "reg_01", "--if-match", "rev-1", "--system-revision", "1", "--endpoint", noRequestServer.URL}, "enrollment approve requires --system-id"},
		{[]string{"enrollment", "approve", "reg_01", "--if-match", "rev-1", "--system-id", "sys_01", "--endpoint", noRequestServer.URL}, "enrollment approve requires --system-revision"},
		{[]string{"enrollment", "approve", "reg_01", "--if-match", "rev-1", "--system-id", "sys_01", "--system-revision", "0", "--endpoint", noRequestServer.URL}, "enrollment approve requires --system-revision"},
		{[]string{"enrollment", "approve", "reg_01", "--if-match", "rev-1", "--system-id", "sys_01", "--system-revision", "1", "--idempotency-key", "", "--endpoint", noRequestServer.URL}, "invalid --idempotency-key"},
		{[]string{"enrollment", "reject", "reg_01", "--endpoint", noRequestServer.URL}, "enrollment reject requires --if-match"},
		{[]string{"enrollment", "reject", "reg_01", "--if-match", "rev-1", "--system-id", "sys_01", "--endpoint", noRequestServer.URL}, "unknown flag: --system-id"},
		{[]string{"enrollment", "reject", "reg_01", "--if-match", "rev-1", "--system-revision", "1", "--endpoint", noRequestServer.URL}, "unknown flag: --system-revision"},
	} {
		_, _, err := runCLI(t, tc.args, "")
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%v err = %v; want error containing %q", tc.args, err, tc.want)
		}
	}

	// Subcommand help flags exit cleanly.
	for _, args := range [][]string{
		{"enrollment", "-h"},
		{"enrollment", "list", "-h"},
		{"enrollment", "approve", "-h"},
		{"enrollment", "reject", "-h"},
	} {
		if _, _, err := runCLI(t, args, ""); err != nil {
			t.Errorf("%v = %v; want nil", args, err)
		}
	}

	// Transport failures surface generated Idempotency-Key for safe replay.
	closed := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	closedURL := closed.URL
	closed.Close()
	if _, _, err := runCLI(t, []string{"enrollment", "reject", "reg_01", "--if-match", "rev-1", "--endpoint", closedURL}, ""); err == nil || !strings.Contains(err.Error(), "--idempotency-key cli-reject-") {
		t.Fatalf("transport error = %v; want generated --idempotency-key hint", err)
	}
	if _, _, err := runCLI(t, []string{"enrollment", "reject", "reg_01", "--if-match", "rev-1", "--idempotency-key", "explicit-k1", "--endpoint", closedURL}, ""); err == nil || strings.Contains(err.Error(), "retry safely") {
		t.Fatalf("explicit-key transport error = %v; want error without generated key hint", err)
	}

	// Non-2xx HTTP error surfaces generated key hint and redacts bearer token.
	var (
		mu      sync.Mutex
		lastKey string
	)
	errServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		lastKey = r.Header.Get("Idempotency-Key")
		mu.Unlock()
		w.WriteHeader(http.StatusPreconditionFailed)
		_, _ = io.WriteString(w, `{"title":"Precondition Failed","detail":"stale rev super-secret-bearer"}`)
	}))
	defer errServer.Close()

	_, _, err := runCLI(t, []string{
		"enrollment", "approve", "reg_01",
		"--if-match", "rev-1", "--system-id", "sys_01", "--system-revision", "1",
		"--endpoint", errServer.URL,
	}, "")
	mu.Lock()
	gotKey := lastKey
	mu.Unlock()
	if err == nil || !strings.Contains(err.Error(), "412") || !strings.Contains(err.Error(), "retry safely with --idempotency-key "+gotKey) {
		t.Fatalf("enrollment approve 412 err = %v; want 412 with replay hint", err)
	}
	if strings.Contains(err.Error(), "super-secret-bearer") || !strings.Contains(err.Error(), "[REDACTED]") {
		t.Fatalf("enrollment approve error did not redact bearer token: %v", err)
	}

	// Failing stdout write surfaces generated Idempotency-Key.
	okServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		lastKey = r.Header.Get("Idempotency-Key")
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_, _ = io.WriteString(w, `{"id":"reg_01","state":"rejected"}`)
	}))
	defer okServer.Close()
	errStdoutWrite := errors.New("stdout broken pipe")
	var stderr bytes.Buffer
	err = run(
		[]string{"enrollment", "reject", "reg_01", "--if-match", "rev-1", "--endpoint", okServer.URL},
		strings.NewReader(""),
		failingWriter{err: errStdoutWrite},
		&stderr,
	)
	mu.Lock()
	gotKey = lastKey
	mu.Unlock()
	if !errors.Is(err, errStdoutWrite) || !strings.Contains(err.Error(), "retry safely with --idempotency-key "+gotKey) {
		t.Fatalf("stdout write error = %v; want wrapped %v with replay hint", err, errStdoutWrite)
	}
}
