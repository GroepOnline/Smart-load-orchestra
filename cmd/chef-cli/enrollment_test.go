package main

import (
	"encoding/json"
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
		_, _ = io.WriteString(w, `{"id":"reg_01","status":"pending"}`)
	}))
	defer server.Close()

	// enrollment list with status, cursor, and limit
	out, _, err := runCLI(t, []string{
		"enrollment", "list",
		"--endpoint", server.URL,
		"--status", "pending",
		"--cursor", "reg_00",
		"--limit", "10",
	}, "")
	if err != nil {
		t.Fatalf("enrollment list: %v", err)
	}
	if !strings.Contains(out, `"reg_01"`) {
		t.Fatalf("output = %q", out)
	}
	req := lastReq()
	if req.method != http.MethodGet || req.path != "/v1/control/registrations" || req.query != "cursor=reg_00&limit=10&status=pending" {
		t.Fatalf("unexpected list request: %+v", req)
	}
	if !strings.HasPrefix(req.ua, "chefgroep-exec-cli/") {
		t.Fatalf("User-Agent = %q; want chefgroep-exec-cli/*", req.ua)
	}

	// enrollment list rejects invalid status, limit, and positional args
	if _, _, err := runCLI(t, []string{"enrollment", "list", "--endpoint", server.URL, "--status", "bogus"}, ""); err == nil {
		t.Fatal("invalid --status accepted")
	}
	if _, _, err := runCLI(t, []string{"enrollment", "list", "--endpoint", server.URL, "--limit", "0"}, ""); err == nil {
		t.Fatal("--limit 0 accepted")
	}
	if _, _, err := runCLI(t, []string{"enrollment", "list", "--endpoint", server.URL, "extra"}, ""); err == nil {
		t.Fatal("positional arg accepted")
	}

	// enrollment <id> lookup routes to Plane 1 /v1/control/registrations/{id}
	out, _, err = runCLI(t, []string{"enrollment", "reg_01", "--endpoint", server.URL}, "")
	if err != nil {
		t.Fatalf("enrollment <id>: %v", err)
	}
	if !strings.Contains(out, `"reg_01"`) {
		t.Fatalf("inspect output = %q", out)
	}
	req = lastReq()
	if req.method != http.MethodGet || req.path != "/v1/control/registrations/reg_01" {
		t.Fatalf("unexpected inspect request: %+v", req)
	}

	// "--" allows inspecting an ID matching a subcommand name.
	_, _, err = runCLI(t, []string{"enrollment", "--endpoint", server.URL, "--", "list"}, "")
	if err != nil {
		t.Fatalf("enrollment -- list: %v", err)
	}
	req = lastReq()
	if req.method != http.MethodGet || req.path != "/v1/control/registrations/list" {
		t.Fatalf("unexpected -- list request: %+v", req)
	}
}

func TestEnrollmentDirectApproveAndReject(t *testing.T) {
	isolateEnv(t)
	type captured struct {
		method  string
		path    string
		key     string
		ifMatch string
		body    string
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
			method:  r.Method,
			path:    r.URL.Path,
			key:     r.Header.Get("Idempotency-Key"),
			ifMatch: r.Header.Get("If-Match"),
			body:    string(raw),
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

	// Direct approve
	out, _, err := runCLI(t, []string{
		"enrollment", "approve", "reg_01",
		"--endpoint", server.URL,
		"--system-id", "sys_01",
		"--if-match", "rev-2",
		"--system-revision", "3",
		"--idempotency-key", "approve-key-1",
	}, "")
	if err != nil {
		t.Fatalf("enrollment approve: %v", err)
	}
	if !strings.Contains(out, `"state":"approved"`) {
		t.Fatalf("approve output = %q", out)
	}
	req := lastReq()
	if req.method != http.MethodPost || req.path != "/v1/control/registrations/reg_01/approve" || req.ifMatch != `"rev-2"` || req.key != "approve-key-1" {
		t.Fatalf("unexpected approve request: %+v", req)
	}
	var payload map[string]any
	if err := json.Unmarshal([]byte(req.body), &payload); err != nil {
		t.Fatalf("decode approve payload: %v", err)
	}
	if payload["system_id"] != "sys_01" || payload["system_revision"] != float64(3) {
		t.Fatalf("approve payload = %+v", payload)
	}

	// Missing required flags on direct approve
	if _, _, err := runCLI(t, []string{"enrollment", "approve", "reg_01", "--endpoint", server.URL, "--system-id", "sys_01", "--system-revision", "1"}, ""); err == nil {
		t.Fatal("approve without --if-match accepted")
	}
	if _, _, err := runCLI(t, []string{"enrollment", "approve", "reg_01", "--endpoint", server.URL, "--system-id", "sys_01", "--if-match", "rev-1"}, ""); err == nil {
		t.Fatal("approve without --system-revision accepted")
	}
	if _, _, err := runCLI(t, []string{"enrollment", "approve", "reg_01", "--endpoint", server.URL, "--if-match", "rev-1", "--system-revision", "1"}, ""); err == nil {
		t.Fatal("approve without --system-id accepted")
	}

	// Reject
	out, _, err = runCLI(t, []string{
		"enrollment", "reject", "reg_01",
		"--endpoint", server.URL,
		"--if-match", "rev-1",
		"--idempotency-key", "reject-key-1",
	}, "")
	if err != nil {
		t.Fatalf("enrollment reject: %v", err)
	}
	if !strings.Contains(out, `"state":"rejected"`) {
		t.Fatalf("reject output = %q", out)
	}
	req = lastReq()
	if req.method != http.MethodPost || req.path != "/v1/control/registrations/reg_01/reject" || req.ifMatch != `"rev-1"` || req.key != "reject-key-1" {
		t.Fatalf("unexpected reject request: %+v", req)
	}
	if _, _, err := runCLI(t, []string{"enrollment", "reject", "reg_01", "--endpoint", server.URL}, ""); err == nil {
		t.Fatal("reject without --if-match accepted")
	}
}

func TestEnrollmentApprovePreflightWorkflow(t *testing.T) {
	isolateEnv(t)
	regJSON := `{"id":"reg_01","schema_version":"1.0","revision":2,"status":"pending","resources":{"cpu_millis":8000,"memory_bytes":8192,"disk_bytes":20480},"capabilities":["linux","moby-rootless"]}`
	sysJSON := `{"id":"sys_01","schema_version":"1.0","revision":5,"adapter_type_id":"adp_01","status":"pending","resources":{"cpu_millis":4000,"memory_bytes":4096,"disk_bytes":10240},"capabilities":["linux"],"supported_isolation":["moby-rootless"]}`
	adapterJSON := `{"id":"adp_01","schema_version":"1.0","revision":1,"name":"node-daemon"}`

	var (
		mu            sync.Mutex
		approvePosted bool
		approveMatch  string
		approveBody   string
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/control/registrations/reg_01":
			w.Header().Set("ETag", `"rev-2"`)
			_, _ = io.WriteString(w, regJSON)
		case r.Method == http.MethodGet && r.URL.Path == "/v1/control/systems/sys_01":
			w.Header().Set("ETag", `"rev-5"`)
			_, _ = io.WriteString(w, sysJSON)
		case r.Method == http.MethodGet && r.URL.Path == "/v1/control/adapter-types/adp_01":
			_, _ = io.WriteString(w, adapterJSON)
		case r.Method == http.MethodPost && r.URL.Path == "/v1/control/registrations/reg_01/approve":
			raw, _ := io.ReadAll(r.Body)
			mu.Lock()
			approvePosted = true
			approveMatch = r.Header.Get("If-Match")
			approveBody = string(raw)
			mu.Unlock()
			w.WriteHeader(http.StatusAccepted)
			_, _ = io.WriteString(w, `{"id":"reg_01","state":"approved"}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	// 1. Declining interactive confirmation prints revisions and does NOT post.
	_, errOut, err := runCLI(t, []string{
		"enrollment", "approve", "reg_01",
		"--endpoint", server.URL,
		"--system-id", "sys_01",
		"--preflight",
	}, "n\n")
	if err == nil || !strings.Contains(err.Error(), "aborted") {
		t.Fatalf("declined preflight err=%v, want aborted", err)
	}
	if !strings.Contains(errOut, "revision=rev-2") || !strings.Contains(errOut, "system_revision=5") {
		t.Fatalf("stderr missing reviewed revisions: %q", errOut)
	}
	mu.Lock()
	if approvePosted {
		mu.Unlock()
		t.Fatal("approve posted despite operator declining")
	}
	mu.Unlock()

	// 2. Confirming interactively with "y" posts exact revisions.
	out, errOut, err := runCLI(t, []string{
		"enrollment", "approve", "reg_01",
		"--endpoint", server.URL,
		"--system-id", "sys_01",
		"--preflight",
	}, "y\n")
	if err != nil {
		t.Fatalf("confirmed preflight: %v", err)
	}
	if !strings.Contains(out, `"state":"approved"`) {
		t.Fatalf("output=%q", out)
	}
	if !strings.Contains(errOut, "revision=rev-2") || !strings.Contains(errOut, "system_revision=5") {
		t.Fatalf("stderr missing reviewed revisions: %q", errOut)
	}
	mu.Lock()
	if !approvePosted || approveMatch != `"rev-2"` || !strings.Contains(approveBody, `"system_revision":5`) {
		mu.Unlock()
		t.Fatalf("unexpected approve post: posted=%v ifMatch=%q body=%q", approvePosted, approveMatch, approveBody)
	}
	approvePosted = false
	mu.Unlock()

	// 3. --preflight --yes prints revisions and posts non-interactively.
	out, errOut, err = runCLI(t, []string{
		"enrollment", "approve", "reg_01",
		"--endpoint", server.URL,
		"--system-id", "sys_01",
		"--preflight",
		"--yes",
	}, "")
	if err != nil {
		t.Fatalf("preflight --yes: %v", err)
	}
	if !strings.Contains(out, `"state":"approved"`) || !strings.Contains(errOut, "system_revision=5") {
		t.Fatalf("out=%q errOut=%q", out, errOut)
	}

	// 4. Optional --if-match mismatch fails preflight without posting.
	mu.Lock()
	approvePosted = false
	mu.Unlock()
	if _, _, err := runCLI(t, []string{
		"enrollment", "approve", "reg_01",
		"--endpoint", server.URL,
		"--system-id", "sys_01",
		"--preflight",
		"--if-match", "rev-9",
		"--yes",
	}, ""); err == nil || !strings.Contains(err.Error(), "revision mismatch") {
		t.Fatalf("expected revision mismatch error, got %v", err)
	}
	mu.Lock()
	if approvePosted {
		mu.Unlock()
		t.Fatal("approve posted despite --if-match mismatch")
	}
	mu.Unlock()

	// 5. Preflight rejects incompatible resources or capabilities without posting.
	sysJSON = `{"id":"sys_01","schema_version":"1.0","revision":5,"adapter_type_id":"adp_01","status":"pending","resources":{"cpu_millis":4000,"memory_bytes":4096},"capabilities":["linux","gpu"],"supported_isolation":["moby-rootless"]}`
	if _, _, err := runCLI(t, []string{
		"enrollment", "approve", "reg_01",
		"--endpoint", server.URL,
		"--system-id", "sys_01",
		"--preflight",
		"--yes",
	}, ""); err == nil || !strings.Contains(err.Error(), `capability "gpu"`) {
		t.Fatalf("expected capability mismatch error, got %v", err)
	}
	sysJSON = `{"id":"sys_01","schema_version":"1.0","revision":5,"adapter_type_id":"adp_01","status":"pending","resources":{"cpu_millis":16000,"memory_bytes":4096},"capabilities":["linux"],"supported_isolation":["moby-rootless"]}`
	if _, _, err := runCLI(t, []string{
		"enrollment", "approve", "reg_01",
		"--endpoint", server.URL,
		"--system-id", "sys_01",
		"--preflight",
		"--yes",
	}, ""); err == nil || !strings.Contains(err.Error(), "cpu_millis") {
		t.Fatalf("expected cpu mismatch error, got %v", err)
	}
	adapterJSON = `{"id":"adp_01","schema_version":"1.0","revision":1,"name":"external-ci"}`
	sysJSON = `{"id":"sys_01","schema_version":"1.0","revision":5,"adapter_type_id":"adp_01","status":"pending","resources":{"cpu_millis":4000,"memory_bytes":4096},"capabilities":["linux"],"supported_isolation":["moby-rootless"]}`
	if _, _, err := runCLI(t, []string{
		"enrollment", "approve", "reg_01",
		"--endpoint", server.URL,
		"--system-id", "sys_01",
		"--preflight",
		"--yes",
	}, ""); err == nil || !strings.Contains(err.Error(), "node-daemon") {
		t.Fatalf("expected adapter mismatch error, got %v", err)
	}
}

func TestEnrollmentHelpAndEmptyArgs(t *testing.T) {
	isolateEnv(t)

	for _, args := range [][]string{
		{"enrollment", "help"},
		{"enrollment", "-h"},
		{"enrollment", "--help"},
		{"enrollment", "--endpoint", "http://127.0.0.1:1", "--help"},
		{"enrollment", "--endpoint=http://127.0.0.1:1", "-h"},
		{"enrollment", "--endpoint", "http://127.0.0.1:1", "help"},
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
			"chef-cli enrollment <registrationId>",
			"chef-cli enrollment list",
			"chef-cli enrollment approve",
			"chef-cli enrollment reject",
		} {
			if !strings.Contains(out, want) {
				t.Errorf("%v stdout missing %q:\n%s", args, want, out)
			}
		}
	}

	if out, errOut, err := runCLI(t, []string{"enrollment"}, ""); err == nil || out != "" || !strings.Contains(errOut, "chef-cli enrollment list") {
		t.Fatalf("enrollment (no args) = out:%q stderr:%q err:%v; want usage on stderr and error", out, errOut, err)
	}

	for _, args := range [][]string{
		{"enrollment", "list", "--help"},
		{"enrollment", "approve", "-h"},
		{"enrollment", "reject", "-h"},
	} {
		if _, _, err := runCLI(t, args, ""); err != nil {
			t.Errorf("%v = %v; want nil", args, err)
		}
	}
}
