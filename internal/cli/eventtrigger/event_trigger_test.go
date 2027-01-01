package eventtrigger

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func testExtractAction(args []string, takesValue func(string) bool, isAction func(string) bool) (string, []string, bool) {
	for i := 0; i < len(args); i++ {
		if strings.HasPrefix(args[i], "-") {
			if takesValue != nil && takesValue(args[i]) {
				i++
			}
			continue
		}
		if isAction == nil || isAction(args[i]) {
			rem := append([]string(nil), args[:i]...)
			rem = append(rem, args[i+1:]...)
			return args[i], rem, true
		}
		return "", nil, false
	}
	return "", nil, false
}

func testHasHelp(args []string, _ func(string) bool) bool {
	for _, a := range args {
		if a == "-h" || a == "--help" {
			return true
		}
	}
	return false
}

func testIDGetCmd(client *http.Client, baseURL string) func(name, pathTemplate string) func(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	return func(_, pathTemplate string) func(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
		return func(ctx context.Context, args []string, _ io.Reader, stdout, _ io.Writer) error {
			if len(args) == 0 {
				return fmt.Errorf("missing id")
			}
			p := strings.ReplaceAll(pathTemplate, "{id}", args[len(args)-1])
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+p, nil)
			if err != nil {
				return err
			}
			res, err := client.Do(req)
			if err != nil {
				return err
			}
			defer func() { _ = res.Body.Close() }()
			b, err := io.ReadAll(res.Body)
			if err != nil {
				return err
			}
			_, err = stdout.Write(b)
			return err
		}
	}
}

func testDeps(t *testing.T, baseURL string) Deps {
	t.Helper()
	client := &http.Client{}
	return Deps{
		ResolveEndpoint: func(flagVal string) (string, error) {
			if strings.TrimSpace(flagVal) != "" {
				return strings.TrimRight(flagVal, "/"), nil
			}
			return baseURL, nil
		},
		APIDo: func(ctx context.Context, method, rawurl string, body []byte, headers http.Header, _ bool) (*http.Response, error) {
			var r io.Reader
			if len(body) > 0 {
				r = bytes.NewReader(body)
			}
			req, err := http.NewRequestWithContext(ctx, method, rawurl, r)
			if err != nil {
				return nil, err
			}
			req.Header = headers.Clone()
			return client.Do(req)
		},
		ReadBody: func(res *http.Response) ([]byte, error) { return io.ReadAll(res.Body) },
		WriteBody: func(w io.Writer, body []byte) error {
			_, err := w.Write(body)
			return err
		},
		ResponseError: func(method, apiPath string, res *http.Response, body []byte) error {
			return fmt.Errorf("%s %s: status %d: %s", method, apiPath, res.StatusCode, string(body))
		},
		GetPath: func(ctx context.Context, ep, path string, stdout io.Writer) error {
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, ep+path, nil)
			if err != nil {
				return err
			}
			res, err := client.Do(req)
			if err != nil {
				return err
			}
			defer func() { _ = res.Body.Close() }()
			b, err := io.ReadAll(res.Body)
			if err != nil {
				return err
			}
			if res.StatusCode >= 300 {
				return fmt.Errorf("GET %s: status %d", path, res.StatusCode)
			}
			_, err = stdout.Write(b)
			return err
		},
		GetJSON: func(ctx context.Context, ep, path string, dst any) error {
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, ep+path, nil)
			if err != nil {
				return err
			}
			res, err := client.Do(req)
			if err != nil {
				return err
			}
			defer func() { _ = res.Body.Close() }()
			if res.StatusCode >= 300 {
				return fmt.Errorf("GET %s: status %d", path, res.StatusCode)
			}
			return json.NewDecoder(res.Body).Decode(dst)
		},
		ResourceID: func(raw, label string) (string, error) {
			if strings.TrimSpace(raw) == "" {
				return "", fmt.Errorf("missing %s", label)
			}
			return strings.TrimSpace(raw), nil
		},
		NormalizeIfMatch: func(raw string) (string, error) {
			raw = strings.TrimSpace(raw)
			if raw == "" {
				return "", fmt.Errorf("empty if-match")
			}
			if !strings.HasPrefix(raw, `"`) {
				raw = `"` + raw + `"`
			}
			return raw, nil
		},
		ReadPayload: func(path string, stdin io.Reader) ([]byte, error) {
			if path == "-" {
				return io.ReadAll(stdin)
			}
			return []byte(path), nil
		},
		ResolveIdempotencyKey: func(_, _ string, _ bool, raw string, explicit bool) (string, error) {
			if explicit {
				return raw, nil
			}
			return "auto-key", nil
		},
		WithGeneratedKeyHint:      func(err error, _ string, _, _ bool) error { return err },
		WithCommittedWriteKeyHint: func(err error, _ string, _, _ bool) error { return err },
		ExtractCommandAction:      testExtractAction,
		HasCommandHelpArg:         testHasHelp,
		IDGetCmd:                  testIDGetCmd(client, baseURL),
	}
}

func newTestControlServer(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/control/event-triggers":
			_, _ = w.Write([]byte(`{"items":[{"id":"trg_1","name":"Alert","tenant_id":"t1","event_source":"webhook","enabled":true,"event_types":["spoor.*"],"revision":2}],"next_cursor":"c2"}`))
		case r.Method == http.MethodGet && r.URL.Path == "/v1/control/event-triggers/trg_1":
			_, _ = w.Write([]byte(`{"id":"trg_1","name":"Alert","revision":2}`))
		case r.Method == http.MethodPost && r.URL.Path == "/v1/control/event-triggers":
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"id":"trg_2","revision":1}`))
		case r.Method == http.MethodPut && r.URL.Path == "/v1/control/event-triggers/trg_1":
			_, _ = w.Write([]byte(`{"id":"trg_1","revision":3}`))
		case r.Method == http.MethodDelete && r.URL.Path == "/v1/control/event-triggers/trg_1":
			w.WriteHeader(http.StatusNoContent)
		case r.Method == http.MethodPost && r.URL.Path == "/v1/control/event-triggers/evaluate":
			_, _ = w.Write([]byte(`{"event_id":"evt_1","provenance":"webhook","tenant_id":"t1","event_type":"spoor.alert","evaluated_count":2,"matched_count":1,"skipped_count":1,"decisions":[{"trigger_id":"trg_1","trigger_name":"Alert","event_source":"webhook","enabled":true,"matched":true,"candidate":{"kind":"job","pool_id":"gpu"}},{"trigger_id":"trg_2","event_source":"webhook","enabled":false,"matched":false,"skip_reason":"disabled","candidate":{"kind":"workflow","step_count":2}}]}`))
		case r.Method == http.MethodGet && r.URL.Path == "/v1/control/webhooks/out":
			_, _ = w.Write([]byte(`{"items":[{"id":"wh_1","endpoint":"https://example.com","event_types":["job.failed"],"connector":{"kind":"slack"},"revision":1}],"next_cursor":"w2"}`))
		case r.Method == http.MethodGet && r.URL.Path == "/v1/control/webhooks/out/wh_1":
			_, _ = w.Write([]byte(`{"id":"wh_1","endpoint":"https://example.com","revision":1}`))
		case r.Method == http.MethodPost && r.URL.Path == "/v1/control/webhooks/out/wh_1/preview":
			_, _ = w.Write([]byte(`{"destination_id":"wh_1","connector_kind":"slack","body":"{\"text\":\"ok\"}"}`))
		case r.Method == http.MethodPost && r.URL.Path == "/v1/control/webhooks/out/wh_1/test":
			_, _ = w.Write([]byte(`{"status":"sent"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func runTestCmd(fn func(context.Context, []string, io.Reader, io.Writer, io.Writer) error, stdin string, args ...string) (string, string, error) {
	var out, errBuf bytes.Buffer
	err := fn(context.Background(), args, strings.NewReader(stdin), &out, &errBuf)
	return out.String(), errBuf.String(), err
}

func TestEventTriggerCRUDCommands(t *testing.T) {
	t.Parallel()
	srv := newTestControlServer(t)
	etCmd := Command(testDeps(t, srv.URL))

	if _, _, err := runTestCmd(etCmd, "", "--help"); err != nil {
		t.Fatalf("event-trigger --help: %v", err)
	}
	if _, _, err := runTestCmd(etCmd, ""); err == nil {
		t.Fatal("expected error with no args")
	}
	if out, errOut, err := runTestCmd(etCmd, "", "list", "--table", "--cursor", "c1"); err != nil || !strings.Contains(out, "trg_1") || !strings.Contains(errOut, "next_cursor: c2") {
		t.Fatalf("list --table: out=%q errOut=%q err=%v", out, errOut, err)
	}
	if out, _, err := runTestCmd(etCmd, "", "list"); err != nil || !strings.Contains(out, "trg_1") {
		t.Fatalf("list json: out=%q err=%v", out, err)
	}
	if out, _, err := runTestCmd(etCmd, "", "get", "trg_1"); err != nil || !strings.Contains(out, "trg_1") {
		t.Fatalf("get: out=%q err=%v", out, err)
	}
	if out, _, err := runTestCmd(etCmd, "", "trg_1"); err != nil || !strings.Contains(out, "trg_1") {
		t.Fatalf("shorthand get: out=%q err=%v", out, err)
	}
	if out, _, err := runTestCmd(etCmd, `{"tenant_id":"t1"}`, "create", "--file", "-", "--dry-run"); err != nil || !strings.Contains(out, "trg_2") {
		t.Fatalf("create: out=%q err=%v", out, err)
	}
	if out, _, err := runTestCmd(etCmd, `{"tenant_id":"t1"}`, "update", "trg_1", "--file", "-", "--dry-run"); err != nil || !strings.Contains(out, "rev") {
		t.Fatalf("update: out=%q err=%v", out, err)
	}
	if out, _, err := runTestCmd(etCmd, "", "delete", "trg_1", "--dry-run", "--if-match", "rev-2"); err != nil || !strings.Contains(out, "dry-run: would delete") {
		t.Fatalf("delete dry-run: out=%q err=%v", out, err)
	}
	if out, _, err := runTestCmd(etCmd, "", "delete", "trg_1", "--yes"); err != nil || !strings.Contains(out, "deleted trg_1") {
		t.Fatalf("delete --yes: out=%q err=%v", out, err)
	}
}

func TestEventTriggerEvaluateAndWebhookCommands(t *testing.T) {
	t.Parallel()
	srv := newTestControlServer(t)
	deps := testDeps(t, srv.URL)
	etCmd := Command(deps)
	whCmd := WebhookCommand(deps)

	if out, _, err := runTestCmd(etCmd, "", "evaluate",
		"--provenance", "webhook", "--tenant-id", "t1", "--event-type", "spoor.alert",
		"--event-id", "evt_1", "--raw-source", "spoor", "--subject", "s1", "--label", "l1",
		"--hop-depth", "1", "--additional-type", "x", "--trigger-id", "trg_1",
		"--label-kv", "env=prod", "--table"); err != nil || !strings.Contains(out, "job(gpu)") || !strings.Contains(out, "workflow(2 steps)") {
		t.Fatalf("evaluate --table: out=%q err=%v", out, err)
	}
	if out, _, err := runTestCmd(etCmd, `{"provenance":"webhook","tenant_id":"t1","event_type":"spoor.alert"}`, "evaluate", "--file", "-"); err != nil || !strings.Contains(out, "evaluated_count") {
		t.Fatalf("evaluate --file: out=%q err=%v", out, err)
	}
	if _, _, err := runTestCmd(whCmd, "", "--help"); err != nil {
		t.Fatalf("webhook --help: %v", err)
	}
	if out, errOut, err := runTestCmd(whCmd, "", "list", "--table"); err != nil || !strings.Contains(out, "slack") || !strings.Contains(errOut, "next_cursor: w2") {
		t.Fatalf("webhook list --table: out=%q errOut=%q err=%v", out, errOut, err)
	}
	if out, _, err := runTestCmd(whCmd, "", "get", "wh_1"); err != nil || !strings.Contains(out, "wh_1") {
		t.Fatalf("webhook get: out=%q err=%v", out, err)
	}
	if out, _, err := runTestCmd(whCmd, `{"id":"evt_9","type":"job.failed"}`, "preview", "wh_1", "--file", "-"); err != nil || !strings.Contains(out, "slack") {
		t.Fatalf("webhook preview --file: out=%q err=%v", out, err)
	}
	if out, _, err := runTestCmd(whCmd, "", "preview", "wh_1"); err != nil || !strings.Contains(out, "slack") {
		t.Fatalf("webhook preview default: out=%q err=%v", out, err)
	}
	if out, _, err := runTestCmd(whCmd, "", "test", "wh_1", "--idempotency-key", "k1"); err != nil || !strings.Contains(out, "sent") {
		t.Fatalf("webhook test: out=%q err=%v", out, err)
	}
}

func TestEventTriggerAndWebhookErrorPaths(t *testing.T) {
	t.Parallel()
	srv := newTestControlServer(t)
	deps := testDeps(t, srv.URL)
	etCmd := Command(deps)
	whCmd := WebhookCommand(deps)

	for _, args := range [][]string{
		{"list", "--cursor", ""},
		{"list", "extra"},
		{"create"},
		{"create", "extra"},
		{"update"},
		{"update", "trg_1"},
		{"delete"},
		{"delete", "trg_1"},
		{"delete", "trg_1", "--dry-run", "--if-match", "rev-9"},
		{"evaluate", "extra"},
		{"evaluate", "--provenance", "bad", "--tenant-id", "t1", "--event-type", "e"},
		{"evaluate", "--provenance", "webhook", "--tenant-id", "", "--event-type", "e"},
		{"evaluate", "--provenance", "webhook", "--tenant-id", "t1", "--event-type", ""},
		{"evaluate", "--provenance", "webhook", "--tenant-id", "t1", "--event-type", "e", "--hop-depth", "-1"},
		{"evaluate", "--provenance", "webhook", "--tenant-id", "t1", "--event-type", "e", "--label-kv", "bad"},
		{"evaluate", "--provenance", "webhook", "--tenant-id", "t1", "--event-type", "e", "--label-kv", "env=prod", "--label-kv", "env=staging"},
		{"evaluate", "--file", "-", "--tenant-id", "t1"},
		{"evaluate", "--file", "-", "--hop-depth", "0"},
	} {
		if _, _, err := runTestCmd(etCmd, "", args...); err == nil {
			t.Fatalf("expected error for event-trigger %v", args)
		}
	}
	for _, args := range [][]string{
		{},
		{"unknown"},
		{"preview"},
		{"preview", "wh_1", "--file", "{bad-json"},
		{"test"},
	} {
		if _, _, err := runTestCmd(whCmd, "", args...); err == nil {
			t.Fatalf("expected error for webhook %v", args)
		}
	}
}
