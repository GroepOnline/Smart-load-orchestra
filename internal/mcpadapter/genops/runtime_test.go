package genops

import (
	"errors"
	"net/http"
	"strings"
	"testing"
)

func TestMustDecodeSchema(t *testing.T) {
	got := MustDecodeSchema(`{"type":"object","additionalProperties":false}`)
	if got["type"] != "object" {
		t.Fatalf("type = %v, want object", got["type"])
	}
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("expected panic on invalid JSON")
		}
	}()
	MustDecodeSchema(`{not-json`)
}

func TestResolvePathMultipleAndSingleParams(t *testing.T) {
	multi := OpSpec{
		PathTemplate: "/v1/control/jobs/{job_id}/attempts/{attempt_id}",
		PathParams: []PathParamSpec{
			{Placeholder: "job_id", ArgName: "job_id"},
			{Placeholder: "attempt_id", ArgName: "attempt_id"},
		},
	}
	got, err := ResolvePath(multi, map[string]any{"job_id": "job_1", "attempt_id": "att_2"})
	if err != nil || got != "/v1/control/jobs/job_1/attempts/att_2" {
		t.Fatalf("ResolvePath multi = %q, %v", got, err)
	}
	if _, err := ResolvePath(multi, map[string]any{"job_id": "../bad", "attempt_id": "att_2"}); err == nil {
		t.Fatal("expected traversal rejection")
	}

	single := OpSpec{PathTemplate: "/v1/control/schedules/{id}", IDParam: "schedule_id"}
	got, err = ResolvePath(single, map[string]any{"schedule_id": "sch_1"})
	if err != nil || got != "/v1/control/schedules/sch_1" {
		t.Fatalf("ResolvePath single = %q, %v", got, err)
	}
	if _, err := ResolvePath(single, map[string]any{}); err == nil {
		t.Fatal("expected error for missing schedule_id")
	}

	plain := OpSpec{PathTemplate: "/v1/control/jobs/batch"}
	got, err = ResolvePath(plain, nil)
	if err != nil || got != "/v1/control/jobs/batch" {
		t.Fatalf("ResolvePath plain = %q, %v", got, err)
	}
}

func TestBuildRequestFullOptions(t *testing.T) {
	spec := OpSpec{
		Method:                http.MethodPost,
		PathTemplate:          "/v1/control/jobs/{id}/retry-subgraph",
		IDParam:               "job_id",
		HasBody:               true,
		RequireBody:           true,
		HasCursor:             true,
		HasLimit:              true,
		HasDryRun:             true,
		HasExpectedDispatch:   true,
		HasIdempotencyKey:     true,
		RequireIdempotencyKey: true,
		HasIfMatch:            true,
		RequireIfMatch:        true,
	}
	req, err := BuildRequest(spec, map[string]any{
		"job_id":                 "job_123",
		"cursor":                 "cur_1",
		"limit":                  float64(25),
		"dry_run":                true,
		"expected_dispatch_mode": "live",
		"if_match":               "7",
		"idempotency_key":        "idem-1",
		"body":                   map[string]any{"priority": 5},
	})
	if err != nil {
		t.Fatalf("BuildRequest: %v", err)
	}
	if req.Method != http.MethodPost {
		t.Fatalf("method = %q, want POST", req.Method)
	}
	for _, want := range []string{"cursor=cur_1", "limit=25", "dry_run=true", "expected_dispatch_mode=live"} {
		if !strings.Contains(req.Path, want) {
			t.Fatalf("path %q missing %q", req.Path, want)
		}
	}
	if got := req.Headers.Get("If-Match"); got != `"rev-7"` {
		t.Fatalf("If-Match = %q, want \"rev-7\"", got)
	}
	if got := req.Headers.Get("Idempotency-Key"); got != "idem-1" {
		t.Fatalf("Idempotency-Key = %q, want idem-1", got)
	}
	if string(req.Body) != `{"priority":5}` {
		t.Fatalf("body = %s", req.Body)
	}
}

func TestBuildRequestValidationErrors(t *testing.T) {
	cases := []struct {
		name string
		spec OpSpec
		args map[string]any
	}{
		{
			name: "missing required if_match",
			spec: OpSpec{Method: http.MethodDelete, PathTemplate: "/x", HasIfMatch: true, RequireIfMatch: true},
			args: map[string]any{},
		},
		{
			name: "missing required idempotency_key",
			spec: OpSpec{Method: http.MethodPost, PathTemplate: "/x", HasIdempotencyKey: true, RequireIdempotencyKey: true},
			args: map[string]any{},
		},
		{
			name: "invalid if_match crlf",
			spec: OpSpec{Method: http.MethodPut, PathTemplate: "/x", HasIfMatch: true},
			args: map[string]any{"if_match": "rev-1\r\nX: y"},
		},
		{
			name: "invalid idempotency_key crlf",
			spec: OpSpec{Method: http.MethodPost, PathTemplate: "/x", HasIdempotencyKey: true},
			args: map[string]any{"idempotency_key": "k\r\nX: y"},
		},
		{
			name: "missing required body",
			spec: OpSpec{Method: http.MethodPost, PathTemplate: "/x", HasBody: true, RequireBody: true},
			args: map[string]any{},
		},
		{
			name: "non-object body",
			spec: OpSpec{Method: http.MethodPost, PathTemplate: "/x", HasBody: true},
			args: map[string]any{"body": "not-an-object"},
		},
		{
			name: "non-bool dry_run",
			spec: OpSpec{Method: http.MethodPost, PathTemplate: "/x", HasDryRun: true},
			args: map[string]any{"dry_run": "yes"},
		},
		{
			name: "non-string expected_dispatch_mode",
			spec: OpSpec{Method: http.MethodPost, PathTemplate: "/x", HasExpectedDispatch: true},
			args: map[string]any{"expected_dispatch_mode": 42},
		},
		{
			name: "fractional limit",
			spec: OpSpec{Method: http.MethodGet, PathTemplate: "/x", HasLimit: true},
			args: map[string]any{"limit": 1.5},
		},
		{
			name: "zero limit",
			spec: OpSpec{Method: http.MethodGet, PathTemplate: "/x", HasLimit: true},
			args: map[string]any{"limit": 0},
		},
		{
			name: "non-int limit",
			spec: OpSpec{Method: http.MethodGet, PathTemplate: "/x", HasLimit: true},
			args: map[string]any{"limit": "10"},
		},
		{
			name: "non-string cursor",
			spec: OpSpec{Method: http.MethodGet, PathTemplate: "/x", HasCursor: true},
			args: map[string]any{"cursor": 123},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := BuildRequest(tc.spec, tc.args)
			if err == nil {
				t.Fatal("expected error, got nil")
			}
			var inv *InvalidParamsError
			if !errors.As(err, &inv) {
				t.Fatalf("expected *InvalidParamsError, got %T: %v", err, err)
			}
			if inv.Error() == "" {
				t.Fatal("expected non-empty error message")
			}
		})
	}
}

func TestNormalizeETagVariants(t *testing.T) {
	tests := map[string]string{
		"":        "",
		"*":       "*",
		"rev-3":   `"rev-3"`,
		`"rev-4"`: `"rev-4"`,
		"9":       `"rev-9"`,
		"custom":  "custom",
	}
	for in, want := range tests {
		got, err := normalizeETag(in)
		if err != nil || got != want {
			t.Fatalf("normalizeETag(%q) = %q, %v; want %q", in, got, err, want)
		}
	}
}
