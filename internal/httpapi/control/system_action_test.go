package control

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestSystemActionHTTPBodyDecodingAndStrictUnknownFieldRejection(t *testing.T) {
	stub := &customStubService{}
	handler := NewStrictHTTPHandler(&Transport{CustomTransport: NewCustomTransport(stub, 20)})

	paths := []struct {
		name string
		path string
	}{
		{"drain", "/v1/control/systems/sys_01KE5Q8600YP1F1M7WM20HANKA/drain"},
		{"pause", "/v1/control/systems/sys_01KE5Q8600YP1F1M7WM20HANKA/pause"},
	}

	for _, ep := range paths {
		for _, tc := range []struct {
			name string
			body string
		}{
			{"empty_body", ""},
			{"whitespace_body", "  \n\t "},
			{"empty_object", "{}"},
		} {
			t.Run(ep.name+"_"+tc.name, func(t *testing.T) {
				stub.lastSystemActionOpts = systemActionOptionsFromRequest(nil)
				req := httptest.NewRequest(http.MethodPost, ep.path, strings.NewReader(tc.body))
				req.Header.Set("Idempotency-Key", "k-"+ep.name+"-"+tc.name)
				if tc.body != "" {
					req.Header.Set("Content-Type", "application/json")
				}
				rec := httptest.NewRecorder()
				handler.ServeHTTP(rec, req)
				if rec.Code != http.StatusAccepted {
					t.Fatalf("status=%d body=%s; want 202", rec.Code, rec.Body.String())
				}
				got := stub.lastSystemActionOpts
				if got.Reason != "" || got.DeadlineSeconds != nil || got.Force != nil {
					t.Fatalf("expected empty options, got %+v", got)
				}
			})
		}
	}

	t.Run("drain_full_payload", func(t *testing.T) {
		body := `{"reason":"kernel upgrade","deadline_seconds":120,"force":true}`
		req := httptest.NewRequest(http.MethodPost, paths[0].path, strings.NewReader(body))
		req.Header.Set("Idempotency-Key", "k-drain-full")
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusAccepted {
			t.Fatalf("status=%d body=%s; want 202", rec.Code, rec.Body.String())
		}
		got := stub.lastSystemActionOpts
		if got.Reason != "kernel upgrade" || got.DeadlineSeconds == nil || *got.DeadlineSeconds != 120 || got.Force == nil || !*got.Force {
			t.Fatalf("decoded options=%+v", got)
		}
	})

	t.Run("pause_reason_payload", func(t *testing.T) {
		body := `{"reason":"planned reboot"}`
		req := httptest.NewRequest(http.MethodPost, paths[1].path, strings.NewReader(body))
		req.Header.Set("Idempotency-Key", "k-pause-reason")
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusAccepted {
			t.Fatalf("status=%d body=%s; want 202", rec.Code, rec.Body.String())
		}
		got := stub.lastSystemActionOpts
		if got.Reason != "planned reboot" || got.DeadlineSeconds != nil || got.Force != nil {
			t.Fatalf("decoded options=%+v", got)
		}
	})

	for _, tc := range []struct {
		name string
		body string
	}{
		{"unknown_field", `{"reason":"ok","bogus":1}`},
		{"null_body", `null`},
		{"array_body", `[]`},
		{"trailing_json", `{}{"force":true}`},
		{"malformed_json", `{"force":`},
	} {
		t.Run("reject_"+tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, paths[0].path, strings.NewReader(tc.body))
			req.Header.Set("Idempotency-Key", "k-bad-"+tc.name)
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("%s: status=%d body=%s; want 400", tc.name, rec.Code, rec.Body.String())
			}
		})
	}
}
