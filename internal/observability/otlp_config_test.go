package observability

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestParseOTLPHeadersValid(t *testing.T) {
	cases := []struct {
		name string
		raw  string
		want map[string]string
	}{
		{
			name: "empty",
			raw:  "",
			want: nil,
		},
		{
			name: "whitespace and commas only",
			raw:  " , , \t , ",
			want: nil,
		},
		{
			name: "clickstack bearer with percent encoding and base64 plus",
			raw:  "Authorization=Bearer%20tok+en==, X-ClickStack-Tenant=eu-west,",
			want: map[string]string{
				"Authorization":       "Bearer tok+en==",
				"X-ClickStack-Tenant": "eu-west",
			},
		},
		{
			name: "datadog eu api key with trailing and duplicate commas",
			raw:  ",DD-API-KEY=dd_key_12345,,DD-OTLP-SOURCE=datadog,",
			want: map[string]string{
				"DD-API-KEY":     "dd_key_12345",
				"DD-OTLP-SOURCE": "datadog",
			},
		},
		{
			name: "percent encoded comma and equals in value",
			raw:  "X-Custom=a%2Cb%3Dc",
			want: map[string]string{
				"X-Custom": "a,b=c",
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ParseOTLPHeaders(tc.raw)
			if err != nil {
				t.Fatalf("ParseOTLPHeaders(%q) error = %v", tc.raw, err)
			}
			if len(got) != len(tc.want) {
				t.Fatalf("ParseOTLPHeaders(%q) = %v; want %v", tc.raw, got, tc.want)
			}
			for k, wantVal := range tc.want {
				if got[k] != wantVal {
					t.Errorf("header[%q] = %q; want %q", k, got[k], wantVal)
				}
			}
		})
	}
}

func TestParseOTLPHeadersInvalid(t *testing.T) {
	badInputs := []struct {
		name string
		raw  string
	}{
		{"missing equals", "Authorization"},
		{"empty key", "=value"},
		{"empty value", "DD-API-KEY="},
		{"whitespace value", "DD-API-KEY=   "},
		{"space in key", "Bad Key=val"},
		{"colon in key", "Bad:Key=val"},
		{"crlf in key", "Bad\r\nKey=val"},
		{"crlf in raw value", "DD-API-KEY=abc\r\nInjected: 1"},
		{"percent encoded crlf", "DD-API-KEY=abc%0d%0aInjected:%201"},
		{"nul byte in value", "DD-API-KEY=abc%00def"},
		{"invalid percent encoding", "DD-API-KEY=abc%ZZ"},
		{"forbidden host header", "Host=evil.example"},
		{"forbidden content-length", "Content-Length=10"},
		{"forbidden transfer-encoding", "Transfer-Encoding=chunked"},
		{"non-ascii decoded value", "X-Test=%ff"},
	}

	for _, tc := range badInputs {
		t.Run(tc.name, func(t *testing.T) {
			if got, err := ParseOTLPHeaders(tc.raw); err == nil {
				t.Errorf("ParseOTLPHeaders(%q) = %v; want error", tc.raw, got)
			}
		})
	}
}

func TestResolveOTLPEndpoint(t *testing.T) {
	t.Run("base endpoint appends default path", func(t *testing.T) {
		got, err := ResolveOTLPEndpoint("", "https://otlp.datadoghq.eu/", "/v1/traces")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got != "https://otlp.datadoghq.eu/v1/traces" {
			t.Errorf("got %q; want https://otlp.datadoghq.eu/v1/traces", got)
		}
	})

	t.Run("specific endpoint preserves custom path verbatim", func(t *testing.T) {
		got, err := ResolveOTLPEndpoint("https://clickstack.example/custom/otlp/traces", "https://ignored.example", "/v1/traces")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got != "https://clickstack.example/custom/otlp/traces" {
			t.Errorf("got %q; want custom path preserved", got)
		}
	})

	for _, bad := range []string{"", "ftp://bad.example", "https://", "https://bad host/v1/traces", "http://x\r\n/v1/traces"} {
		if _, err := ResolveOTLPEndpoint(bad, "", "/v1/traces"); err == nil {
			t.Errorf("ResolveOTLPEndpoint(%q) succeeded; want error", bad)
		}
	}
}

func TestExporterDeliversAuthHeadersAndCustomTracesEndpoint(t *testing.T) {
	var gotPath string
	var gotAuth string
	var gotDDKey string
	var gotContentType string
	done := make(chan struct{})

	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotAuth = r.Header.Get("Authorization")
		gotDDKey = r.Header.Get("DD-API-KEY")
		gotContentType = r.Header.Get("Content-Type")
		close(done)
		w.WriteHeader(http.StatusOK)
	}))
	defer collector.Close()

	exporter, err := NewExporter(ExporterConfig{
		Endpoint:       collector.URL,
		TracesEndpoint: collector.URL + "/custom/intake/traces",
		RawHeaders:     "Authorization=Bearer%20tok+123==,DD-API-KEY=dd-secret-key,",
		Headers:        map[string]string{"X-Extra": "ok"},
		Client:         collector.Client(),
		ServiceName:    "smart-load-orchestra",
		ServiceVersion: "1.0.0",
		ExportTimeout:  2 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	runTracedRequest(t, exporter, http.StatusOK, "")

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("collector did not receive span")
	}
	if err := exporter.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	if gotPath != "/custom/intake/traces" {
		t.Errorf("path = %q; want /custom/intake/traces", gotPath)
	}
	if gotAuth != "Bearer tok+123==" {
		t.Errorf("Authorization = %q; want Bearer tok+123==", gotAuth)
	}
	if gotDDKey != "dd-secret-key" {
		t.Errorf("DD-API-KEY = %q; want dd-secret-key", gotDDKey)
	}
	if gotContentType != "application/json" {
		t.Errorf("Content-Type = %q; want application/json", gotContentType)
	}
}

func TestNewExporterRejectsInvalidHeaders(t *testing.T) {
	client := roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, Header: http.Header{}}, nil
	})
	if _, err := NewExporter(ExporterConfig{
		Endpoint:      "https://collector.example",
		RawHeaders:    "DD-API-KEY=abc%0d%0aX-Injected:1",
		Client:        client,
		ExportTimeout: time.Second,
	}); err == nil {
		t.Error("expected error for CRLF in RawHeaders")
	}
	if _, err := NewExporter(ExporterConfig{
		Endpoint:      "https://collector.example",
		Headers:       map[string]string{"Bad Header": "v"},
		Client:        client,
		ExportTimeout: time.Second,
	}); err == nil {
		t.Error("expected error for invalid header name in Headers")
	}
	if _, err := NewExporter(ExporterConfig{
		Endpoint:      "https://collector.example",
		Headers:       map[string]string{"X-Test": "line1\nline2"},
		Client:        client,
		ExportTimeout: time.Second,
	}); err == nil {
		t.Error("expected error for CRLF in Headers value")
	}
}
