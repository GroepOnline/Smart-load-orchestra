package otlpgateway

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

var (
	benchStr    string
	benchBool   bool
	benchMap    map[string]any
	benchBytes  []byte
	benchLogs   []normalizedLog
	benchEvents []normalizedEvent
	benchItems  []workItem
)

type noopHTTPDoer struct{}

func (noopHTTPDoer) Do(*http.Request) (*http.Response, error) {
	return &http.Response{
		StatusCode: http.StatusAccepted,
		Body:       io.NopCloser(strings.NewReader("")),
		Header:     make(http.Header),
	}, nil
}

func BenchmarkScrubText(b *testing.B) {
	cases := []struct {
		name string
		in   string
	}{
		{"CleanShort", "pod_connection_confirmed"},
		{"CleanLong", "dispatched job job_01JXYZ1234567890 to pool eu-west-1a in 14ms with status accepted and 0 retries"},
		{"WithLANIdent", "worker failed on hostname=secret-node-01.lan room=rack-4a during sync"},
		{"WithMAC", "observed device aa:bb:cc:dd:ee:ff disconnecting from bridge"},
		{"WithIPv4", "upstream timeout talking to 192.168.10.42 after 1500ms"},
		{"WithEmail", "notification bounce for operator alice.smith@example.com"},
		{
			"WithBearerSecret",
			strings.Join([]string{
				"Authorization:",
				"Bearer",
				strings.Join([]string{"synthetic-header-001", "payload", "sig"}, "."),
				"api_key=" + "synthetic-val1",
			}, " "),
		},
		{"WithMixedPII", "failure for aa:bb:cc:dd:ee:ff at 192.168.1.42 alice@example.com host=box-9.lan"},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				benchStr = ScrubText(tc.in)
			}
		})
	}
}

func BenchmarkScrubMap(b *testing.B) {
	cleanFlat := map[string]any{
		"service.name":                "Smart-load-orchestra",
		"deployment.environment.name": "production",
		"http.method":                 "POST",
		"http.route":                  "/v1/jobs",
		"http.status_code":            202,
		"duration_ms":                 14,
	}
	cleanNested := map[string]any{
		"service.name": "spoor",
		"http.route":   "/v1/events",
		"meta": map[string]any{
			"region":  "eu-west-1",
			"attempt": 1,
			"tags":    []any{"live", "parity", "v1"},
		},
	}
	withForbidden := map[string]any{
		"service.name":    "chefgroep-auth",
		"http.method":     "POST",
		"mac":             "aa:bb:cc:dd:ee:ff",
		"X-Forwarded-For": "10.0.0.5",
		"api_key":         "secret-token-value",
		"hostname":        "secret-host.lan",
	}
	withDirtyVals := map[string]any{
		"service.name": "chefgroep-status",
		"message":      "client 192.168.1.42 failed for alice@example.com",
		"detail":       "Authorization: Bearer tok-abc-123456",
		"nested": map[string]any{
			"note": "device aa:bb:cc:dd:ee:ff on host=edge-1.lan",
		},
	}

	b.Run("CleanFlat", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			benchMap = ScrubMap(cleanFlat)
		}
	})
	b.Run("CleanNested", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			benchMap = ScrubMap(cleanNested)
		}
	})
	b.Run("WithForbiddenKeys", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			benchMap = ScrubMap(withForbidden)
		}
	})
	b.Run("WithDirtyValues", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			benchMap = ScrubMap(withDirtyVals)
		}
	})
}

func BenchmarkIsForbiddenKey(b *testing.B) {
	cases := []struct {
		name string
		key  string
	}{
		{"CleanCanonical", "duration_ms"},
		{"CleanDotted", "deployment.environment.name"},
		{"ForbiddenPII", "X-Forwarded-For"},
		{"ForbiddenSecretMixedCase", "Authorization-Token"},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				benchBool = IsForbiddenKey(tc.key)
			}
		})
	}
}

func BenchmarkNormalizeServiceName(b *testing.B) {
	cases := []struct {
		name string
		in   string
	}{
		{"Canonical", "Smart-load-orchestra"},
		{"AliasLower", "chef-server"},
		{"AliasMixedWhitespace", "  CHEF-RUNNER  "},
		{"UnknownClean", "custom-telemetry-worker"},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				benchStr = NormalizeServiceName(tc.in)
			}
		})
	}
}

func BenchmarkNormalizeEnvironment(b *testing.B) {
	cases := []struct {
		name string
		in   string
	}{
		{"Canonical", "production"},
		{"AliasMixedWhitespace", "  Staging  "},
		{"Unknown", "qa-canary"},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				benchStr = NormalizeEnvironment(tc.in)
			}
		})
	}
}

func BenchmarkDecodeEventBatch(b *testing.B) {
	singleClean := []byte(`{"service":"spoor","environment":"production","event":"pod_connection_confirmed","distinct_id":"svc-spoor","timestamp":"2026-01-15T12:00:00Z","trace_id":"0123456789abcdef0123456789abcdef","span_id":"0123456789abcdef","properties":{"http.route":"/v1/events","status_code":200,"region":"eu-west-1"}}`)
	batchMixed := []byte(`{"events":[
		{"service":"chef-server","environment":"production","event":"job_dispatched","timestamp":"2026-01-15T12:00:00Z","trace_id":"0123456789abcdef0123456789abcdef","span_id":"0123456789abcdef","properties":{"pool":"eu-1","latency_ms":12,"mac":"aa:bb:cc:dd:ee:ff"}},
		{"service":"chefgroep-auth","environment":"development","event":"token_issued","timestamp":"2026-01-15T12:00:01Z","properties":{"client":"web","note":"from 192.168.1.42 alice@example.com"}},
		{"service":"chef-hub","environment":"staging","event":"mcp_tool_called","timestamp":"2026-01-15T12:00:02Z","properties":{"tool":"list_repos","duration_ms":45}}
	]}`)

	b.Run("SingleClean", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			ev, err := decodeEventBatch(singleClean)
			if err != nil {
				b.Fatal(err)
			}
			benchEvents = ev
		}
	})
	b.Run("BatchMixedPII", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			ev, err := decodeEventBatch(batchMixed)
			if err != nil {
				b.Fatal(err)
			}
			benchEvents = ev
		}
	})
}

func makeBenchOTLPLogsRequest(dirty bool) otlpLogsRequest {
	msg := "request completed cleanly in 8ms"
	attrKey := "http.route"
	attrVal := "/v1/jobs"
	if dirty {
		msg = "failure for aa:bb:cc:dd:ee:ff at 192.168.1.42 alice@example.com"
		attrKey = "hostname"
		attrVal = "secret-host.lan"
	}
	raw := map[string]any{
		"resourceLogs": []map[string]any{{
			"resource": map[string]any{
				"attributes": []map[string]any{
					{"key": "service.name", "value": map[string]any{"stringValue": "Smart-load-orchestra"}},
					{"key": "deployment.environment.name", "value": map[string]any{"stringValue": "production"}},
					{"key": "service.version", "value": map[string]any{"stringValue": "1.2.3"}},
				},
			},
			"scopeLogs": []map[string]any{{
				"logRecords": []map[string]any{
					{
						"timeUnixNano":   "1735680000000000000",
						"severityNumber": 9,
						"severityText":   "INFO",
						"traceId":        "0123456789abcdef0123456789abcdef",
						"spanId":         "0123456789abcdef",
						"body":           map[string]any{"stringValue": msg},
						"attributes": []map[string]any{
							{"key": "event.name", "value": map[string]any{"stringValue": "job_completed"}},
							{"key": attrKey, "value": map[string]any{"stringValue": attrVal}},
							{"key": "http.method", "value": map[string]any{"stringValue": "POST"}},
							{"key": "duration_ms", "value": map[string]any{"intValue": 8}},
						},
					},
					{
						"timeUnixNano":   "1735680001000000000",
						"severityNumber": 17,
						"severityText":   "ERROR",
						"traceId":        "fedcba9876543210fedcba9876543210",
						"spanId":         "fedcba9876543210",
						"body":           map[string]any{"stringValue": msg},
						"attributes": []map[string]any{
							{"key": "event.name", "value": map[string]any{"stringValue": "job_failed"}},
							{"key": attrKey, "value": map[string]any{"stringValue": attrVal}},
							{"key": "http.method", "value": map[string]any{"stringValue": "POST"}},
						},
					},
				},
			}},
		}},
	}
	b, _ := json.Marshal(raw)
	var req otlpLogsRequest
	_ = json.Unmarshal(b, &req)
	return req
}

func BenchmarkExtractNormalizedLogs(b *testing.B) {
	cleanReq := makeBenchOTLPLogsRequest(false)
	dirtyReq := makeBenchOTLPLogsRequest(true)

	b.Run("CleanBatch", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			benchLogs = extractNormalizedLogs(cleanReq)
		}
	})
	b.Run("MixedPIIBatch", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			benchLogs = extractNormalizedLogs(dirtyReq)
		}
	})
}

func BenchmarkScrubRawOTLPJSON(b *testing.B) {
	cleanJSON := []byte(`{"resourceSpans":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"spoor"}}]},"scopeSpans":[{"spans":[{"name":"GET /v1/events","traceId":"0123456789abcdef0123456789abcdef"}]}]}]}`)
	dirtyJSON := []byte(`{"resourceSpans":[{"resource":{"attributes":[{"key":"hostname","value":{"stringValue":"edge-1.lan"}}]},"scopeSpans":[{"spans":[{"name":"client 192.168.1.42 alice@example.com","mac":"aa:bb:cc:dd:ee:ff"}]}]}]}`)

	b.Run("Clean", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			benchBytes = scrubRawOTLPJSON(cleanJSON)
		}
	})
	b.Run("Dirty", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			benchBytes = scrubRawOTLPJSON(dirtyJSON)
		}
	})
}

func BenchmarkExportersSerialization(b *testing.B) {
	rec := normalizedLog{
		Service:        "Smart-load-orchestra",
		Environment:    "production",
		Version:        "1.2.3",
		Timestamp:      time.Date(2026, 1, 15, 12, 0, 0, 0, time.UTC),
		SeverityNumber: 17,
		SeverityText:   "ERROR",
		Message:        "downstream dispatch timeout",
		EventName:      "dispatch_timeout",
		TraceID:        "0123456789abcdef0123456789abcdef",
		SpanID:         "0123456789abcdef",
		Attributes: map[string]any{
			"service.name":                "Smart-load-orchestra",
			"deployment.environment.name": "production",
			"http.route":                  "/v1/jobs",
			"duration_ms":                 250,
		},
	}
	ev := normalizedEvent{
		Service:     "spoor",
		Environment: "production",
		Event:       "pod_connection_confirmed",
		Timestamp:   time.Date(2026, 1, 15, 12, 0, 0, 0, time.UTC),
		TraceID:     "0123456789abcdef0123456789abcdef",
		SpanID:      "0123456789abcdef",
		Properties: map[string]any{
			"http.route": "/v1/events",
			"region":     "eu-west-1",
		},
	}

	b.Run("BuildSentryEnvelope", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			out, err := buildSentryEnvelope("https://k1@sentry.example.test/101", rec)
			if err != nil {
				b.Fatal(err)
			}
			benchBytes = out
		}
	})

	exp := &fanoutExporters{
		client:            noopHTTPDoer{},
		timeout:           time.Second,
		ddAPIKey:          "dd-bench-key",
		ddIntakeURL:       "https://http-intake.logs.datadoghq.eu/api/v2/logs",
		posthogProdKey:    "ph-bench-key",
		posthogCaptureURL: "https://eu.i.posthog.com/capture/",
		metrics:           NewMetrics(),
	}
	ctx := context.Background()

	b.Run("SendDatadogLog", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			benchBool = exp.sendDatadogLog(ctx, rec)
		}
	})
	b.Run("SendPostHogEvent", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			benchBool = exp.sendPostHogEvent(ctx, "ph-bench-key", ev)
		}
	})
}

func BenchmarkSpilloverAppendDrain(b *testing.B) {
	item := workItem{
		Kind:    workKindEvent,
		Service: "spoor",
		Event: &normalizedEvent{
			Service:     "spoor",
			Environment: "production",
			Event:       "pod_connection_confirmed",
			Timestamp:   time.Date(2026, 1, 15, 12, 0, 0, 0, time.UTC),
			TraceID:     "0123456789abcdef0123456789abcdef",
			Properties: map[string]any{
				"http.route": "/v1/events",
				"region":     "eu-west-1",
			},
		},
	}

	b.Run("Append", func(b *testing.B) {
		dir := b.TempDir()
		buf, err := newSegmentedSpilloverBuffer(dir, 512<<20, 16<<20, nil)
		if err != nil {
			b.Fatal(err)
		}
		b.Cleanup(buf.Close)
		b.ReportAllocs()
		for b.Loop() {
			benchBool = buf.Append(item)
		}
	})

	b.Run("AppendAndDrainBatch16", func(b *testing.B) {
		dir := b.TempDir()
		buf, err := newSegmentedSpilloverBuffer(dir, 64<<20, 1<<20, nil)
		if err != nil {
			b.Fatal(err)
		}
		b.Cleanup(buf.Close)
		b.ReportAllocs()
		for b.Loop() {
			for range 16 {
				buf.Append(item)
			}
			benchItems = buf.Drain(16)
		}
	})
}
