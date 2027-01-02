package otlpgateway

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
)

type parsedSentryDSN struct {
	dsn         string
	envelopeURL string
	authHeader  string
}

func parseSentryDSN(raw string) (parsedSentryDSN, error) {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return parsedSentryDSN{}, fmt.Errorf("malformed URL: %w", err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return parsedSentryDSN{}, fmt.Errorf("scheme must be http or https")
	}
	if u.User == nil || u.User.Username() == "" {
		return parsedSentryDSN{}, fmt.Errorf("missing public key in DSN")
	}
	projectID := strings.Trim(u.Path, "/")
	if projectID == "" {
		return parsedSentryDSN{}, fmt.Errorf("missing project ID in DSN")
	}
	if _, err := strconv.ParseInt(projectID, 10, 64); err != nil {
		return parsedSentryDSN{}, fmt.Errorf("project ID must be numeric")
	}
	key := u.User.Username()
	envelopeURL := fmt.Sprintf("%s://%s/api/%s/envelope/", u.Scheme, u.Host, projectID)
	authHeader := fmt.Sprintf("Sentry sentry_version=7, sentry_client=chef-otlp-gateway/1.0, sentry_key=%s", key)
	return parsedSentryDSN{
		dsn:         raw,
		envelopeURL: envelopeURL,
		authHeader:  authHeader,
	}, nil
}

type sentryRouter struct {
	projects map[string]parsedSentryDSN
	client   observability.Doer
	timeout  time.Duration
}

func newSentryRouter(cfg SentryConfig, client observability.Doer, timeout time.Duration) (*sentryRouter, error) {
	projects := make(map[string]parsedSentryDSN, len(cfg.ProjectDSNs))
	for slug, raw := range cfg.ProjectDSNs {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			continue
		}
		parsed, err := parseSentryDSN(trimmed)
		if err != nil {
			return nil, err
		}
		projects[slug] = parsed
	}
	if len(projects) == 0 {
		return nil, nil
	}
	return &sentryRouter{
		projects: projects,
		client:   client,
		timeout:  timeout,
	}, nil
}

func (s *sentryRouter) send(ctx context.Context, rec normalizedLog) bool {
	if s == nil {
		return false
	}
	project := SentryProjectForService(rec.Service)
	target, ok := s.projects[project]
	if !ok {
		return false
	}
	envelope, err := buildSentryEnvelope(target.dsn, rec)
	if err != nil {
		return false
	}
	reqCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, target.envelopeURL, bytes.NewReader(envelope))
	if err != nil {
		return false
	}
	req.Header.Set("Content-Type", "application/x-sentry-envelope")
	req.Header.Set("X-Sentry-Auth", target.authHeader)
	res, err := s.client.Do(req)
	if err != nil {
		return false
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, 4096))
	_ = res.Body.Close()
	return res.StatusCode >= 200 && res.StatusCode < 300
}

var sentryItemHeaderLine = []byte("{\"type\":\"event\",\"content_type\":\"application/json\"}\n")

type sentryEnvelopeHeader struct {
	EventID string `json:"event_id"`
	SentAt  string `json:"sent_at"`
	DSN     string `json:"dsn"`
}

type sentryMessage struct {
	Formatted string `json:"formatted"`
}

type sentryTags struct {
	Service     string `json:"service"`
	Environment string `json:"environment"`
	TraceID     string `json:"trace_id,omitempty"`
	SpanID      string `json:"span_id,omitempty"`
}

type sentryTraceContext struct {
	TraceID string `json:"trace_id"`
	SpanID  string `json:"span_id"`
}

type sentryContexts struct {
	Trace sentryTraceContext `json:"trace"`
}

type sentryEventPayload struct {
	EventID     string          `json:"event_id"`
	Timestamp   string          `json:"timestamp"`
	Platform    string          `json:"platform"`
	Level       string          `json:"level"`
	Environment string          `json:"environment"`
	Message     sentryMessage   `json:"message"`
	Tags        sentryTags      `json:"tags"`
	Extra       map[string]any  `json:"extra"`
	Contexts    *sentryContexts `json:"contexts,omitempty"`
}

func buildSentryEnvelope(dsn string, rec normalizedLog) ([]byte, error) {
	eventID := randomHex16()
	now := clock.NowUTC().Format(time.RFC3339)

	var buf bytes.Buffer
	buf.Grow(512)
	enc := json.NewEncoder(&buf)
	if err := enc.Encode(sentryEnvelopeHeader{
		EventID: eventID,
		SentAt:  now,
		DSN:     dsn,
	}); err != nil {
		return nil, err
	}
	buf.Write(sentryItemHeaderLine)

	payload := sentryEventPayload{
		EventID:     eventID,
		Timestamp:   rec.Timestamp.UTC().Format(time.RFC3339),
		Platform:    "other",
		Level:       "error",
		Environment: rec.Environment,
		Message:     sentryMessage{Formatted: rec.Message},
		Tags: sentryTags{
			Service:     rec.Service,
			Environment: rec.Environment,
			TraceID:     rec.TraceID,
			SpanID:      rec.SpanID,
		},
		Extra: rec.Attributes,
	}
	if rec.TraceID != "" {
		payload.Contexts = &sentryContexts{
			Trace: sentryTraceContext{
				TraceID: rec.TraceID,
				SpanID:  rec.SpanID,
			},
		}
	}
	if err := enc.Encode(payload); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func randomHex16() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	var dst [32]byte
	hex.Encode(dst[:], b[:])
	return string(dst[:])
}
