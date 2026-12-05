package nodeapi

import (
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// TestConfigValidationRemainingLimits covers the Class-C log limits that
// Config.validate must reject when unset.
func TestConfigValidationRemainingLimits(t *testing.T) {
	base := Config{AcceptLeaseTTL: time.Second, RunningLeaseTTL: time.Second, IdempotencyInflightTTL: time.Second, IdempotencyDoneTTL: time.Second, IdempotencyTenant: "t", MaxBodyBytes: 1024, MaxLogMessages: 10, MaxLogMessageBytes: 100, MaxStoredLogLines: 100, LogRetentionTTL: time.Second}
	for name, mutate := range map[string]func(*Config){
		"accept ttl":            func(c *Config) { c.AcceptLeaseTTL = 0 },
		"max log messages":      func(c *Config) { c.MaxLogMessages = 0 },
		"max log message bytes": func(c *Config) { c.MaxLogMessageBytes = 0 },
		"max stored log lines":  func(c *Config) { c.MaxStoredLogLines = 0 },
		"log retention":         func(c *Config) { c.LogRetentionTTL = 0 },
	} {
		cfg := base
		mutate(&cfg)
		if err := cfg.validate(); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
}

// TestNewHandlerRejectsMissingDependencies covers the constructor guards.
func TestNewHandlerRejectsMissingDependencies(t *testing.T) {
	if _, err := NewHandler(nil, nil); err == nil {
		t.Fatal("nil service accepted")
	}
	if _, err := NewHandler(&Service{}, nil); err == nil {
		t.Fatal("nil authenticator accepted")
	}
}

// TestProblemAndBodyGuards covers the sanitizing problem writer, the JSON
// encode failure path and the injected body cap.
func TestProblemAndBodyGuards(t *testing.T) {
	rec := httptest.NewRecorder()
	writeJSON(rec, 200, make(chan int))
	if rec.Code != 500 {
		t.Fatalf("writeJSON marshal failure code=%d, want 500", rec.Code)
	}
	if body := rec.Body.String(); strings.Contains(body, "chan") || strings.Contains(body, "unsupported") {
		t.Fatalf("writeJSON marshal failure leaked detail: %q", body)
	}

	tr := &transport{svc: &Service{cfg: Config{MaxBodyBytes: 4}}}
	req := httptest.NewRequest("POST", "/", strings.NewReader("12345"))
	if _, err := tr.readBody(req); !errors.Is(err, ErrBadRequest) {
		t.Fatalf("oversize body err=%v, want ErrBadRequest", err)
	}
}
