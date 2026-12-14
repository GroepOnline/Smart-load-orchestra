package runtime

import (
	"errors"
	"strings"
	"testing"
)

func validPolicy() RuntimePolicy {
	return RuntimePolicy{
		HeartbeatIntervalMs:   5000,
		AcceptTTLMs:           20000,
		RunningLeaseTTLMs:     45000,
		ReaperIntervalMs:      5000,
		FailoverBudgetMs:      15000,
		SelfFenceMarginMs:     5000,
		OutputDrainTimeoutMs:  5000,
		OfflineLogBufferBytes: 1048576,
		NodeMaxResponseBytes:  65536,
	}
}

func TestRuntimePolicyValidate(t *testing.T) {
	if err := validPolicy().Validate(); err != nil {
		t.Fatalf("valid policy rejected: %v", err)
	}
}

func TestRuntimePolicyValidateViolations(t *testing.T) {
	for _, tt := range []struct {
		name    string
		mutate  func(*RuntimePolicy)
		wantSub string
	}{
		{"heartbeat zero", func(p *RuntimePolicy) { p.HeartbeatIntervalMs = 0 }, "heartbeat_interval_ms"},
		{"accept zero", func(p *RuntimePolicy) { p.AcceptTTLMs = 0 }, "accept_ttl_ms"},
		{"running zero", func(p *RuntimePolicy) { p.RunningLeaseTTLMs = 0 }, "running_lease_ttl_ms"},
		{"reaper zero", func(p *RuntimePolicy) { p.ReaperIntervalMs = 0 }, "reaper_interval_ms"},
		{"margin zero", func(p *RuntimePolicy) { p.SelfFenceMarginMs = 0 }, "self_fence_margin_ms"},
		{"output drain zero", func(p *RuntimePolicy) { p.OutputDrainTimeoutMs = 0 }, "output_drain_timeout_ms"},
		{"buffer zero", func(p *RuntimePolicy) { p.OfflineLogBufferBytes = 0 }, "offline_log_buffer_bytes"},
		{"node response zero", func(p *RuntimePolicy) { p.NodeMaxResponseBytes = 0 }, "node_max_response_bytes"},
		{"failover negative", func(p *RuntimePolicy) { p.FailoverBudgetMs = -1 }, "failover_budget_ms"},
		{"running lease invariant", func(p *RuntimePolicy) { p.RunningLeaseTTLMs = 29999 }, "running_lease_ttl_ms"},
		{"accept invariant", func(p *RuntimePolicy) { p.AcceptTTLMs = 19999 }, "accept_ttl_ms"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			p := validPolicy()
			tt.mutate(&p)
			err := p.Validate()
			if err == nil {
				t.Fatal("expected violation")
			}
			var pe *PolicyError
			if !errors.As(err, &pe) {
				t.Fatalf("error type %T; want *PolicyError", err)
			}
			if len(pe.Violations) == 0 {
				t.Fatal("empty violations")
			}
			found := false
			for _, v := range pe.Violations {
				if strings.Contains(v, tt.wantSub) {
					found = true
				}
			}
			if !found {
				t.Fatalf("violations %v; want one mentioning %q", pe.Violations, tt.wantSub)
			}
		})
	}
}

func TestRuntimePolicyValidateBoundaries(t *testing.T) {
	p := RuntimePolicy{
		HeartbeatIntervalMs:   100,
		AcceptTTLMs:           250, // == failover(100) + heartbeat(100) + 50? no: fb=100,hb=100 -> need >=200; use exact below
		RunningLeaseTTLMs:     400, // == 3*100 + 100
		ReaperIntervalMs:      1,
		FailoverBudgetMs:      100,
		SelfFenceMarginMs:     1,
		OutputDrainTimeoutMs:  1,
		OfflineLogBufferBytes: 1,
		NodeMaxResponseBytes:  4096,
	}
	p.AcceptTTLMs = p.FailoverBudgetMs + p.HeartbeatIntervalMs // exact boundary
	if err := p.Validate(); err != nil {
		t.Fatalf("boundary policy rejected: %v", err)
	}
	p.AcceptTTLMs--
	if err := p.Validate(); err == nil {
		t.Fatal("accept_ttl_ms one below invariant accepted")
	}
	p.AcceptTTLMs++
	p.RunningLeaseTTLMs-- // 399 < 3*100+100
	if err := p.Validate(); err == nil {
		t.Fatal("running_lease_ttl_ms one below invariant accepted")
	}
}

func TestRuntimePolicyMultipleViolations(t *testing.T) {
	err := RuntimePolicy{}.Validate()
	var pe *PolicyError
	if !errors.As(err, &pe) {
		t.Fatalf("error type %T; want *PolicyError", err)
	}
	if len(pe.Violations) < 6 {
		t.Fatalf("got %d violations; want all field minimums reported", len(pe.Violations))
	}
}
