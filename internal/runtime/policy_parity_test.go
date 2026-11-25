package runtime

import (
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// The runner validates the Class-C timer fields a second time, in a struct of
// its own, because it must not depend on the control-plane entity envelope.
// Two validators over the same data can drift, so this test pins that they
// agree on every shared field: a policy the control plane accepts is accepted
// by the runner and vice versa. When a timer field is added to one struct and
// not the other, this test is the reminder.
func TestRuntimePolicyMatchesPlatformPolicy(t *testing.T) {
	controlPlane := func() *domain.PlatformPolicy {
		created := time.Date(2026, 11, 24, 0, 0, 0, 0, time.UTC)
		return &domain.PlatformPolicy{
			Envelope: domain.Envelope{
				ID:            "pol_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				SchemaVersion: domain.SchemaV1,
				Revision:      1,
				CreatedAt:     created,
				UpdatedAt:     created,
			},
			HeartbeatIntervalMs:   5000,
			AcceptTTLMs:           20000,
			RunningLeaseTTLMs:     45000,
			ReaperIntervalMs:      5000,
			FailoverBudgetMs:      15000,
			SelfFenceMarginMs:     5000,
			OfflineLogBufferBytes: 1048576,
			NodeJWTMaxTTLSec:      600,
			RunnerImageMaxAgeDays: 63,
			Limits:                []domain.Limit{{Name: "burst_body", Value: 104857600, Unit: "bytes"}},
			ControlEndpoints:      []string{},
			DispatchMode:          domain.DispatchShadow,
			DedupePolicy:          domain.DedupeNone,
		}
	}

	if err := validPolicy().Validate(); err != nil {
		t.Fatalf("runner policy rejected: %v", err)
	}
	if err := controlPlane().Validate(); err != nil {
		t.Fatalf("control-plane policy rejected: %v", err)
	}

	for _, tt := range []struct {
		name   string
		mutate func(*RuntimePolicy)
		apply  func(*domain.PlatformPolicy)
	}{
		{
			"heartbeat below minimum",
			func(p *RuntimePolicy) { p.HeartbeatIntervalMs = 0 },
			func(p *domain.PlatformPolicy) { p.HeartbeatIntervalMs = 0 },
		},
		{
			"accept below minimum",
			func(p *RuntimePolicy) { p.AcceptTTLMs = 0 },
			func(p *domain.PlatformPolicy) { p.AcceptTTLMs = 0 },
		},
		{
			"running below minimum",
			func(p *RuntimePolicy) { p.RunningLeaseTTLMs = 0 },
			func(p *domain.PlatformPolicy) { p.RunningLeaseTTLMs = 0 },
		},
		{
			"reaper below minimum",
			func(p *RuntimePolicy) { p.ReaperIntervalMs = 0 },
			func(p *domain.PlatformPolicy) { p.ReaperIntervalMs = 0 },
		},
		{
			"self fence margin below minimum",
			func(p *RuntimePolicy) { p.SelfFenceMarginMs = 0 },
			func(p *domain.PlatformPolicy) { p.SelfFenceMarginMs = 0 },
		},
		{
			"log buffer below minimum",
			func(p *RuntimePolicy) { p.OfflineLogBufferBytes = 0 },
			func(p *domain.PlatformPolicy) { p.OfflineLogBufferBytes = 0 },
		},
		{
			"negative failover budget",
			func(p *RuntimePolicy) { p.FailoverBudgetMs = -1 },
			func(p *domain.PlatformPolicy) { p.FailoverBudgetMs = -1 },
		},
		{
			"accept one below the invariant",
			func(p *RuntimePolicy) { p.AcceptTTLMs = 19999 },
			func(p *domain.PlatformPolicy) { p.AcceptTTLMs = 19999 },
		},
		{
			"accept exactly at the invariant",
			func(p *RuntimePolicy) { p.AcceptTTLMs = 20000 },
			func(p *domain.PlatformPolicy) { p.AcceptTTLMs = 20000 },
		},
		{
			"running one below the invariant",
			func(p *RuntimePolicy) { p.RunningLeaseTTLMs = 29999 },
			func(p *domain.PlatformPolicy) { p.RunningLeaseTTLMs = 29999 },
		},
		{
			"running exactly at the invariant",
			func(p *RuntimePolicy) { p.RunningLeaseTTLMs = 30000 },
			func(p *domain.PlatformPolicy) { p.RunningLeaseTTLMs = 30000 },
		},
		{
			"running just above three heartbeats",
			func(p *RuntimePolicy) { p.RunningLeaseTTLMs = 30002 },
			func(p *domain.PlatformPolicy) { p.RunningLeaseTTLMs = 30002 },
		},
		{
			"failover larger than the lease",
			func(p *RuntimePolicy) { p.FailoverBudgetMs = 60000 },
			func(p *domain.PlatformPolicy) { p.FailoverBudgetMs = 60000 },
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			runnerPolicy := validPolicy()
			tt.mutate(&runnerPolicy)
			planePolicy := controlPlane()
			tt.apply(planePolicy)

			runnerErr := runnerPolicy.Validate()
			planeErr := planePolicy.Validate()
			if (runnerErr == nil) != (planeErr == nil) {
				t.Fatalf("validators disagree: runner=%v control plane=%v", runnerErr, planeErr)
			}
		})
	}
}
