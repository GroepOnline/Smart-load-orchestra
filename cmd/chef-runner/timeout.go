package main

import (
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/runtime"
)

// nodeClientRequestTimeout derives the NodeClient call budget from Class-C
// RuntimePolicy timers. Single-endpoint configurations retain the full
// RunningLeaseTTLMs timeout without artificial truncation; multi-endpoint
// configurations cap the outer call budget at max(FailoverBudgetMs,
// HeartbeatIntervalMs) within RunningLeaseTTLMs so a stalled primary endpoint
// fails over well inside the running lease window.
func nodeClientRequestTimeout(policy runtime.RuntimePolicy, endpointCount int) time.Duration {
	lease := time.Duration(policy.RunningLeaseTTLMs) * time.Millisecond
	if endpointCount <= 1 {
		return lease
	}
	budget := time.Duration(policy.FailoverBudgetMs) * time.Millisecond
	hb := time.Duration(policy.HeartbeatIntervalMs) * time.Millisecond
	if hb > budget {
		budget = hb
	}
	if budget > 0 && budget < lease {
		return budget
	}
	return lease
}
