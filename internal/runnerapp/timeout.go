package runnerapp

import (
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/runtime"
)

// nodeClientRequestTimeout derives the NodeClient call budget from Class-C
// RuntimePolicy timers. Single-endpoint configurations retain the full
// RunningLeaseTTLMs timeout without artificial truncation; multi-endpoint
// configurations bound the outer call budget to the self-fence window
// (RunningLeaseTTLMs - SelfFenceMarginMs) while NodeClient subdivides that
// budget across remaining endpoints so a stalled primary fails over before
// self-fencing without starving healthy secondary calls when
// FailoverBudgetMs or HeartbeatIntervalMs are smaller than the lease TTL.
func nodeClientRequestTimeout(policy runtime.RuntimePolicy, endpointCount int) time.Duration {
	lease := time.Duration(policy.RunningLeaseTTLMs) * time.Millisecond
	if endpointCount <= 1 {
		return lease
	}
	margin := time.Duration(policy.SelfFenceMarginMs) * time.Millisecond
	if margin > 0 && margin < lease {
		return lease - margin
	}
	return lease
}
