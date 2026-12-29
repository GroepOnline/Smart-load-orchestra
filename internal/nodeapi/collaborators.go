package nodeapi

import (
	"sync"
	"sync/atomic"
)

type attemptCoordinator struct {
	svc              *Service
	settlementOK     atomic.Uint64
	settlementErrors atomic.Uint64
}

type credentialCoordinator struct {
	svc              *Service
	credRevokeOK     atomic.Uint64
	credRevokeErrors atomic.Uint64
}

type budgetActionCoordinator struct {
	svc                *Service
	budgetActionMu     sync.Mutex
	budgetActionCursor string
}

type enrollmentCoordinator struct {
	svc *Service
}

type reconciliationCoordinator struct {
	svc *Service
}
