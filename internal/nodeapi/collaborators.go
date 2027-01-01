package nodeapi

import (
	"sync"
	"sync/atomic"
)

type budgetActionCursorState struct {
	mu     sync.Mutex
	cursor string
}

type settlementCounters struct {
	ok     atomic.Uint64
	errors atomic.Uint64
}

type credRevokeCounters struct {
	ok     atomic.Uint64
	errors atomic.Uint64
}

type enrollmentService struct {
	svc *Service
}

type credentialService struct {
	svc    *Service
	revoke credRevokeCounters
}

type attemptLifecycleService struct {
	svc *Service
}

type attemptQueryService struct {
	svc        *Service
	settlement settlementCounters
}

type reconciliationService struct {
	svc          *Service
	budgetAction budgetActionCursorState
}

type drainReconciliationService struct {
	svc                *Service
	drainingIndexReady atomic.Bool
}

func (s *Service) initCollaborators() {
	s.enrollmentService = enrollmentService{svc: s}
	s.credentialService = credentialService{svc: s}
	s.attemptLifecycleService = attemptLifecycleService{svc: s}
	s.attemptQueryService = attemptQueryService{svc: s}
	s.reconciliationService = reconciliationService{svc: s}
	s.drainReconciliationService.svc = s
}
