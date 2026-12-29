package control

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
)

type entityCRUDService struct {
	svc *Service
}

type jobService struct {
	svc *Service
}

type jobLifecycleService struct {
	svc *Service
}

type jobDependencyService struct {
	svc             *Service
	depsSweepMu     sync.Mutex
	depsSweepCursor string
	depsLastSweep   time.Time
}

type workflowConcurrencyService struct {
	svc *Service
}

type dispatchService struct {
	svc *Service
}

type approvalService struct {
	svc                      *Service
	approvalIndexBackfilled  atomic.Bool
	approvalStatusBackfilled atomic.Bool
}

type scheduleService struct {
	svc *Service
}

type schedulerService struct {
	svc                     *Service
	bufferedWaitSweepMu     sync.Mutex
	bufferedWaitSweepCursor string
	bufferedWaitLastSweep   time.Time
}

type ruleService struct {
	svc *Service
}

type systemService struct {
	svc *Service
}

type registrationLeaseService struct {
	svc *Service
}

type configPolicyService struct {
	svc *Service
}

type poolQuotaService struct {
	svc *Service
}

type ilbPricingService struct {
	svc       *Service
	ilbState  atomic.Pointer[ilbSchedulerState]
	ilbMu     sync.Mutex
	ilbShadow shadowCounters
}

// NewService validates cfg and deps and constructs a ready Control Plane Service.
func NewService(cfg Config, deps Dependencies) (*Service, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if err := deps.validate(); err != nil {
		return nil, err
	}
	sched, err := ilb.NewScheduler(cfg.ILBPolicy)
	if err != nil {
		return nil, fmt.Errorf("control: init ILB scheduler: %w", err)
	}
	svc := &Service{cfg: cfg, deps: deps}
	svc.entityCRUDService.svc = svc
	svc.jobService.svc = svc
	svc.jobLifecycleService.svc = svc
	svc.jobDependencyService.svc = svc
	svc.workflowConcurrencyService.svc = svc
	svc.dispatchService.svc = svc
	svc.approvalService.svc = svc
	svc.scheduleService.svc = svc
	svc.schedulerService.svc = svc
	svc.ruleService.svc = svc
	svc.systemService.svc = svc
	svc.registrationLeaseService.svc = svc
	svc.configPolicyService.svc = svc
	svc.poolQuotaService.svc = svc
	svc.ilbPricingService.svc = svc
	svc.ilbState.Store(&ilbSchedulerState{active: sched, activeDigest: ilbPolicyDigest(sched.Policy())})
	return svc, nil
}
