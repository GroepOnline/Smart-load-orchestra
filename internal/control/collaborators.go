package control

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
)

// Service is the transport-neutral Plane 1 Control Plane application service.
type Service struct {
	cfg  Config
	deps Dependencies

	ilbPolicyService
	approvalService
	approvalGateService
	catalogCRUDService
	jobLifecycleService
	jobAdmissionService
	jobRetryService
	jobGraphService
	jobMatrixService
	dispatchService
	schedulerService
	scheduleService
	ruleService
	systemService
	registrationLeaseService
	configPolicyService
	pricingService
	indexService
	eventTriggerService
	backlogService
}

// NewService validates cfg and deps and constructs a ready Control Plane Service.
func NewService(cfg Config, deps Dependencies) (*Service, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if err := deps.validate(); err != nil {
		return nil, err
	}
	if cfg.ILBAutoresearch.Enabled && deps.ILBPolicyOptimizer == nil {
		return nil, ErrILBPolicyOptimizerNotConfigured
	}
	sched, err := ilb.NewScheduler(cfg.ILBPolicy)
	if err != nil {
		return nil, fmt.Errorf("control: init ILB scheduler: %w", err)
	}
	s := &Service{cfg: cfg, deps: deps}
	s.initCollaborators()
	fallback := &ilbSchedulerState{active: sched, activeDigest: ilbPolicyDigest(sched.Policy())}
	s.ilbState.Store(fallback)
	s.hydrateILBStateOnStartup(context.Background())
	return s, nil
}

type ilbReplayExporterHolder struct {
	exporter ILBReplayExporter
}

type ilbPolicyService struct {
	svc            *Service
	ilbState       atomic.Pointer[ilbSchedulerState]
	ilbMu          sync.Mutex
	ilbSync        ilbSyncTracker
	ilbMetric      ilbTelemetryLimiter
	replayExporter atomic.Pointer[ilbReplayExporterHolder]
}

type approvalService struct {
	svc                      *Service
	approvalIndexBackfilled  atomic.Bool
	approvalStatusBackfilled atomic.Bool
}

type approvalGateService struct{ svc *Service }

type catalogCRUDService struct{ svc *Service }
type jobLifecycleService struct{ svc *Service }
type jobAdmissionService struct{ svc *Service }
type jobRetryService struct{ svc *Service }

type jobGraphService struct {
	svc             *Service
	depsSweepMu     sync.Mutex
	depsSweepCursor string
	depsLastSweep   time.Time
}

type jobMatrixService struct{ svc *Service }

type dispatchService struct{ svc *Service }

type schedulerService struct {
	svc                     *Service
	bufferedWaitSweepMu     sync.Mutex
	bufferedWaitSweepCursor string
	bufferedWaitLastSweep   time.Time
}

type scheduleService struct{ svc *Service }
type ruleService struct{ svc *Service }
type systemService struct{ svc *Service }
type registrationLeaseService struct{ svc *Service }
type configPolicyService struct{ svc *Service }
type pricingService struct{ svc *Service }
type indexService struct{ svc *Service }

type eventTriggerService struct {
	svc               *Service
	enabledIndexReady atomic.Bool
}

type backlogService struct {
	svc    *Service
	wakeCh chan struct{}
}

func (s *Service) initCollaborators() {
	s.ilbPolicyService = ilbPolicyService{svc: s}
	s.approvalService = approvalService{svc: s}
	s.approvalGateService = approvalGateService{svc: s}
	s.catalogCRUDService = catalogCRUDService{svc: s}
	s.jobLifecycleService = jobLifecycleService{svc: s}
	s.jobAdmissionService = jobAdmissionService{svc: s}
	s.jobRetryService = jobRetryService{svc: s}
	s.jobGraphService = jobGraphService{svc: s}
	s.jobMatrixService = jobMatrixService{svc: s}
	s.dispatchService = dispatchService{svc: s}
	s.schedulerService = schedulerService{svc: s}
	s.scheduleService = scheduleService{svc: s}
	s.ruleService = ruleService{svc: s}
	s.systemService = systemService{svc: s}
	s.registrationLeaseService = registrationLeaseService{svc: s}
	s.configPolicyService = configPolicyService{svc: s}
	s.pricingService = pricingService{svc: s}
	s.indexService = indexService{svc: s}
	s.eventTriggerService = eventTriggerService{svc: s}
	s.backlogService = backlogService{svc: s, wakeCh: make(chan struct{}, 1)}
}
