package serverapp

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/authz"
	apicors "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/cors"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/problem"
	"github.com/GroepOnline/Smart-load-orchestra/internal/mcpadapter"
	"github.com/GroepOnline/Smart-load-orchestra/internal/nodeapi"
	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
	"github.com/GroepOnline/Smart-load-orchestra/internal/retention"
	"github.com/GroepOnline/Smart-load-orchestra/internal/snapshot"
	"github.com/GroepOnline/Smart-load-orchestra/internal/telemetryapi"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
	"github.com/GroepOnline/Smart-load-orchestra/internal/workerlease"
)

type scheduleWorkerConfig struct {
	tickInterval, leaseWindow time.Duration
	tickBatch                 int
}

type nodeReaperConfig struct {
	nodeReaperInterval  time.Duration
	nodeReaperBatchSize int
}

type telemetryPlaneHandlers struct {
	telemetry, telemetryScoped http.Handler
	telemetryMCPForwarder      mcpadapter.RequestFunc
	telemetryService           *telemetryapi.Service
}

type authPlaneHandlers struct {
	denylist          *auth.RevocationDenylist
	revocationSyncer  *auth.RevocationSyncer
	revocationMetrics *auth.RevocationMetrics
	dpopMetrics       *auth.DPoPReplayMetrics
}

type controlMaintenanceHandlers struct {
	workerLeaseStore            workerlease.LeaseStore
	workerLeaseWindow           time.Duration
	workerLeaseMetrics          *workerlease.Metrics
	controlMigration            *legacyWorkflowConcurrencyMigration
	controlMaintenanceInterval  time.Duration
	controlMaintenanceBatchSize int
	controlMaxPageLimit         int
}

type snapshotPlaneHandlers struct {
	snapshotEntityStore  snapshot.EntityReader
	snapshotSeqAllocator webhook.SequenceAllocator
	snapshotEmitter      *webhook.SnapshotEmitter
	snapshotCollector    func(context.Context) (any, error)
	snapshotPushInterval time.Duration
}

type planeHandlers struct {
	control, controlScoped, mcp, node, lifecycleWebhook http.Handler
	controlMCPAuth                                      auth.Authenticator
	controlMCPCORS                                      mcpadapter.CORSConfig
	apiCORS                                             apicors.Config
	controlScopes                                       authz.ScopePolicy
	controlAudience                                     string
	telemetryPlaneHandlers
	protectedResource *mcpadapter.ProtectedResourceMetadataHandler
	authPlaneHandlers
	retentionMetrics      *observability.RetentionMetrics
	retentionSweeper      *retention.Sweeper
	controlService        *controlsvc.Service
	eventTriggerConsumer  *controlsvc.EventTriggerStreamConsumer
	controlBootstrapCheck observability.CheckFunc
	controlMaintenanceHandlers
	schedule    scheduleWorkerConfig
	nodeService *nodeapi.Service
	nodeReaperConfig
	snapshotPlaneHandlers
	closers []io.Closer
}

func (h planeHandlers) Close() {
	for _, c := range h.closers {
		if c != nil {
			_ = c.Close()
		}
	}
}

// mountPlanes wires only the selected plane subtrees into mux. Unselected
// planes have no route at all; selected planes without a registered module fail
// closed inside their own audience prefix rather than falling through to another
// plane.
func mountPlanes(mux *http.ServeMux, planes []string, handlers planeHandlers) error {
	if err := domain.ValidatePlanes(planes); err != nil {
		return err
	}
	apiCORSMiddleware, err := apicors.NewMiddleware(handlers.apiCORS)
	if err != nil {
		return err
	}
	for _, plane := range planes {
		var handler http.Handler
		switch plane {
		case "control":
			handler = handlers.control
			if handlers.mcp != nil {
				mux.Handle("/mcp", handlers.mcp)
			}
		case "node":
			handler = handlers.node
		case "telemetry":
			handler = handlers.telemetry
		default:
			return fmt.Errorf("unknown plane %q", plane)
		}
		if handler == nil {
			handler = problem.UnavailableHandler(fmt.Sprintf("%s plane module unavailable", plane))
		}
		if plane == domain.Control || plane == domain.Telemetry {
			handler = apiCORSMiddleware(handler)
		}
		mux.Handle("/v1/"+plane+"/", handler)
	}
	handlers.protectedResource.Mount(mux)
	return nil
}

func defaultedControlPlaneConfigPath(controlConfig string) string {
	if controlConfig == "" {
		return "configs/control-plane.json"
	}
	return controlConfig
}
