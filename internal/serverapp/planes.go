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
	tickInterval time.Duration
	tickBatch    int
	leaseWindow  time.Duration
}

type nodeReaperConfig struct {
	nodeReaperInterval  time.Duration
	nodeReaperBatchSize int
}

type controlMaintenanceConfig struct {
	controlMaintenanceInterval  time.Duration
	controlMaintenanceBatchSize int
}

type telemetryPlaneHandlers struct {
	telemetry             http.Handler
	telemetryScoped       http.Handler
	telemetryMCPForwarder mcpadapter.RequestFunc
	telemetryService      *telemetryapi.Service
}

type controlPlaneHandlers struct {
	control               http.Handler
	controlScoped         http.Handler
	controlMCPAuth        auth.Authenticator
	controlMCPCORS        mcpadapter.CORSConfig
	controlScopes         authz.ScopePolicy
	controlAudience       string
	mcp                   http.Handler
	controlService        *controlsvc.Service
	eventTriggerConsumer  *controlsvc.EventTriggerStreamConsumer
	controlBootstrapCheck observability.CheckFunc
	controlMigration      *legacyWorkflowConcurrencyMigration
	controlMaxPageLimit   int
	controlMaintenanceConfig
	schedule scheduleWorkerConfig
}

type authPlaneHandlers struct {
	denylist          *auth.RevocationDenylist
	revocationSyncer  *auth.RevocationSyncer
	revocationMetrics *auth.RevocationMetrics
	dpopMetrics       *auth.DPoPReplayMetrics
}

type retentionPlaneHandlers struct {
	retentionMetrics  *observability.RetentionMetrics
	retentionSweeper  *retention.Sweeper
	workerLeaseStore  workerlease.LeaseStore
	workerLeaseWindow time.Duration
}

type snapshotPlaneHandlers struct {
	snapshotEntityStore  snapshot.EntityReader
	snapshotSeqAllocator webhook.SequenceAllocator
	snapshotEmitter      *webhook.SnapshotEmitter
	snapshotCollector    func(context.Context) (any, error)
	snapshotPushInterval time.Duration
}

type planeHandlers struct {
	controlPlaneHandlers
	node        http.Handler
	nodeService *nodeapi.Service
	nodeReaperConfig
	telemetryPlaneHandlers
	protectedResource *mcpadapter.ProtectedResourceMetadataHandler
	lifecycleWebhook  http.Handler
	authPlaneHandlers
	retentionPlaneHandlers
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
			handler = unavailablePlaneHandler(plane)
		}
		mux.Handle("/v1/"+plane+"/", handler)
	}
	handlers.protectedResource.Mount(mux)
	return nil
}

func unavailablePlaneHandler(plane string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		problem.WriteForRequest(w, r, problem.Problem{
			Status: http.StatusServiceUnavailable,
			Title:  http.StatusText(http.StatusServiceUnavailable),
			Detail: fmt.Sprintf("%s plane module unavailable", plane),
			Code:   "ERR_SERVICE_UNAVAILABLE",
		})
	})
}

func defaultedControlPlaneConfigPath(controlConfig string) string {
	if controlConfig == "" {
		return "configs/control-plane.json"
	}
	return controlConfig
}
