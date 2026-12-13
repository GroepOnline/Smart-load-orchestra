package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"

	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/nodeapi"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type planeHandlers struct {
	control                     http.Handler
	node                        http.Handler
	telemetry                   http.Handler
	controlService              *controlsvc.Service
	controlMigration            *legacyWorkflowConcurrencyMigration
	controlMaintenanceInterval  time.Duration
	controlMaintenanceBatchSize int
	nodeService                 *nodeapi.Service
	nodeReaperInterval          time.Duration
	nodeReaperBatchSize         int
	closers                     []io.Closer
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
	return nil
}

func unavailablePlaneHandler(plane string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/problem+json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"type":   "about:blank",
			"title":  "Service Unavailable",
			"status": http.StatusServiceUnavailable,
			"detail": "plane module unavailable",
			"plane":  plane,
		})
	})
}
