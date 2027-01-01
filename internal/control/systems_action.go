package control

import (
	"fmt"
	"math"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

const (
	maxSystemActionReasonLen      = 512
	maxSystemDrainDeadlineSeconds = math.MaxInt64 / int64(time.Second)
)

// SystemActionOptions carries optional maintenance metadata and drain controls
// for PauseSystem and DrainSystem.
type SystemActionOptions struct {
	Reason          string
	DeadlineSeconds *int64
	Force           *bool
}

type normalizedSystemAction struct {
	reason          string
	deadlineSeconds *int64
	force           *bool
}

func normalizeSystemActionOptions(event domain.SystemEvent, actionOpts []SystemActionOptions) (normalizedSystemAction, error) {
	var out normalizedSystemAction
	if len(actionOpts) == 0 {
		return out, nil
	}
	if len(actionOpts) > 1 {
		return out, badRequest("at most one system action options payload may be supplied", nil)
	}
	opt := actionOpts[0]
	reason := strings.TrimSpace(opt.Reason)
	if utf8.RuneCountInString(reason) > maxSystemActionReasonLen {
		return out, badRequest(fmt.Sprintf("reason must be at most %d characters", maxSystemActionReasonLen), nil)
	}
	if event != domain.SystemDrain {
		if opt.DeadlineSeconds != nil {
			return out, badRequest("deadline_seconds is only supported for system drain", nil)
		}
		if opt.Force != nil {
			return out, badRequest("force is only supported for system drain", nil)
		}
	}
	if opt.DeadlineSeconds != nil {
		if *opt.DeadlineSeconds < 0 {
			return out, badRequest("deadline_seconds must be >= 0", nil)
		}
		if *opt.DeadlineSeconds > maxSystemDrainDeadlineSeconds {
			return out, badRequest("deadline_seconds exceeds supported range", nil)
		}
		sec := *opt.DeadlineSeconds
		out.deadlineSeconds = &sec
	}
	if opt.Force != nil {
		f := *opt.Force
		out.force = &f
	}
	out.reason = reason
	return out, nil
}

func applySystemActionMetadataForTransition(sys *domain.System, prevStatus domain.SystemStatus, event domain.SystemEvent, action normalizedSystemAction, now time.Time) {
	switch event {
	case domain.SystemPause:
		if action.reason != "" {
			r := action.reason
			sys.MaintenanceReason = &r
		}
	case domain.SystemDrain:
		escalating := prevStatus == domain.SystemDraining
		if action.reason != "" {
			r := action.reason
			sys.MaintenanceReason = &r
		} else if !escalating {
			sys.MaintenanceReason = nil
		}
		if action.force != nil {
			f := *action.force
			sys.DrainForce = &f
		} else if !escalating {
			sys.DrainForce = nil
		}
		if action.deadlineSeconds != nil {
			deadline := now.Add(time.Duration(*action.deadlineSeconds) * time.Second)
			sys.DrainDeadlineAt = &deadline
		} else if action.force != nil && *action.force {
			deadline := now
			sys.DrainDeadlineAt = &deadline
		} else if !escalating || action.force != nil {
			sys.DrainDeadlineAt = nil
		}
	case domain.SystemResume, domain.SystemRecover:
		sys.MaintenanceReason = nil
		sys.DrainDeadlineAt = nil
		sys.DrainForce = nil
	case domain.SystemApprove, domain.SystemReject, domain.SystemMarkUnhealth, domain.SystemDecommission:
		// Non-maintenance transitions preserve existing fields.
	}
}
