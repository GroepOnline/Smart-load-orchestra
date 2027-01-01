//go:build linux

package runtime

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"syscall"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
	"github.com/GroepOnline/Smart-load-orchestra/internal/runtime/mobypod"
	"github.com/GroepOnline/Smart-load-orchestra/internal/runtime/mobysidecar"
	"github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/client"
)

// Class A Moby container label keys identifying chef-runner attempt containers and owner metadata.
// source: https://docs.docker.com/engine/manage-resources/labels/
// checked: 2027-01-01
const (
	mobyLabelAttemptID     = "chefgroep.attempt_id"
	mobyLabelIsolation     = "chefgroep.isolation"
	mobyLabelSystemID      = "chefgroep.system_id"
	mobyLabelRunnerPID     = "chefgroep.runner_pid"
	mobyLabelRunnerStartID = "chefgroep.runner_start_id"
)

// isProcessAlive reports whether pid refers to a live process on this host
// using POSIX kill(pid, 0) liveness probing.
func isProcessAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	err := syscall.Kill(pid, 0)
	return err == nil || errors.Is(err, syscall.EPERM)
}

// parseProcStatStartTime extracts field 22 (starttime in clock ticks since boot)
// from a Linux /proc/<pid>/stat line, safely handling spaces or parentheses in comm.
func parseProcStatStartTime(raw string) (string, bool) {
	endComm := strings.LastIndexByte(raw, ')')
	if endComm < 0 || endComm+1 >= len(raw) {
		return "", false
	}
	fields := strings.Fields(raw[endComm+1:])
	// After ") ", field 3 (state) is index 0, so field 22 (starttime) is index 19.
	if len(fields) <= 19 || fields[19] == "" {
		return "", false
	}
	return fields[19], true
}

// readProcessStartID returns a boot-scoped process identity ("<boot_id>:<starttime>")
// for pid on Linux so reused PIDs after wraparound or host reboot are distinguished
// from the original owner process.
func readProcessStartID(pid int) (string, bool) {
	if pid <= 0 {
		return "", false
	}
	statBytes, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat")
	if err != nil {
		return "", false
	}
	startTime, ok := parseProcStatStartTime(string(statBytes))
	if !ok {
		return "", false
	}
	bootBytes, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err == nil {
		if bootID := strings.TrimSpace(string(bootBytes)); bootID != "" {
			return bootID + ":" + startTime, true
		}
	}
	return startTime, true
}

func (d *MobyRootlessDriver) checkPIDAlive(pid int) bool {
	if d != nil && d.pidAlive != nil {
		return d.pidAlive(pid)
	}
	return isProcessAlive(pid)
}

func (d *MobyRootlessDriver) processStartID(pid int) (string, bool) {
	if d != nil && d.pidStartID != nil {
		return d.pidStartID(pid)
	}
	return readProcessStartID(pid)
}

// SweepOrphanContainers lists all containers labeled with
// chefgroep.isolation=moby-rootless and chefgroep.attempt_id, checks
// chefgroep.system_id and chefgroep.runner_pid ownership metadata, and
// force-removes containers whose owner runner process is no longer live.
func (d *MobyRootlessDriver) SweepOrphanContainers(ctx context.Context) (BoundaryReport, error) {
	report := BoundaryReport{Boundary: observability.OrphanBoundaryContainers}
	if d == nil || d.api == nil {
		return report, nil
	}
	if err := ctx.Err(); err != nil {
		report.Failed = 1
		report.Err = fmt.Errorf("runtime: sweep orphan moby containers: %w", err)
		return report, report.Err
	}
	filters := make(client.Filters)
	filters.Add("label", mobyLabelIsolation+"="+string(domain.AdapterMobyRootless))
	filters.Add("label", mobyLabelAttemptID)

	res, err := d.api.ContainerList(ctx, client.ContainerListOptions{
		All:     true,
		Filters: filters,
	})
	if err != nil {
		report.Failed = 1
		report.Err = fmt.Errorf("runtime: list orphan moby containers: %w", err)
		return report, report.Err
	}

	var deadOrphans []container.Summary
	for _, ctr := range res.Items {
		if !isMobyAttemptContainer(ctr.Labels) {
			continue
		}
		if !d.isOrphanContainerOwnerDead(ctr.Labels) {
			report.Skipped++
			continue
		}
		deadOrphans = append(deadOrphans, ctr)
	}
	slices.SortStableFunc(deadOrphans, func(a, b container.Summary) int {
		return cmp.Compare(mobypod.RoleRemovalRank(a.Labels[mobypod.LabelPodRole]), mobypod.RoleRemovalRank(b.Labels[mobypod.LabelPodRole]))
	})

	var errs []error
	for _, ctr := range deadOrphans {
		if err := ctx.Err(); err != nil {
			report.Failed++
			errs = append(errs, fmt.Errorf("runtime: sweep orphan moby containers aborted: %w", err))
			break
		}
		_, rmErr := d.api.ContainerRemove(ctx, ctr.ID, client.ContainerRemoveOptions{
			Force:         true,
			RemoveVolumes: true,
		})
		if rmErr != nil && !errdefs.IsNotFound(rmErr) {
			report.Failed++
			errs = append(errs, fmt.Errorf("runtime: remove orphan moby container %q: %w", ctr.ID, rmErr))
			continue
		}
		report.Reaped++
	}
	netReaped, netSkipped, netFailed, netErrs := mobysidecar.SweepOrphanNetworks(ctx, d.api, filters, isMobyAttemptContainer, d.isOrphanContainerOwnerDead)
	report.Reaped += netReaped
	report.Skipped += netSkipped
	report.Failed += netFailed
	errs = append(errs, netErrs...)
	report.Err = errors.Join(errs...)
	return report, report.Err
}

func isMobyAttemptContainer(labels map[string]string) bool {
	if len(labels) == 0 {
		return false
	}
	if labels[mobyLabelIsolation] != string(domain.AdapterMobyRootless) {
		return false
	}
	return strings.TrimSpace(labels[mobyLabelAttemptID]) != ""
}

func (d *MobyRootlessDriver) isOrphanContainerOwnerDead(labels map[string]string) bool {
	if ctrSysID := strings.TrimSpace(labels[mobyLabelSystemID]); ctrSysID != "" && (d.systemID == "" || ctrSysID != d.systemID) {
		return false
	}
	pidRaw := strings.TrimSpace(labels[mobyLabelRunnerPID])
	if pidRaw == "" {
		return false
	}
	pid, err := strconv.Atoi(pidRaw)
	if err != nil || pid <= 0 {
		return false
	}
	if !d.checkPIDAlive(pid) {
		return true
	}
	if expectedStartID := strings.TrimSpace(labels[mobyLabelRunnerStartID]); expectedStartID != "" {
		if currentStartID, ok := d.processStartID(pid); ok && currentStartID != "" && currentStartID != expectedStartID {
			return true
		}
	}
	return false
}
