package cliapp

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func runEnrollmentPreflight(ctx context.Context, opts enrollmentApproveOptions, stdin io.Reader, stderr io.Writer) (string, int64, error) {
	var reg domain.Registration
	if err := getJSON(ctx, opts.endpoint, "/v1/control/registrations/"+opts.regID, &reg); err != nil {
		return "", 0, err
	}
	var sys domain.System
	if err := getJSON(ctx, opts.endpoint, "/v1/control/systems/"+opts.systemID, &sys); err != nil {
		return "", 0, err
	}
	var adapter domain.AdapterType
	if sys.AdapterTypeID != "" {
		adapterID, err := resourceID(sys.AdapterTypeID, "adapter type id")
		if err != nil {
			return "", 0, err
		}
		if err := getJSON(ctx, opts.endpoint, "/v1/control/adapter-types/"+adapterID, &adapter); err != nil {
			return "", 0, err
		}
	}
	if err := validateEnrollmentPreflight(reg, sys, adapter); err != nil {
		return "", 0, err
	}
	etag := fmt.Sprintf(`"rev-%d"`, reg.Revision)
	if err := checkOptionalPreflightRevisions(opts, etag, sys.Revision); err != nil {
		return "", 0, err
	}
	if err := printEnrollmentPreflightSummary(stderr, reg, sys, adapter); err != nil {
		return "", 0, err
	}
	if opts.dryRun {
		return etag, sys.Revision, nil
	}
	if !opts.yes {
		if err := confirmEnrollmentApproval(stdin, stderr, reg, sys); err != nil {
			return "", 0, err
		}
	}
	return etag, sys.Revision, nil
}

func checkOptionalPreflightRevisions(opts enrollmentApproveOptions, fetchedETag string, fetchedSysRev int64) error {
	if opts.ifMatchSet {
		want, err := normalizeIfMatch(opts.ifMatchRaw)
		if err != nil {
			return err
		}
		if want != fetchedETag {
			return fmt.Errorf("preflight revision mismatch: registration is %s, not %s", fetchedETag, want)
		}
	}
	if opts.systemRevSet && opts.systemRevision != fetchedSysRev {
		return fmt.Errorf("preflight revision mismatch: system_revision is %d, not %d", fetchedSysRev, opts.systemRevision)
	}
	return nil
}

func validateEnrollmentPreflight(reg domain.Registration, sys domain.System, adapter domain.AdapterType) error {
	if reg.Revision < 1 || sys.Revision < 1 {
		return fmt.Errorf("preflight failed: missing positive revision on registration (%d) or system (%d)", reg.Revision, sys.Revision)
	}
	if reg.Status != domain.RegistrationPending {
		return fmt.Errorf("preflight failed: registration %s has status %q, want %q", reg.ID, reg.Status, domain.RegistrationPending)
	}
	if reg.SystemID != nil {
		return fmt.Errorf("preflight failed: registration %s is already bound to system %s", reg.ID, *reg.SystemID)
	}
	if sys.Status != domain.SystemPending {
		return fmt.Errorf("preflight failed: system %s has status %q, want %q", sys.ID, sys.Status, domain.SystemPending)
	}
	if adapter.Name != domain.AdapterNodeDaemon {
		return fmt.Errorf("preflight failed: system %s adapter is %q, want %q", sys.ID, adapter.Name, domain.AdapterNodeDaemon)
	}
	if err := validateEnrollmentResources(reg.Resources, sys.Resources); err != nil {
		return err
	}
	return validateEnrollmentCapabilities(reg.Capabilities, sys)
}

func validateEnrollmentResources(regRes, sysRes domain.Resources) error {
	if regRes.CPUMillis < sysRes.CPUMillis {
		return fmt.Errorf("preflight failed: registration cpu_millis %d is below system requirement %d", regRes.CPUMillis, sysRes.CPUMillis)
	}
	if regRes.MemoryBytes < sysRes.MemoryBytes {
		return fmt.Errorf("preflight failed: registration memory_bytes %d is below system requirement %d", regRes.MemoryBytes, sysRes.MemoryBytes)
	}
	if sysRes.DiskBytes != nil && (regRes.DiskBytes == nil || *regRes.DiskBytes < *sysRes.DiskBytes) {
		return fmt.Errorf("preflight failed: registration disk_bytes does not cover system requirement %d", *sysRes.DiskBytes)
	}
	return nil
}

func validateEnrollmentCapabilities(regCaps []string, sys domain.System) error {
	for _, group := range [][]string{sys.Capabilities, sys.SupportedIsolation} {
		for _, capability := range group {
			if !slices.Contains(regCaps, capability) {
				return fmt.Errorf("preflight failed: registration does not prove required system capability %q", capability)
			}
		}
	}
	return nil
}

func formatOptionalInt64(v *int64) string {
	if v == nil {
		return "none"
	}
	return strconv.FormatInt(*v, 10)
}

func formatCapabilityList(values []string) string {
	if len(values) == 0 {
		return "none"
	}
	return strings.Join(values, ",")
}

func printEnrollmentPreflightSummary(w io.Writer, reg domain.Registration, sys domain.System, adapter domain.AdapterType) error {
	_, err := fmt.Fprintf(w,
		"Preflight compatibility check passed:\n"+
			"  registration: %s (status=%s, revision=rev-%d)\n"+
			"  system:       %s (status=%s, system_revision=%d, adapter=%s)\n"+
			"  resources:    cpu_millis=%d/%d memory_bytes=%d/%d disk_bytes=%s/%s\n"+
			"  capabilities: reg=[%s] required=[%s] supported_isolation=[%s]\n",
		reg.ID, reg.Status, reg.Revision,
		sys.ID, sys.Status, sys.Revision, adapter.Name,
		reg.Resources.CPUMillis, sys.Resources.CPUMillis,
		reg.Resources.MemoryBytes, sys.Resources.MemoryBytes,
		formatOptionalInt64(reg.Resources.DiskBytes), formatOptionalInt64(sys.Resources.DiskBytes),
		formatCapabilityList(reg.Capabilities),
		formatCapabilityList(sys.Capabilities),
		formatCapabilityList(sys.SupportedIsolation),
	)
	return err
}

func confirmEnrollmentApproval(stdin io.Reader, stderr io.Writer, reg domain.Registration, sys domain.System) error {
	if _, err := fmt.Fprintf(stderr, "Approve registration %s (rev-%d) -> system %s (system_revision=%d)? [y/N]: ", reg.ID, reg.Revision, sys.ID, sys.Revision); err != nil {
		return err
	}
	line, err := bufio.NewReader(stdin).ReadString('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		return fmt.Errorf("read confirmation: %w", err)
	}
	if errors.Is(err, io.EOF) && line == "" {
		return fmt.Errorf("enrollment approve requires interactive confirmation on stdin (non-interactive EOF); pass --yes to approve non-interactively or --dry-run for check-only verification")
	}
	answer := strings.ToLower(strings.TrimSpace(line))
	if answer != "y" && answer != "yes" {
		return fmt.Errorf("enrollment approve aborted by operator")
	}
	return nil
}
