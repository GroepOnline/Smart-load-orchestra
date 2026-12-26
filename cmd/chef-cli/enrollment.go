package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"

	"github.com/spf13/pflag"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func isEnrollmentSubcommand(arg string) bool {
	switch arg {
	case "list", "approve", "reject":
		return true
	default:
		return false
	}
}

func enrollmentFlagTakesValue(flag string) bool {
	switch flag {
	case "--endpoint", "--status", "--cursor", "--limit",
		"--system-id", "--system-revision", "--if-match", "--idempotency-key":
		return true
	default:
		return false
	}
}

func extractEnrollmentAction(args []string) (string, []string, bool) {
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			return "", nil, false
		}
		if strings.HasPrefix(arg, "-") {
			if !strings.Contains(arg, "=") && enrollmentFlagTakesValue(arg) && i+1 < len(args) {
				i++
			}
			continue
		}
		if isEnrollmentSubcommand(arg) {
			remaining := make([]string, 0, len(args)-1)
			remaining = append(remaining, args[:i]...)
			remaining = append(remaining, args[i+1:]...)
			return arg, remaining, true
		}
		return "", nil, false
	}
	return "", nil, false
}

func enrollmentUsage(w io.Writer) {
	_, _ = fmt.Fprint(w, `Usage:
  chef-cli enrollment <registrationId> [--endpoint <url>]
  chef-cli enrollment list [--status <pending|approved|rejected>] [--cursor <cursor>] [--limit <n>] [--endpoint <url>]
  chef-cli enrollment approve <registrationId> --system-id <systemId> [--if-match <rev> --system-revision <n> | --preflight [--yes]] [--idempotency-key <key>] [--endpoint <url>]
  chef-cli enrollment reject <registrationId> --if-match <rev> [--idempotency-key <key>] [--endpoint <url>]
`)
}

func enrollmentCmd(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		enrollmentUsage(stderr)
		return fmt.Errorf("enrollment requires a subcommand or registration id")
	}
	if action, remaining, ok := extractEnrollmentAction(args); ok {
		switch action {
		case "list":
			return enrollmentListCmd(ctx, remaining, stdout, stderr)
		case "approve":
			return enrollmentApproveCmd(ctx, remaining, stdin, stdout, stderr)
		case "reject":
			return enrollmentRejectCmd(ctx, remaining, stdout, stderr)
		}
	}
	if hasCommandHelpArg(args, enrollmentFlagTakesValue) {
		enrollmentUsage(stdout)
		return nil
	}
	return idGetCmd("enrollment", "/v1/control/registrations/{id}")(ctx, args, stdin, stdout, stderr)
}

func enrollmentListCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet("enrollment list", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	status := fs.String("status", "", "filter by registration status (pending, approved, rejected)")
	cursor := fs.String("cursor", "", "exclusive pagination cursor from the previous page")
	limit := fs.Int("limit", 0, "maximum number of registrations to return (>= 1; server enforces max_page_limit)")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("enrollment list does not accept positional arguments: %v", fs.Args())
	}
	ep, err := resolveEndpoint(*endpoint)
	if err != nil {
		return err
	}
	query, err := buildEnrollmentListQuery(fs, *status, *cursor, *limit)
	if err != nil {
		return err
	}
	path := "/v1/control/registrations"
	if encoded := query.Encode(); encoded != "" {
		path += "?" + encoded
	}
	return getPath(ctx, ep, path, stdout)
}

func buildEnrollmentListQuery(fs *pflag.FlagSet, status, cursor string, limit int) (url.Values, error) {
	query := url.Values{}
	if fs.Changed("status") {
		s := domain.RegistrationStatus(strings.TrimSpace(status))
		if !s.Valid() {
			return nil, fmt.Errorf("invalid --status %q", status)
		}
		query.Set("status", string(s))
	}
	if fs.Changed("cursor") {
		v := strings.TrimSpace(cursor)
		if v == "" {
			return nil, fmt.Errorf("--cursor must not be empty")
		}
		query.Set("cursor", v)
	}
	if fs.Changed("limit") {
		if limit < 1 {
			return nil, fmt.Errorf("--limit must be a positive integer")
		}
		query.Set("limit", strconv.Itoa(limit))
	}
	return query, nil
}

func enrollmentRejectCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet("enrollment reject", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	ifMatch := fs.String("if-match", "", "registration revision precondition, e.g. rev-1 (required)")
	idempotencyKey := fs.String("idempotency-key", "", "replay-safe Idempotency-Key header (randomly generated with replay hint when omitted)")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 1 {
		return fmt.Errorf("enrollment reject requires exactly one registration id")
	}
	id, err := resourceID(fs.Arg(0), "registration id")
	if err != nil {
		return err
	}
	if strings.TrimSpace(*ifMatch) == "" {
		return fmt.Errorf("enrollment reject requires --if-match <rev>")
	}
	etag, err := normalizeIfMatch(*ifMatch)
	if err != nil {
		return err
	}
	explicitKey := fs.Changed("idempotency-key")
	key, err := resolveIdempotencyKey("enrollment-reject", id, false, *idempotencyKey, explicitKey)
	if err != nil {
		return err
	}
	ep, err := resolveEndpoint(*endpoint)
	if err != nil {
		return err
	}
	return postEnrollmentMutation(ctx, ep, "/v1/control/registrations/"+id+"/reject", nil, etag, key, !explicitKey, stdout)
}

type enrollmentApproveOptions struct {
	endpoint       string
	regID          string
	systemID       string
	ifMatchRaw     string
	ifMatchSet     bool
	systemRevision int64
	systemRevSet   bool
	preflight      bool
	yes            bool
	idempotencyKey string
	generatedKey   bool
}

func parseEnrollmentApproveOptions(args []string, stderr io.Writer) (enrollmentApproveOptions, error) {
	var zero enrollmentApproveOptions
	fs := pflag.NewFlagSet("enrollment approve", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	systemID := fs.String("system-id", "", "target pending node-daemon system id (required)")
	ifMatch := fs.String("if-match", "", "registration revision precondition, e.g. rev-1 (required unless --preflight)")
	systemRev := fs.Int64("system-revision", 0, "reviewed target system revision >= 1 (required unless --preflight)")
	preflight := fs.Bool("preflight", false, "fetch registration and system, check compatibility, display revisions, and confirm before approving")
	yes := fs.Bool("yes", false, "confirm --preflight approval non-interactively after printing reviewed revisions")
	idempotencyKey := fs.String("idempotency-key", "", "replay-safe Idempotency-Key header (randomly generated with replay hint when omitted)")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return zero, errHelpShown
		}
		return zero, err
	}
	if fs.NArg() != 1 {
		return zero, fmt.Errorf("enrollment approve requires exactly one registration id")
	}
	regID, err := resourceID(fs.Arg(0), "registration id")
	if err != nil {
		return zero, err
	}
	if strings.TrimSpace(*systemID) == "" {
		return zero, fmt.Errorf("enrollment approve requires --system-id <sys_id>")
	}
	sysID, err := resourceID(*systemID, "system id")
	if err != nil {
		return zero, err
	}
	ep, err := resolveEndpoint(*endpoint)
	if err != nil {
		return zero, err
	}
	explicitKey := fs.Changed("idempotency-key")
	key, err := resolveIdempotencyKey("enrollment-approve", regID, false, *idempotencyKey, explicitKey)
	if err != nil {
		return zero, err
	}
	return enrollmentApproveOptions{
		endpoint:       ep,
		regID:          regID,
		systemID:       sysID,
		ifMatchRaw:     *ifMatch,
		ifMatchSet:     fs.Changed("if-match"),
		systemRevision: *systemRev,
		systemRevSet:   fs.Changed("system-revision"),
		preflight:      *preflight,
		yes:            *yes,
		idempotencyKey: key,
		generatedKey:   !explicitKey,
	}, nil
}

func enrollmentApproveCmd(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	opts, err := parseEnrollmentApproveOptions(args, stderr)
	if errors.Is(err, errHelpShown) {
		return nil
	}
	if err != nil {
		return err
	}
	etag, sysRev, err := resolveEnrollmentApprovalProof(ctx, opts, stdin, stderr)
	if err != nil {
		return err
	}
	payload, err := json.Marshal(struct {
		SystemID       string `json:"system_id"`
		SystemRevision int64  `json:"system_revision"`
	}{
		SystemID:       opts.systemID,
		SystemRevision: sysRev,
	})
	if err != nil {
		return fmt.Errorf("encode approval payload: %w", err)
	}
	return postEnrollmentMutation(ctx, opts.endpoint, "/v1/control/registrations/"+opts.regID+"/approve", payload, etag, opts.idempotencyKey, opts.generatedKey, stdout)
}

func resolveEnrollmentApprovalProof(ctx context.Context, opts enrollmentApproveOptions, stdin io.Reader, stderr io.Writer) (string, int64, error) {
	if !opts.preflight {
		if strings.TrimSpace(opts.ifMatchRaw) == "" {
			return "", 0, fmt.Errorf("enrollment approve requires --if-match <rev> (or use --preflight)")
		}
		etag, err := normalizeIfMatch(opts.ifMatchRaw)
		if err != nil {
			return "", 0, err
		}
		if opts.systemRevision < 1 {
			return "", 0, fmt.Errorf("enrollment approve requires --system-revision >= 1 (or use --preflight)")
		}
		return etag, opts.systemRevision, nil
	}
	return runEnrollmentPreflight(ctx, opts, stdin, stderr)
}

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

func printEnrollmentPreflightSummary(w io.Writer, reg domain.Registration, sys domain.System, adapter domain.AdapterType) error {
	_, err := fmt.Fprintf(w,
		"Preflight compatibility check passed:\n  registration: %s (status=%s, revision=rev-%d)\n  system:       %s (status=%s, system_revision=%d, adapter=%s)\n  resources:    cpu_millis=%d/%d memory_bytes=%d/%d\n",
		reg.ID, reg.Status, reg.Revision,
		sys.ID, sys.Status, sys.Revision, adapter.Name,
		reg.Resources.CPUMillis, sys.Resources.CPUMillis,
		reg.Resources.MemoryBytes, sys.Resources.MemoryBytes,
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
	answer := strings.ToLower(strings.TrimSpace(line))
	if answer != "y" && answer != "yes" {
		return fmt.Errorf("enrollment approve aborted by operator")
	}
	return nil
}

func getJSON(ctx context.Context, endpoint, path string, dst any) error {
	res, err := apiDo(ctx, http.MethodGet, endpoint+path, nil, nil, false)
	if err != nil {
		return err
	}
	body, err := readBody(res)
	if err != nil {
		return err
	}
	if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
		return responseError(http.MethodGet, path, res, body)
	}
	if err := json.Unmarshal(body, dst); err != nil {
		return fmt.Errorf("decode %s response: %w", path, err)
	}
	return nil
}

func postEnrollmentMutation(ctx context.Context, endpoint, path string, payload []byte, etag, key string, generated bool, stdout io.Writer) error {
	hdr := http.Header{
		"Idempotency-Key": {key},
		"If-Match":        {etag},
	}
	res, err := apiDo(ctx, http.MethodPost, endpoint+path, payload, hdr, false)
	if err != nil {
		return withGeneratedKeyHint(err, key, generated, false)
	}
	body, err := readBody(res)
	if err != nil {
		return withGeneratedKeyHint(err, key, generated, false)
	}
	if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
		return withGeneratedKeyHint(responseError(http.MethodPost, path, res, body), key, generated, false)
	}
	return withCommittedWriteKeyHint(writeBody(stdout, body), key, generated, false)
}
