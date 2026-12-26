package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/evidencepublish"
)

type parityProjectionOptions struct {
	controlURL       string
	telemetryURL     string
	cohortPath       string
	outputPath       string
	maxEvents        int
	stabilityMinRuns int
	httpTimeout      time.Duration
	windowStart      time.Time
	windowEnd        time.Time
}

func parseProjectParityEvidenceOptions(args []string, stderr io.Writer) (parityProjectionOptions, int) {
	fs := newFlagSet("project-parity-evidence", stderr)
	controlURL := fs.String("control-url", "", "control-plane base URL")
	telemetryURL := fs.String("telemetry-url", "", "telemetry-plane base URL")
	cohortPath := fs.String("cohort", "", "ci03 shadow cohort manifest")
	outputPath := fs.String("output", "", "orchestrator parity JSONL output path")
	maxEvents := fs.Int("max-events", 10000, "bounded complete telemetry history scan")
	stabilityMinRuns := fs.Int("stability-min-runs", 2, "minimum identical substantive outcomes before stable classification")
	httpTimeout := fs.Duration("http-timeout", 10*time.Second, "bounded outbound HTTP timeout")
	windowStartRaw := fs.String("window-start", "", "inclusive measurement-window start (RFC3339)")
	windowEndRaw := fs.String("window-end", "", "exclusive measurement-window end (RFC3339)")
	if code := parseFlags(fs, args); code >= 0 {
		return parityProjectionOptions{}, code
	}
	opts := parityProjectionOptions{
		controlURL:       *controlURL,
		telemetryURL:     *telemetryURL,
		cohortPath:       *cohortPath,
		outputPath:       *outputPath,
		maxEvents:        *maxEvents,
		stabilityMinRuns: *stabilityMinRuns,
		httpTimeout:      *httpTimeout,
	}
	for _, item := range []struct {
		name  string
		value string
	}{
		{"control-url", opts.controlURL},
		{"telemetry-url", opts.telemetryURL},
		{"cohort", opts.cohortPath},
		{"output", opts.outputPath},
		{"window-start", *windowStartRaw},
		{"window-end", *windowEndRaw},
	} {
		if strings.TrimSpace(item.value) == "" {
			warn(stderr, "chef-bridge project-parity-evidence: --%s is required\n", item.name)
			return parityProjectionOptions{}, 1
		}
	}
	if opts.maxEvents < 1 || opts.maxEvents > 100000 {
		warn(stderr, "chef-bridge project-parity-evidence: --max-events must be in [1,100000]\n")
		return parityProjectionOptions{}, 1
	}
	if opts.stabilityMinRuns < 1 || opts.stabilityMinRuns > 100 {
		warn(stderr, "chef-bridge project-parity-evidence: --stability-min-runs must be in [1,100]\n")
		return parityProjectionOptions{}, 1
	}
	if opts.httpTimeout <= 0 {
		warn(stderr, "chef-bridge project-parity-evidence: --http-timeout must be positive\n")
		return parityProjectionOptions{}, 1
	}
	windowStart, err := time.Parse(time.RFC3339Nano, *windowStartRaw)
	if err != nil {
		warn(stderr, "chef-bridge project-parity-evidence: --window-start must be RFC3339: %v\n", err)
		return parityProjectionOptions{}, 1
	}
	windowEnd, err := time.Parse(time.RFC3339Nano, *windowEndRaw)
	if err != nil {
		warn(stderr, "chef-bridge project-parity-evidence: --window-end must be RFC3339: %v\n", err)
		return parityProjectionOptions{}, 1
	}
	opts.windowStart = windowStart.UTC()
	opts.windowEnd = windowEnd.UTC()
	if !opts.windowStart.Before(opts.windowEnd) {
		warn(stderr, "chef-bridge project-parity-evidence: --window-start must be before --window-end\n")
		return parityProjectionOptions{}, 1
	}
	return opts, -1
}

func validateProjectedCohortCoverage(records []parityRecord, cohort parityCohort) error {
	eventIDs := map[string]bool{}
	eventTypes := map[string]bool{}
	injections := map[string]bool{}
	inputGates := map[string]map[string]bool{}
	for _, record := range records {
		eventIDs[record.EventID] = true
		eventTypes[record.EventType] = true
		injections[record.Injection] = true
		input := strings.Join([]string{record.EventID, record.Repo, record.Ref, record.HeadSHA, record.Workflow, record.EventType, record.Injection}, "\x1f")
		if inputGates[input] == nil {
			inputGates[input] = map[string]bool{}
		}
		inputGates[input][record.Job+"\x1f"+record.Gate] = true
	}
	missing := []string{}
	if len(eventIDs) < cohort.MinimumEvents {
		missing = append(missing, fmt.Sprintf("events=%d below minimum %d", len(eventIDs), cohort.MinimumEvents))
	}
	if len(records) < cohort.MinimumComparisons {
		missing = append(missing, fmt.Sprintf("comparisons=%d below minimum %d", len(records), cohort.MinimumComparisons))
	}
	for _, required := range cohort.RequiredEventTypes {
		if !eventTypes[required] {
			missing = append(missing, "event_type="+required)
		}
	}
	for _, required := range cohort.RequiredInjections {
		if !injections[required] {
			missing = append(missing, "injection="+required)
		}
	}
	requiredGates := make([]string, 0, len(cohort.RequiredGates))
	for _, required := range cohort.RequiredGates {
		requiredGates = append(requiredGates, required.Job+"\x1f"+required.Gate)
	}
	slices.Sort(requiredGates)
	inputs := make([]string, 0, len(inputGates))
	for input := range inputGates {
		inputs = append(inputs, input)
	}
	slices.Sort(inputs)
	for _, input := range inputs {
		parts := strings.SplitN(input, "\x1f", 2)
		label := parts[0]
		for _, required := range requiredGates {
			if !inputGates[input][required] {
				missing = append(missing, "input="+label+" missing_gate="+strings.ReplaceAll(required, "\x1f", "/"))
			}
		}
	}
	if len(missing) != 0 {
		return fmt.Errorf("projected records do not satisfy cohort coverage: %s", strings.Join(missing, ", "))
	}
	return nil
}

func syncParityOutputDir(dir string) error {
	handle, err := os.Open(dir)
	if err != nil {
		return err
	}
	syncErr := handle.Sync()
	closeErr := handle.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

func writeParityJSONL(path string, records []parityRecord) error {
	if len(records) == 0 {
		return errors.New("refusing to write empty parity JSONL evidence")
	}
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".parity-orchestrator-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer func() { _ = os.Remove(tmpName) }()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return err
	}
	encoder := json.NewEncoder(tmp)
	for _, record := range records {
		if err := encoder.Encode(record); err != nil {
			_ = tmp.Close()
			return err
		}
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Link(tmpName, path); err != nil {
		return fmt.Errorf("install parity JSONL without replacing existing evidence: %w", err)
	}
	if err := syncParityOutputDir(dir); err != nil {
		_ = os.Remove(path)
		return fmt.Errorf("persist parity JSONL directory entry: %w", err)
	}
	return nil
}

func cmdProjectParityEvidence(args []string, stdout, stderr io.Writer) int {
	opts, code := parseProjectParityEvidenceOptions(args, stderr)
	if code >= 0 {
		return code
	}
	cohort, err := loadParityCohort(opts.cohortPath)
	if err != nil {
		warn(stderr, "chef-bridge project-parity-evidence: %v\n", err)
		return 1
	}
	tokens, err := bridgeTokenSource()
	if err != nil {
		warn(stderr, "chef-bridge project-parity-evidence: auth token source: %v\n", err)
		return 1
	}
	control, err := evidencepublish.NewAPIClientWithTokenSource(opts.controlURL, tokens, version, opts.httpTimeout)
	if err != nil {
		warn(stderr, "chef-bridge project-parity-evidence: control client: %v\n", err)
		return 1
	}
	telemetry, err := evidencepublish.NewAPIClientWithTokenSource(opts.telemetryURL, tokens, version, opts.httpTimeout)
	if err != nil {
		warn(stderr, "chef-bridge project-parity-evidence: telemetry client: %v\n", err)
		return 1
	}
	report := newParityProjectionReport(opts)
	records, err := projectParityEventBatch(context.Background(), telemetry, control, cohort, opts, &report)
	if err == nil {
		err = writeParityJSONL(opts.outputPath, records)
	}
	if report.ProjectedRecords != 0 || report.ScannedEvents != 0 {
		raw, marshalErr := json.Marshal(report)
		if marshalErr == nil {
			_, _ = stdout.Write(append(raw, '\n'))
		}
	}
	if err != nil {
		warn(stderr, "chef-bridge project-parity-evidence: %v\n", err)
		return 1
	}
	return 0
}
