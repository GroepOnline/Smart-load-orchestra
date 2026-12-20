package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/spf13/pflag"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

const (
	controlJobsPath        = "/v1/control/jobs"
	defaultJobPollInterval = time.Second
	minJobPollInterval     = 100 * time.Millisecond
)

type jobSubmitRequest struct {
	endpoint       string
	rawurl         string
	file           string
	idempotencyKey string
	generatedKey   bool
	dryRun         bool
	watch          bool
	watchOpts      jobWatchOptions
}

type jobWatchOptions struct {
	endpoint     string
	jobID        string
	pollInterval time.Duration
	timeout      time.Duration
	exitStatus   bool
}

type jobStatusDoc struct {
	ID    string `json:"id"`
	State string `json:"state"`
}

type jobPollSnapshot struct {
	body  []byte
	id    string
	state string
}

func jobSubmitCmd(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	req, err := parseJobSubmitRequest(args, stderr)
	if errors.Is(err, errHelpShown) {
		return nil
	}
	if err != nil {
		return err
	}
	raw, err := readInput(req.file, stdin)
	if err != nil {
		return fmt.Errorf("read %s: %w", req.file, err)
	}
	if !json.Valid(raw) {
		return fmt.Errorf("%s is not valid JSON", req.file)
	}
	body, err := submitJob(ctx, req, raw)
	if err != nil {
		return err
	}
	if !req.watch {
		return writeBody(stdout, body)
	}
	jobID, err := extractSubmittedJobID(body)
	if err != nil {
		return err
	}
	opts := req.watchOpts
	opts.jobID = jobID
	return watchJob(ctx, opts, stdout, stderr)
}

func parseJobSubmitRequest(args []string, stderr io.Writer) (jobSubmitRequest, error) {
	var zero jobSubmitRequest
	fs := pflag.NewFlagSet("job submit", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	file := fs.String("file", "", "JobAdmission JSON path, or - for stdin (required)")
	idempotencyKey := fs.String("idempotency-key", "", "replay-safe Idempotency-Key header (randomly generated with replay hint when omitted)")
	dryRun := fs.Bool("dry-run", false, "validate without persisting")
	expectedDispatchMode := fs.String("expected-dispatch-mode", "", "optional expected dispatch mode (shadow, canary, or live)")
	watch := fs.Bool("watch", false, "poll until the submitted job reaches a terminal state")
	pollInterval := fs.Duration("poll-interval", defaultJobPollInterval, "poll interval when --watch is set (clamped to >= 100ms)")
	timeout := fs.Duration("timeout", 0, "optional maximum wait duration when --watch is set")
	exitStatus := fs.Bool("exit-status", false, "return an error when --watch ends in failed or cancelled")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return zero, errHelpShown
		}
		return zero, err
	}
	if fs.NArg() != 0 {
		return zero, fmt.Errorf("job submit does not accept positional arguments: %v", fs.Args())
	}
	if *file == "" {
		return zero, fmt.Errorf("--file is required (use - for stdin)")
	}
	if *dryRun && *watch {
		return zero, fmt.Errorf("--dry-run cannot be combined with --watch")
	}
	interval, maxWait, err := normalizeWatchTiming(*pollInterval, *timeout, fs.Changed("timeout"))
	if err != nil {
		return zero, err
	}
	explicitKey := fs.Changed("idempotency-key")
	key, err := resolveIdempotencyKey("submit", "", *dryRun, *idempotencyKey, explicitKey)
	if err != nil {
		return zero, err
	}
	ep, err := resolveEndpoint(*endpoint)
	if err != nil {
		return zero, err
	}
	rawurl, err := buildJobActionURL(ep, controlJobsPath, *dryRun, expectedDispatchMode)
	if err != nil {
		return zero, err
	}
	return jobSubmitRequest{
		endpoint:       ep,
		rawurl:         rawurl,
		file:           *file,
		idempotencyKey: key,
		generatedKey:   !explicitKey,
		dryRun:         *dryRun,
		watch:          *watch,
		watchOpts: jobWatchOptions{
			endpoint:     ep,
			pollInterval: interval,
			timeout:      maxWait,
			exitStatus:   *exitStatus,
		},
	}, nil
}

func submitJob(ctx context.Context, req jobSubmitRequest, raw []byte) ([]byte, error) {
	hdr := http.Header{"Idempotency-Key": {req.idempotencyKey}}
	res, err := apiDo(ctx, http.MethodPost, req.rawurl, raw, hdr, req.dryRun)
	if err != nil {
		if req.generatedKey {
			return nil, fmt.Errorf("%w (retry safely with --idempotency-key %s)", err, req.idempotencyKey)
		}
		return nil, err
	}
	body, err := readBody(res)
	if err != nil {
		if req.generatedKey {
			return nil, fmt.Errorf("%w (retry safely with --idempotency-key %s)", err, req.idempotencyKey)
		}
		return nil, err
	}
	if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
		return nil, responseError(http.MethodPost, controlJobsPath, res, body)
	}
	return body, nil
}

func extractSubmittedJobID(body []byte) (string, error) {
	var doc jobStatusDoc
	if err := json.Unmarshal(body, &doc); err != nil {
		return "", fmt.Errorf("decode %s response: %w", controlJobsPath, err)
	}
	if strings.TrimSpace(doc.ID) == "" {
		return "", fmt.Errorf("decode %s response: missing job id", controlJobsPath)
	}
	return resourceID(doc.ID, "job id")
}

func jobWatchCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	opts, err := parseJobWatchRequest(args, stderr)
	if errors.Is(err, errHelpShown) {
		return nil
	}
	if err != nil {
		return err
	}
	return watchJob(ctx, opts, stdout, stderr)
}

func parseJobWatchRequest(args []string, stderr io.Writer) (jobWatchOptions, error) {
	var zero jobWatchOptions
	fs := pflag.NewFlagSet("job watch", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	pollInterval := fs.Duration("poll-interval", defaultJobPollInterval, "poll interval (clamped to >= 100ms)")
	timeout := fs.Duration("timeout", 0, "optional maximum wait duration")
	exitStatus := fs.Bool("exit-status", false, "return an error when the job ends as failed or cancelled")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return zero, errHelpShown
		}
		return zero, err
	}
	if fs.NArg() != 1 {
		return zero, fmt.Errorf("job watch requires exactly one job id")
	}
	id, err := resourceID(fs.Arg(0), "job id")
	if err != nil {
		return zero, err
	}
	interval, maxWait, err := normalizeWatchTiming(*pollInterval, *timeout, fs.Changed("timeout"))
	if err != nil {
		return zero, err
	}
	ep, err := resolveEndpoint(*endpoint)
	if err != nil {
		return zero, err
	}
	return jobWatchOptions{
		endpoint:     ep,
		jobID:        id,
		pollInterval: interval,
		timeout:      maxWait,
		exitStatus:   *exitStatus,
	}, nil
}

func normalizeWatchTiming(pollInterval, timeout time.Duration, timeoutChanged bool) (time.Duration, time.Duration, error) {
	if pollInterval <= 0 {
		return 0, 0, fmt.Errorf("--poll-interval must be positive")
	}
	if pollInterval < minJobPollInterval {
		pollInterval = minJobPollInterval
	}
	if timeoutChanged && timeout <= 0 {
		return 0, 0, fmt.Errorf("--timeout must be positive")
	}
	return pollInterval, timeout, nil
}

func watchJob(ctx context.Context, opts jobWatchOptions, stdout, stderr io.Writer) error {
	watchCtx := ctx
	if opts.timeout > 0 {
		var cancel context.CancelFunc
		watchCtx, cancel = context.WithTimeout(ctx, opts.timeout)
		defer cancel()
	}
	var lastState string
	for {
		snap, err := callWithFollowRetry(watchCtx, opts.pollInterval, func() (jobPollSnapshot, error) {
			return fetchJobSnapshot(watchCtx, opts.endpoint, opts.jobID)
		})
		if err != nil {
			return watchCancelError(ctx, watchCtx, opts, lastState, err)
		}
		displayID := snap.id
		if displayID == "" {
			displayID = opts.jobID
		}
		if snap.state != lastState {
			lastState = snap.state
			if _, werr := fmt.Fprintf(stderr, "job %s: %s\n", displayID, snap.state); werr != nil {
				return werr
			}
		}
		if domain.JobFSM.Terminal(snap.state) {
			if err := writeBody(stdout, snap.body); err != nil {
				return err
			}
			return terminalJobExitError(displayID, snap.state, opts.exitStatus)
		}
		if !sleepWithContext(watchCtx, opts.pollInterval) {
			return watchCancelError(ctx, watchCtx, opts, lastState, watchCtx.Err())
		}
	}
}

func fetchJobSnapshot(ctx context.Context, endpoint, jobID string) (jobPollSnapshot, error) {
	path := controlJobsPath + "/" + jobID
	body, err := getJSONBody(ctx, endpoint, path)
	if err != nil {
		return jobPollSnapshot{}, err
	}
	var doc jobStatusDoc
	if err := json.Unmarshal(body, &doc); err != nil {
		return jobPollSnapshot{}, fmt.Errorf("decode %s response: %w", path, err)
	}
	if strings.TrimSpace(doc.State) == "" {
		return jobPollSnapshot{}, fmt.Errorf("decode %s response: missing job state", path)
	}
	return jobPollSnapshot{
		body:  body,
		id:    strings.TrimSpace(doc.ID),
		state: strings.TrimSpace(doc.State),
	}, nil
}

func watchCancelError(parentCtx, watchCtx context.Context, opts jobWatchOptions, lastState string, err error) error {
	if parentCtx.Err() != nil {
		return nil
	}
	if opts.timeout > 0 && errors.Is(watchCtx.Err(), context.DeadlineExceeded) {
		if lastState != "" {
			return fmt.Errorf("timed out after %s waiting for job %s (last state: %s)", opts.timeout, opts.jobID, lastState)
		}
		return fmt.Errorf("timed out after %s waiting for job %s", opts.timeout, opts.jobID)
	}
	return err
}

func terminalJobExitError(jobID, state string, exitStatus bool) error {
	if !exitStatus {
		return nil
	}
	switch domain.JobState(state) {
	case domain.JobFailed, domain.JobCancelled:
		return fmt.Errorf("job %s ended in state %s", jobID, state)
	default:
		return nil
	}
}
