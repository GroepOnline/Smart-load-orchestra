package controlcmd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/spf13/pflag"

	controlsdk "github.com/GroepOnline/Smart-load-orchestra/pkg/sdk/control"
)

func validateExpectedDispatchMode(raw string) (string, error) {
	mode := strings.TrimSpace(raw)
	switch mode {
	case "shadow", "canary", "live":
		return mode, nil
	default:
		return "", fmt.Errorf("invalid --expected-dispatch-mode %q: want shadow, canary, or live", raw)
	}
}

type jobDAGFlags struct {
	endpoint        string
	file            string
	idempotencyKey  string
	hasIdemKey      bool
	expectedMode    string
	hasExpectedMode bool
	dryRun          bool
	positional      []string
	help            bool
}

func parseJobDAGFlags(name, fileUsage, dryRunUsage string, args []string, stderr io.Writer) (jobDAGFlags, error) {
	fs := pflag.NewFlagSet(name, pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	file := fs.StringP("file", "f", "", fileUsage)
	idemKey := fs.String("idempotency-key", "", "Idempotency-Key header value (default: generated)")
	expectedMode := fs.String("expected-dispatch-mode", "", "optional rollout-mode guard (shadow|canary|live)")
	dryRun := fs.Bool("dry-run", false, dryRunUsage)
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return jobDAGFlags{help: true}, nil
		}
		return jobDAGFlags{}, err
	}
	return jobDAGFlags{
		endpoint:        *endpoint,
		file:            *file,
		idempotencyKey:  *idemKey,
		hasIdemKey:      fs.Changed("idempotency-key"),
		expectedMode:    *expectedMode,
		hasExpectedMode: fs.Changed("expected-dispatch-mode"),
		dryRun:          *dryRun,
		positional:      fs.Args(),
	}, nil
}

// JobBatch implements `chef-cli job batch --file <path|->` backed by pkg/sdk/control.
func (r *Runner) JobBatch(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	f, err := parseJobDAGFlags(
		"job batch",
		"path to JobBatchRequest JSON file ('-' for stdin)",
		"validate and expand without persisting jobs",
		args,
		stderr,
	)
	if err != nil || f.help {
		return err
	}
	if len(f.positional) != 0 {
		return fmt.Errorf("job batch takes no positional arguments, got %v", f.positional)
	}
	if f.file == "" {
		return fmt.Errorf("job batch requires --file <path|->")
	}
	payload, err := loadJobBatchPayload(f.file, stdin)
	if err != nil {
		return err
	}
	key, err := resolveIdempotencyKey("batch", f.idempotencyKey, f.hasIdemKey)
	if err != nil {
		return err
	}
	params, err := buildJobBatchParams(key, f)
	if err != nil {
		return err
	}
	client, err := r.dialClient(f.endpoint, f.dryRun)
	if err != nil {
		return err
	}
	return r.execIdempotentPost("/v1/control/jobs/batch", key, !f.hasIdemKey, f.dryRun, stdout, func() (*http.Response, error) {
		return client.CreateJobBatchWithBody(ctx, params, "application/json", bytes.NewReader(payload))
	})
}

func buildJobBatchParams(key string, f jobDAGFlags) (*controlsdk.CreateJobBatchParams, error) {
	params := &controlsdk.CreateJobBatchParams{IdempotencyKey: key}
	if f.dryRun {
		dr := true
		params.DryRun = &dr
	}
	if f.hasExpectedMode {
		mode, err := validateExpectedDispatchMode(f.expectedMode)
		if err != nil {
			return nil, err
		}
		m := controlsdk.CreateJobBatchParamsExpectedDispatchMode(mode)
		params.ExpectedDispatchMode = &m
	}
	return params, nil
}

func loadJobBatchPayload(filePath string, stdin io.Reader) ([]byte, error) {
	raw, err := readJSONPayload(filePath, "job batch", stdin)
	if err != nil {
		return nil, err
	}
	var doc struct {
		Items []json.RawMessage `json:"items"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, fmt.Errorf("parse %s: %w", filePath, err)
	}
	if len(doc.Items) == 0 {
		return nil, fmt.Errorf("parse %s: job batch payload requires a non-empty items array", filePath)
	}
	return raw, nil
}

// JobRetrySubgraph implements `chef-cli job retry-subgraph <jobId>` backed by pkg/sdk/control.
func (r *Runner) JobRetrySubgraph(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	f, err := parseJobDAGFlags(
		"job retry-subgraph",
		"optional path to RetryJobRequest JSON overrides ('-' for stdin)",
		"validate and preview subgraph recovery without persisting jobs",
		args,
		stderr,
	)
	if err != nil || f.help {
		return err
	}
	if len(f.positional) != 1 {
		return fmt.Errorf("job retry-subgraph requires exactly one job id")
	}
	id, err := resourceID(f.positional[0], "job id")
	if err != nil {
		return err
	}
	var bodyReader io.Reader
	if strings.TrimSpace(f.file) != "" {
		payload, readErr := readJSONPayload(f.file, "retry-subgraph", stdin)
		if readErr != nil {
			return readErr
		}
		bodyReader = bytes.NewReader(payload)
	}
	key, err := resolveIdempotencyKey("retry-subgraph", f.idempotencyKey, f.hasIdemKey)
	if err != nil {
		return err
	}
	params, err := buildRetrySubgraphParams(key, f)
	if err != nil {
		return err
	}
	client, err := r.dialClient(f.endpoint, f.dryRun)
	if err != nil {
		return err
	}
	return r.execIdempotentPost("/v1/control/jobs/"+id+"/retry-subgraph", key, !f.hasIdemKey, f.dryRun, stdout, func() (*http.Response, error) {
		return client.RetryJobSubgraphWithBody(ctx, id, params, "application/json", bodyReader)
	})
}

func buildRetrySubgraphParams(key string, f jobDAGFlags) (*controlsdk.RetryJobSubgraphParams, error) {
	params := &controlsdk.RetryJobSubgraphParams{IdempotencyKey: key}
	if f.dryRun {
		dr := true
		params.DryRun = &dr
	}
	if f.hasExpectedMode {
		mode, err := validateExpectedDispatchMode(f.expectedMode)
		if err != nil {
			return nil, err
		}
		m := controlsdk.RetryJobSubgraphParamsExpectedDispatchMode(mode)
		params.ExpectedDispatchMode = &m
	}
	return params, nil
}
