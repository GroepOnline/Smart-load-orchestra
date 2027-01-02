package cliapp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"strconv"

	"github.com/spf13/pflag"

	"github.com/GroepOnline/Smart-load-orchestra/internal/cliapp/execcmd"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
)

func jobDiagnosticsPath(jobID string, logTailLines int, setTail bool) string {
	path := "/v1/telemetry/jobs/" + jobID + "/diagnostics"
	if setTail {
		q := url.Values{}
		q.Set("log_tail_lines", strconv.Itoa(logTailLines))
		path += "?" + q.Encode()
	}
	return path
}

func jobInspectCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet("job inspect", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", telemetryEndpointFlagHelp)
	logTailLines := fs.Int("log-tail-lines", 100, "maximum number of trailing log lines from the latest attempt (0..200)")
	jsonOut := fs.Bool("json", false, "output raw JSON diagnostics payload")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 1 {
		return fmt.Errorf("job inspect requires exactly one job id")
	}
	if *logTailLines < 0 || *logTailLines > 200 {
		return fmt.Errorf("invalid --log-tail-lines %d: must be in [0, 200]", *logTailLines)
	}
	jobID, err := resourceID(fs.Arg(0), "job id")
	if err != nil {
		return err
	}
	ep, err := resolveTelemetryEndpoint(*endpoint)
	if err != nil {
		return err
	}
	path := jobDiagnosticsPath(jobID, *logTailLines, fs.Changed("log-tail-lines"))
	body, err := telemetryGetJSONBody(ctx, ep.BaseURL, ep.ControlFallback, path)
	if err != nil {
		return err
	}
	if *jsonOut {
		return writeBody(stdout, body)
	}
	var diag telemetryhttp.JobDiagnostics
	if err := json.Unmarshal(body, &diag); err != nil {
		return fmt.Errorf("decode %s response: %w", path, err)
	}
	return execcmd.WriteJobDiagnosticsReport(stdout, diag)
}
