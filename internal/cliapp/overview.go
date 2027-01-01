package cliapp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"text/tabwriter"

	"github.com/spf13/pflag"
)

const telemetryOverviewPath = "/v1/telemetry/overview"

type overviewDoc struct {
	SnapshotCursor       string `json:"snapshot_cursor"`
	Systems              int    `json:"systems"`
	QueuedJobs           int    `json:"queued_jobs"`
	AwaitingApprovalJobs int    `json:"awaiting_approval_jobs"`
}

type overviewRequest struct {
	endpoint        string
	controlFallback bool
	asJSON          bool
}

func overviewCmd(ctx context.Context, args []string, _ io.Reader, stdout, stderr io.Writer) error {
	req, err := parseOverviewRequest(args, stderr)
	if errors.Is(err, errHelpShown) {
		return nil
	}
	if err != nil {
		return err
	}
	body, err := telemetryGetJSONBody(ctx, req.endpoint, req.controlFallback, telemetryOverviewPath)
	if err != nil {
		return err
	}
	var doc overviewDoc
	if err := json.Unmarshal(body, &doc); err != nil {
		return fmt.Errorf("decode %s response: %w", telemetryOverviewPath, err)
	}
	if req.asJSON {
		return writeJSONLine(stdout, doc)
	}
	return writeOverviewTable(stdout, doc)
}

func parseOverviewRequest(args []string, stderr io.Writer) (overviewRequest, error) {
	var zero overviewRequest
	fs := pflag.NewFlagSet("overview", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", telemetryEndpointFlagHelp)
	asJSON := fs.Bool("json", false, "emit overview as JSON")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return zero, errHelpShown
		}
		return zero, err
	}
	if fs.NArg() != 0 {
		return zero, fmt.Errorf("unexpected arguments: %v", fs.Args())
	}
	ep, err := resolveTelemetryEndpoint(*endpoint)
	if err != nil {
		return zero, err
	}
	return overviewRequest{
		endpoint:        ep.BaseURL,
		controlFallback: ep.ControlFallback,
		asJSON:          *asJSON,
	}, nil
}

func writeOverviewTable(w io.Writer, doc overviewDoc) error {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	if _, err := fmt.Fprintln(tw, "SYSTEMS\tQUEUED_JOBS\tAWAITING_APPROVAL\tSNAPSHOT_CURSOR"); err != nil {
		return err
	}
	cursor := doc.SnapshotCursor
	if cursor == "" {
		cursor = "-"
	}
	if _, err := fmt.Fprintf(tw, "%d\t%d\t%d\t%s\n", doc.Systems, doc.QueuedJobs, doc.AwaitingApprovalJobs, cursor); err != nil {
		return err
	}
	return tw.Flush()
}
