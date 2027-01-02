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

type overviewCacheTelemetryDoc struct {
	HitRate             float64 `json:"hit_rate"`
	Hits                int64   `json:"hits"`
	Misses              int64   `json:"misses"`
	RemoteHits          int64   `json:"remote_hits"`
	RemoteMisses        int64   `json:"remote_misses"`
	RemoteDownloadBytes int64   `json:"remote_download_bytes"`
	RemoteUploadBytes   int64   `json:"remote_upload_bytes"`
	SampleAttempts      int     `json:"sample_attempts"`
}

type overviewDoc struct {
	SnapshotCursor       string                     `json:"snapshot_cursor"`
	Systems              int                        `json:"systems"`
	QueuedJobs           int                        `json:"queued_jobs"`
	AwaitingApprovalJobs int                        `json:"awaiting_approval_jobs"`
	ActiveSidecars       *int                       `json:"active_sidecars,omitempty"`
	CacheTelemetry       *overviewCacheTelemetryDoc `json:"cache_telemetry,omitempty"`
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
	if _, err := fmt.Fprintln(tw, "SYSTEMS\tQUEUED_JOBS\tAWAITING_APPROVAL\tACTIVE_SIDECARS\tCACHE_HIT_RATE\tCACHE_DL\tCACHE_UL\tSNAPSHOT_CURSOR"); err != nil {
		return err
	}
	cursor := doc.SnapshotCursor
	if cursor == "" {
		cursor = "-"
	}
	sidecars := "-"
	if doc.ActiveSidecars != nil {
		sidecars = fmt.Sprintf("%d", *doc.ActiveSidecars)
	}
	hitRate, dl, ul := "-", "-", "-"
	if doc.CacheTelemetry != nil && doc.CacheTelemetry.SampleAttempts > 0 {
		hitRate = fmt.Sprintf("%.1f%%", doc.CacheTelemetry.HitRate*100.0)
		dl = formatBytesCompact(doc.CacheTelemetry.RemoteDownloadBytes)
		ul = formatBytesCompact(doc.CacheTelemetry.RemoteUploadBytes)
	}
	if _, err := fmt.Fprintf(tw, "%d\t%d\t%d\t%s\t%s\t%s\t%s\t%s\n", doc.Systems, doc.QueuedJobs, doc.AwaitingApprovalJobs, sidecars, hitRate, dl, ul, cursor); err != nil {
		return err
	}
	return tw.Flush()
}

func formatBytesCompact(b int64) string {
	switch {
	case b >= 1<<30:
		return fmt.Sprintf("%.1fGiB", float64(b)/float64(1<<30))
	case b >= 1<<20:
		return fmt.Sprintf("%.1fMiB", float64(b)/float64(1<<20))
	case b >= 1<<10:
		return fmt.Sprintf("%.1fKiB", float64(b)/float64(1<<10))
	default:
		return fmt.Sprintf("%dB", b)
	}
}
