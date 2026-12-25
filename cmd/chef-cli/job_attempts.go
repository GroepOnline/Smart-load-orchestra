package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"strings"

	"github.com/spf13/pflag"
)

type jobAttemptSummary struct {
	ID string `json:"id"`
}

type jobAttemptsPage struct {
	Items      []jobAttemptSummary `json:"items"`
	NextCursor string              `json:"next_cursor,omitempty"`
}

func jobAttemptsPath(jobID, cursor string) string {
	path := "/v1/telemetry/jobs/" + jobID + "/attempts"
	if cursor != "" {
		q := url.Values{}
		q.Set("cursor", cursor)
		path += "?" + q.Encode()
	}
	return path
}

func jobAttemptsCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet("job attempts", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", telemetryEndpointFlagHelp)
	cursor := fs.String("cursor", "", "exclusive pagination cursor from the previous page")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 1 {
		return fmt.Errorf("job attempts requires exactly one job id")
	}
	jobID, err := resourceID(fs.Arg(0), "job id")
	if err != nil {
		return err
	}
	ep, err := resolveTelemetryEndpoint(*endpoint)
	if err != nil {
		return err
	}
	return telemetryGetPath(ctx, ep.baseURL, ep.controlFallback, jobAttemptsPath(jobID, strings.TrimSpace(*cursor)), stdout)
}

func parseAttemptOrJobTarget(fs *pflag.FlagSet, jobFlag, commandName, argLabel string) (string, string, error) {
	hasJob := fs.Changed("job")
	if hasJob && fs.NArg() > 0 {
		return "", "", fmt.Errorf("%s cannot combine a positional attempt id with --job", commandName)
	}
	if hasJob {
		jobID, err := resourceID(jobFlag, "job id")
		if err != nil {
			return "", "", err
		}
		return "", jobID, nil
	}
	if fs.NArg() != 1 {
		return "", "", fmt.Errorf("%s requires either one attempt id or --job <jobId>", commandName)
	}
	attID, err := resourceID(fs.Arg(0), argLabel)
	if err != nil {
		return "", "", err
	}
	return attID, "", nil
}

func fetchJobAttemptsPage(ctx context.Context, endpoint string, controlFallback bool, jobID, cursor string) (jobAttemptsPage, error) {
	path := jobAttemptsPath(jobID, cursor)
	body, err := telemetryGetJSONBody(ctx, endpoint, controlFallback, path)
	if err != nil {
		return jobAttemptsPage{}, err
	}
	var page jobAttemptsPage
	if err := json.Unmarshal(body, &page); err != nil {
		return jobAttemptsPage{}, fmt.Errorf("decode %s response: %w", path, err)
	}
	return page, nil
}

func resolveTargetAttemptID(ctx context.Context, endpoint string, controlFallback bool, attemptID, jobID string) (string, error) {
	if attemptID != "" {
		return attemptID, nil
	}
	if jobID == "" {
		return "", fmt.Errorf("missing attempt id or job id")
	}
	cursor := ""
	seen := map[string]bool{}
	latest := ""
	for {
		page, err := fetchJobAttemptsPage(ctx, endpoint, controlFallback, jobID, cursor)
		if err != nil {
			return "", err
		}
		for _, item := range page.Items {
			if strings.TrimSpace(item.ID) != "" {
				latest = item.ID
			}
		}
		if page.NextCursor == "" || seen[page.NextCursor] {
			break
		}
		seen[page.NextCursor] = true
		cursor = page.NextCursor
	}
	if latest == "" {
		return "", fmt.Errorf("job %q has no attempts yet", jobID)
	}
	return resourceID(latest, "attempt id")
}
