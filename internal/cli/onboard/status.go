package onboard

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/spf13/pflag"
)

type statusOptions struct {
	endpoint       string
	nonInteractive bool
}

func parseStatusFlags(args []string, stderr io.Writer) (statusOptions, bool, error) {
	fs := pflag.NewFlagSet("onboard status", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	var o statusOptions
	fs.StringVar(&o.endpoint, "endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	fs.BoolVar(&o.nonInteractive, "non-interactive", false, "emit machine-readable JSON output")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return o, true, nil
		}
		return o, false, err
	}
	if fs.NArg() != 0 {
		return o, false, fmt.Errorf("onboard status takes no positional arguments, got %v", fs.Args())
	}
	return o, false, nil
}

func (r runner) statusCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	o, helpShown, err := parseStatusFlags(args, stderr)
	if err != nil || helpShown {
		return err
	}
	ep, err := r.resolveEndpoint(o.endpoint)
	if err != nil {
		return err
	}
	status, err := FetchStatus(ctx, ep, r.apiDo)
	if err != nil {
		return err
	}
	return writeStatusOutput(stdout, o, status)
}

func writeStatusOutput(stdout io.Writer, o statusOptions, status Status) error {
	if o.nonInteractive {
		return writeJSON(stdout, status)
	}
	_, _ = fmt.Fprintf(stdout, "Bootstrapped: %t\n", status.Bootstrapped)
	_, _ = fmt.Fprintf(stdout, "Cluster revision: %s (config_revision=%d, dispatch_mode=%s)\n",
		displayOrNone(status.ETag), status.ConfigRevision, displayOrNone(status.DispatchMode))
	_, _ = fmt.Fprintf(stdout, "Defaults: pool=%s profile=%s source=%s\n",
		displayOrNone(status.DefaultPoolID), displayOrNone(status.DefaultProfileID), displayOrNone(status.DefaultSourceID))
	_, _ = fmt.Fprintf(stdout, "Inventory: pools=%d profiles=%d sources=%d rules=%d systems=%d/%d online\n",
		len(status.Pools), len(status.Profiles), status.SourceCount, status.RuleCount, status.OnlineSystemCount, status.SystemCount)
	for _, p := range status.Pools {
		_, _ = fmt.Fprintf(stdout, "  Pool: %s (%s)\n", p.ID, p.Name)
	}
	for _, pr := range status.Profiles {
		_, _ = fmt.Fprintf(stdout, "  Profile: %s (timeout=%ds, cache=%s)\n", pr.ID, pr.TimeoutSec, pr.CachePolicy)
	}
	if len(status.ReadinessHints) == 0 {
		_, _ = fmt.Fprintln(stdout, "Readiness hints: none")
		return nil
	}
	for _, hint := range status.ReadinessHints {
		_, _ = fmt.Fprintf(stdout, "Hint: %s\n", hint)
	}
	return nil
}

func displayOrNone(v string) string {
	if trimmed := strings.TrimSpace(v); trimmed != "" {
		return trimmed
	}
	return "(none)"
}
