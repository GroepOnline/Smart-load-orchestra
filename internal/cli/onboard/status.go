package onboard

import (
	"context"
	"errors"
	"fmt"
	"io"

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
	st, err := FetchStatus(ctx, ep, r.apiDo)
	if err != nil {
		return err
	}
	return writeStatusOutput(stdout, o, st)
}

func writeStatusOutput(stdout io.Writer, o statusOptions, st Status) error {
	if o.nonInteractive {
		return writeJSON(stdout, st)
	}
	_, _ = fmt.Fprintf(stdout, "Bootstrapped: %t\n", st.Bootstrapped)
	_, _ = fmt.Fprintf(stdout, "Cluster revision: %s (config_revision=%d, dispatch_mode=%s)\n",
		st.ETag, st.ConfigRevision, valueOrNone(st.DispatchMode))
	_, _ = fmt.Fprintf(stdout, "Defaults: pool=%s profile=%s source=%s\n",
		valueOrNone(st.DefaultPoolID), valueOrNone(st.DefaultProfileID), valueOrNone(st.DefaultSourceID))
	_, _ = fmt.Fprintf(stdout, "Inventory: pools=%d profiles=%d sources=%d rules=%d systems=%d (online=%d)\n",
		len(st.Pools), len(st.Profiles), st.SourceCount, st.RuleCount, st.SystemCount, st.OnlineSystemCount)
	for _, pool := range st.Pools {
		_, _ = fmt.Fprintf(stdout, "  Pool: %s (%s)\n", pool.ID, pool.Name)
	}
	for _, profile := range st.Profiles {
		_, _ = fmt.Fprintf(stdout, "  Profile: %s (timeout=%ds, cache=%s)\n",
			profile.ID, profile.TimeoutSec, valueOrNone(profile.CachePolicy))
	}
	if len(st.ReadinessHints) == 0 {
		_, _ = fmt.Fprintln(stdout, "Readiness hints: none")
		return nil
	}
	for _, hint := range st.ReadinessHints {
		_, _ = fmt.Fprintf(stdout, "Hint: %s\n", hint)
	}
	return nil
}

func valueOrNone(v string) string {
	if v == "" {
		return "<none>"
	}
	return v
}
