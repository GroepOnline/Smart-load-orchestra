package cluster

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/spf13/pflag"
)

const contextUsageText = `Usage:
  chef-cli context list [--json]
  chef-cli context current [--json]
  chef-cli context use <name> [--json]
  chef-cli context set <name> --endpoint <url> [--telemetry-endpoint <url>] [--issuer <url>] [--resource <url>] [--client-id <id>] [--use] [--json]
  chef-cli context delete <name> [--json]
`

// Command returns the chef-cli command handler for `chef-cli context <subcommand>`.
func Command() func(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	return runContextCmd
}

func runContextCmd(_ context.Context, args []string, _ io.Reader, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		_, _ = fmt.Fprint(stderr, contextUsageText)
		return errors.New("context requires a subcommand (list, current, use, set, or delete)")
	}
	if args[0] == "-h" || args[0] == "--help" || args[0] == "help" {
		_, _ = fmt.Fprint(stdout, contextUsageText)
		return nil
	}
	switch args[0] {
	case "list":
		return contextListCmd(args[1:], stdout, stderr)
	case "current":
		return contextCurrentCmd(args[1:], stdout, stderr)
	case "use":
		return contextUseCmd(args[1:], stdout, stderr)
	case "set":
		return contextSetCmd(args[1:], stdout, stderr)
	case "delete":
		return contextDeleteCmd(args[1:], stdout, stderr)
	default:
		_, _ = fmt.Fprint(stderr, contextUsageText)
		return fmt.Errorf("unknown context subcommand %q (expected list, current, use, set, or delete)", args[0])
	}
}

type contextListItem struct {
	Name              string `json:"name"`
	Current           bool   `json:"current"`
	ControlEndpoint   string `json:"control_endpoint"`
	TelemetryEndpoint string `json:"telemetry_endpoint,omitempty"`
	Issuer            string `json:"issuer,omitempty"`
	Resource          string `json:"resource,omitempty"`
	ClientID          string `json:"client_id,omitempty"`
}

func contextListCmd(args []string, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet("context list", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	asJSON := fs.Bool("json", false, "emit contexts as JSON")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("context list does not accept positional arguments: %v", fs.Args())
	}
	cfg, err := LoadContexts()
	if err != nil {
		return err
	}
	names := SortedContextNames(cfg)
	items := make([]contextListItem, 0, len(names))
	for _, name := range names {
		p := cfg.Contexts[name]
		items = append(items, contextListItem{
			Name:              name,
			Current:           name == cfg.CurrentContext,
			ControlEndpoint:   p.ControlEndpoint,
			TelemetryEndpoint: p.TelemetryEndpoint,
			Issuer:            p.Issuer,
			Resource:          p.Resource,
			ClientID:          p.ClientID,
		})
	}
	if *asJSON {
		return writeJSON(stdout, struct {
			CurrentContext string            `json:"current_context,omitempty"`
			Contexts       []contextListItem `json:"contexts"`
		}{
			CurrentContext: cfg.CurrentContext,
			Contexts:       items,
		})
	}
	if len(items) == 0 {
		_, err := fmt.Fprintln(stdout, "No contexts configured. Run 'chef-cli login --endpoint <url>' or 'chef-cli context set <name> --endpoint <url>'.")
		return err
	}
	for _, item := range items {
		marker := " "
		if item.Current {
			marker = "*"
		}
		line := fmt.Sprintf("%s %s\t%s", marker, item.Name, item.ControlEndpoint)
		if item.TelemetryEndpoint != "" {
			line += fmt.Sprintf("\ttelemetry=%s", item.TelemetryEndpoint)
		}
		if item.Issuer != "" {
			line += fmt.Sprintf("\tissuer=%s", item.Issuer)
		}
		if _, err := fmt.Fprintln(stdout, line); err != nil {
			return err
		}
	}
	return nil
}

func contextCurrentCmd(args []string, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet("context current", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	asJSON := fs.Bool("json", false, "emit current context as JSON")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("context current does not accept positional arguments: %v", fs.Args())
	}
	active, err := ResolveActiveContext("")
	if err != nil {
		return err
	}
	if active == nil {
		return errors.New("no current context configured")
	}
	if *asJSON {
		return writeJSON(stdout, struct {
			Name              string `json:"name"`
			Source            string `json:"source"`
			ControlEndpoint   string `json:"control_endpoint"`
			TelemetryEndpoint string `json:"telemetry_endpoint,omitempty"`
			Issuer            string `json:"issuer,omitempty"`
			Resource          string `json:"resource,omitempty"`
			ClientID          string `json:"client_id,omitempty"`
		}{
			Name:              active.Name,
			Source:            active.Source,
			ControlEndpoint:   active.Profile.ControlEndpoint,
			TelemetryEndpoint: active.Profile.TelemetryEndpoint,
			Issuer:            active.Profile.Issuer,
			Resource:          active.Profile.Resource,
			ClientID:          active.Profile.ClientID,
		})
	}
	_, err = fmt.Fprintln(stdout, active.Name)
	return err
}

func contextUseCmd(args []string, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet("context use", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	asJSON := fs.Bool("json", false, "emit result as JSON")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 1 {
		return errors.New("context use requires exactly one context name")
	}
	name, err := ValidateContextName(fs.Arg(0))
	if err != nil {
		return err
	}
	cfg, err := LoadContexts()
	if err != nil {
		return err
	}
	prof, ok := cfg.Contexts[name]
	if !ok {
		return fmt.Errorf("%w: %q", ErrContextNotFound, name)
	}
	cfg.CurrentContext = name
	if err := SaveContexts(cfg); err != nil {
		return err
	}
	if *asJSON {
		return writeJSON(stdout, struct {
			CurrentContext  string `json:"current_context"`
			ControlEndpoint string `json:"control_endpoint"`
		}{
			CurrentContext:  name,
			ControlEndpoint: prof.ControlEndpoint,
		})
	}
	_, err = fmt.Fprintf(stdout, "Switched to context %q (%s).\n", name, prof.ControlEndpoint)
	return err
}

func contextSetCmd(args []string, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet("context set", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpointFlag := fs.String("endpoint", "", "control plane base URL")
	telemetryFlag := fs.String("telemetry-endpoint", "", "optional telemetry plane base URL")
	issuerFlag := fs.String("issuer", "", "optional OAuth 2.1 issuer URL")
	resourceFlag := fs.String("resource", "", "optional RFC 8707 resource audience URL")
	clientIDFlag := fs.String("client-id", "", "optional OAuth client ID")
	useFlag := fs.Bool("use", false, "activate this context as current_context")
	asJSON := fs.Bool("json", false, "emit result as JSON")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 1 {
		return errors.New("context set requires exactly one context name")
	}
	name, err := ValidateContextName(fs.Arg(0))
	if err != nil {
		return err
	}
	cfg, err := LoadContexts()
	if err != nil {
		return err
	}
	prof := cfg.Contexts[name]
	applyContextSetFlags(fs, &prof, *endpointFlag, *telemetryFlag, *issuerFlag, *resourceFlag, *clientIDFlag)
	if prof.ControlEndpoint == "" {
		return errors.New("context set requires --endpoint when creating a new context")
	}
	valid, err := prof.Validate()
	if err != nil {
		return err
	}
	cfg.Contexts[name] = valid
	if *useFlag || cfg.CurrentContext == "" {
		cfg.CurrentContext = name
	}
	if err := SaveContexts(cfg); err != nil {
		return err
	}
	if *asJSON {
		return writeJSON(stdout, struct {
			Name    string         `json:"name"`
			Current bool           `json:"current"`
			Profile ContextProfile `json:"profile"`
		}{
			Name:    name,
			Current: cfg.CurrentContext == name,
			Profile: valid,
		})
	}
	_, err = fmt.Fprintf(stdout, "Saved context %q (%s).\n", name, valid.ControlEndpoint)
	return err
}

func applyContextSetFlags(fs *pflag.FlagSet, prof *ContextProfile, endpoint, telemetry, issuer, resource, clientID string) {
	if fs.Changed("endpoint") {
		prof.ControlEndpoint = strings.TrimSpace(endpoint)
	}
	if fs.Changed("telemetry-endpoint") {
		prof.TelemetryEndpoint = strings.TrimSpace(telemetry)
	}
	if fs.Changed("issuer") {
		prof.Issuer = strings.TrimSpace(issuer)
	}
	if fs.Changed("resource") {
		prof.Resource = strings.TrimSpace(resource)
	}
	if fs.Changed("client-id") {
		prof.ClientID = strings.TrimSpace(clientID)
	}
}

func contextDeleteCmd(args []string, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet("context delete", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	asJSON := fs.Bool("json", false, "emit result as JSON")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 1 {
		return errors.New("context delete requires exactly one context name")
	}
	name, err := ValidateContextName(fs.Arg(0))
	if err != nil {
		return err
	}
	cfg, err := LoadContexts()
	if err != nil {
		return err
	}
	if _, ok := cfg.Contexts[name]; !ok {
		return fmt.Errorf("%w: %q", ErrContextNotFound, name)
	}
	delete(cfg.Contexts, name)
	clearedCurrent := false
	if cfg.CurrentContext == name {
		cfg.CurrentContext = ""
		clearedCurrent = true
	}
	if err := SaveContexts(cfg); err != nil {
		return err
	}
	if *asJSON {
		return writeJSON(stdout, struct {
			Deleted        string `json:"deleted"`
			ClearedCurrent bool   `json:"cleared_current"`
		}{
			Deleted:        name,
			ClearedCurrent: clearedCurrent,
		})
	}
	_, err = fmt.Fprintf(stdout, "Deleted context %q.\n", name)
	return err
}

func writeJSON(w io.Writer, v any) error {
	raw, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	if _, err := w.Write(raw); err != nil {
		return err
	}
	if !bytes.HasSuffix(raw, []byte("\n")) {
		_, err := fmt.Fprintln(w)
		return err
	}
	return nil
}
