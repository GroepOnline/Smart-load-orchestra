// Package resources implements chef-cli profile and cache-store inspection commands.
package resources

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"text/tabwriter"

	"github.com/spf13/pflag"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// EndpointResolver resolves the control plane endpoint from a CLI flag or env/context.
type EndpointResolver func(flagValue string) (string, error)

// ReadFunc performs an authenticated GET against the resolved control plane endpoint and path.
type ReadFunc func(ctx context.Context, endpoint, path string) ([]byte, error)

// IDValidator validates a positional resource identifier.
type IDValidator func(raw, label string) (string, error)

// CommandFunc matches the cliapp command handler signature.
type CommandFunc func(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error

// Deps supplies endpoint resolution and authenticated read callbacks from cliapp.
type Deps struct {
	ControlEnvName  string
	ResolveEndpoint EndpointResolver
	Read            ReadFunc
	ValidateID      IDValidator
}

type profileListPage struct {
	Items      []domain.ExecutionProfile `json:"items"`
	NextCursor string                    `json:"next_cursor,omitempty"`
}

type cacheStoreListPage struct {
	Items      []domain.CacheStore `json:"items"`
	NextCursor string              `json:"next_cursor,omitempty"`
}

// ProfileCommand returns the chef-cli `profile` command handler.
func ProfileCommand(deps Deps) CommandFunc {
	return func(ctx context.Context, args []string, _ io.Reader, stdout, stderr io.Writer) error {
		return runResourceCommand(ctx, deps, resourceSpec{
			name:        "profile",
			idLabel:     "profile id",
			basePath:    "/v1/control/profiles",
			usage:       profileUsage,
			renderList:  writeProfileListTable,
			renderEntry: writeProfileDetailTable,
		}, args, stdout, stderr)
	}
}

// CacheStoreCommand returns the chef-cli `cache-store` command handler.
func CacheStoreCommand(deps Deps) CommandFunc {
	return func(ctx context.Context, args []string, _ io.Reader, stdout, stderr io.Writer) error {
		return runResourceCommand(ctx, deps, resourceSpec{
			name:        "cache-store",
			idLabel:     "cache store id",
			basePath:    "/v1/control/cache-stores",
			usage:       cacheStoreUsage,
			renderList:  writeCacheStoreListTable,
			renderEntry: writeCacheStoreDetailTable,
		}, args, stdout, stderr)
	}
}

type resourceSpec struct {
	name        string
	idLabel     string
	basePath    string
	usage       func(io.Writer)
	renderList  func(io.Writer, []byte) error
	renderEntry func(io.Writer, []byte) error
}

func profileUsage(w io.Writer) {
	_, _ = fmt.Fprint(w, `Usage:
  chef-cli profile list [--cursor <cursor>] [--json] [--endpoint <url>]
  chef-cli profile get <profileId> [--json] [--endpoint <url>]
  chef-cli profile <profileId> [--json] [--endpoint <url>]
`)
}

func cacheStoreUsage(w io.Writer) {
	_, _ = fmt.Fprint(w, `Usage:
  chef-cli cache-store list [--cursor <cursor>] [--json] [--endpoint <url>]
  chef-cli cache-store get <cacheStoreId> [--json] [--endpoint <url>]
  chef-cli cache-store <cacheStoreId> [--json] [--endpoint <url>]
`)
}

func runResourceCommand(ctx context.Context, deps Deps, spec resourceSpec, args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		spec.usage(stderr)
		return fmt.Errorf("%s requires a subcommand (list or get) or %s", spec.name, spec.idLabel)
	}
	sub, rest, found := extractSubcommand(args)
	if found {
		switch sub {
		case "list":
			return runList(ctx, deps, spec, rest, stdout, stderr)
		case "get":
			return runGet(ctx, deps, spec, rest, stdout, stderr)
		}
	}
	if hasHelpArg(args) {
		spec.usage(stdout)
		return nil
	}
	return runGet(ctx, deps, spec, args, stdout, stderr)
}

func extractSubcommand(args []string) (string, []string, bool) {
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			return "", nil, false
		}
		if strings.HasPrefix(arg, "-") {
			if (arg == "--endpoint" || arg == "--cursor") && i+1 < len(args) {
				i++
			}
			continue
		}
		if arg == "list" || arg == "get" {
			rem := make([]string, 0, len(args)-1)
			rem = append(rem, args[:i]...)
			rem = append(rem, args[i+1:]...)
			return arg, rem, true
		}
		return "", nil, false
	}
	return "", nil, false
}

func hasHelpArg(args []string) bool {
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			return false
		}
		if arg == "-h" || arg == "--help" || arg == "help" {
			return true
		}
		if (arg == "--endpoint" || arg == "--cursor") && i+1 < len(args) {
			i++
		}
	}
	return false
}

func runList(ctx context.Context, deps Deps, spec resourceSpec, args []string, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet(spec.name+" list", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+deps.ControlEnvName+")")
	cursor := fs.String("cursor", "", "exclusive pagination cursor from the previous page")
	asJSON := fs.Bool("json", false, "emit raw JSON response")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("%s list takes no positional arguments, got %v", spec.name, fs.Args())
	}
	ep, err := deps.ResolveEndpoint(*endpoint)
	if err != nil {
		return err
	}
	path := spec.basePath
	if c := strings.TrimSpace(*cursor); c != "" {
		q := url.Values{}
		q.Set("cursor", c)
		path += "?" + q.Encode()
	}
	body, err := deps.Read(ctx, ep, path)
	if err != nil {
		return err
	}
	if *asJSON {
		return writeRawJSON(stdout, body)
	}
	return spec.renderList(stdout, body)
}

func runGet(ctx context.Context, deps Deps, spec resourceSpec, args []string, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet(spec.name+" get", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+deps.ControlEnvName+")")
	asJSON := fs.Bool("json", false, "emit raw JSON response")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 1 {
		return fmt.Errorf("%s get requires exactly one %s", spec.name, spec.idLabel)
	}
	id, err := deps.ValidateID(fs.Arg(0), spec.idLabel)
	if err != nil {
		return err
	}
	ep, err := deps.ResolveEndpoint(*endpoint)
	if err != nil {
		return err
	}
	body, err := deps.Read(ctx, ep, spec.basePath+"/"+id)
	if err != nil {
		return err
	}
	if *asJSON {
		return writeRawJSON(stdout, body)
	}
	return spec.renderEntry(stdout, body)
}

func writeRawJSON(w io.Writer, body []byte) error {
	if _, err := w.Write(body); err != nil {
		return err
	}
	if len(body) == 0 || body[len(body)-1] != '\n' {
		_, err := w.Write([]byte{'\n'})
		return err
	}
	return nil
}

func writeProfileListTable(w io.Writer, body []byte) error {
	var page profileListPage
	if err := json.Unmarshal(body, &page); err != nil {
		return fmt.Errorf("decode profiles list: %w", err)
	}
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	if _, err := fmt.Fprintln(tw, "ID\tCACHE_STORE_ID\tCACHE_POLICY\tSERVICE_TEMPLATES\tTIMEOUT_SEC"); err != nil {
		return err
	}
	for _, p := range page.Items {
		cacheStore := "-"
		if p.CacheStoreID != nil && strings.TrimSpace(*p.CacheStoreID) != "" {
			cacheStore = strings.TrimSpace(*p.CacheStoreID)
		}
		policy := p.CachePolicy
		if policy == "" {
			policy = "-"
		}
		if _, err := fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%d\n", p.ID, cacheStore, policy, formatServiceTemplateNames(p.ServiceTemplates), p.TimeoutSec); err != nil {
			return err
		}
	}
	if err := tw.Flush(); err != nil {
		return err
	}
	if page.NextCursor != "" {
		_, err := fmt.Fprintf(w, "next_cursor: %s\n", page.NextCursor)
		return err
	}
	return nil
}

func writeProfileDetailTable(w io.Writer, body []byte) error {
	var p domain.ExecutionProfile
	if err := json.Unmarshal(body, &p); err != nil {
		return fmt.Errorf("decode profile: %w", err)
	}
	cacheStore := "-"
	if p.CacheStoreID != nil && strings.TrimSpace(*p.CacheStoreID) != "" {
		cacheStore = strings.TrimSpace(*p.CacheStoreID)
	}
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	rows := [][2]string{
		{"ID", p.ID},
		{"REVISION", strconv.FormatInt(p.Revision, 10)},
		{"CACHE_POLICY", orDash(p.CachePolicy)},
		{"CACHE_STORE_ID", cacheStore},
		{"TIMEOUT_SEC", strconv.FormatInt(p.TimeoutSec, 10)},
		{"ISOLATION_ORDER", orDash(strings.Join(p.PreferredIsolationOrder, ","))},
		{"SERVICE_TEMPLATES", formatServiceTemplateNames(p.ServiceTemplates)},
	}
	for _, row := range rows {
		if _, err := fmt.Fprintf(tw, "%s\t%s\n", row[0], row[1]); err != nil {
			return err
		}
	}
	if err := tw.Flush(); err != nil {
		return err
	}
	if len(p.ServiceTemplates) == 0 {
		return nil
	}
	if _, err := fmt.Fprintln(w, "\nSERVICE_TEMPLATES:"); err != nil {
		return err
	}
	stw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	if _, err := fmt.Fprintln(stw, "NAME\tIMAGE\tPORTS\tCPU_MILLIS\tMEMORY_BYTES"); err != nil {
		return err
	}
	names := make([]string, 0, len(p.ServiceTemplates))
	for name := range p.ServiceTemplates {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		tpl := p.ServiceTemplates[name]
		if _, err := fmt.Fprintf(stw, "%s\t%s\t%s\t%d\t%d\n", name, tpl.Image, formatPorts(tpl.Ports), tpl.Resources.CPUMillis, tpl.Resources.MemoryBytes); err != nil {
			return err
		}
	}
	return stw.Flush()
}

func writeCacheStoreListTable(w io.Writer, body []byte) error {
	var page cacheStoreListPage
	if err := json.Unmarshal(body, &page); err != nil {
		return fmt.Errorf("decode cache-stores list: %w", err)
	}
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	if _, err := fmt.Fprintln(tw, "ID\tENDPOINT\tBUCKET\tSECRET_REF\tPRESIGN_TTL_SEC\tNAMESPACES"); err != nil {
		return err
	}
	for _, cs := range page.Items {
		ns := formatNamespaces(cs.NamespacePolicy)
		if _, err := fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%d\t%s\n", cs.ID, orDash(cs.Endpoint), orDash(cs.Bucket), orDash(cs.SecretRef), cs.PresignTTLSec, ns); err != nil {
			return err
		}
	}
	if err := tw.Flush(); err != nil {
		return err
	}
	if page.NextCursor != "" {
		_, err := fmt.Fprintf(w, "next_cursor: %s\n", page.NextCursor)
		return err
	}
	return nil
}

func writeCacheStoreDetailTable(w io.Writer, body []byte) error {
	var cs domain.CacheStore
	if err := json.Unmarshal(body, &cs); err != nil {
		return fmt.Errorf("decode cache-store: %w", err)
	}
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	rows := [][2]string{
		{"ID", cs.ID},
		{"REVISION", strconv.FormatInt(cs.Revision, 10)},
		{"ENDPOINT", orDash(cs.Endpoint)},
		{"BUCKET", orDash(cs.Bucket)},
		{"SECRET_REF", orDash(cs.SecretRef)},
		{"PRESIGN_TTL_SEC", strconv.FormatInt(cs.PresignTTLSec, 10)},
		{"PART_SIZE_BYTES", strconv.FormatInt(cs.PartSizeBytes, 10)},
		{"TRUSTED_NAMESPACE", orDash(cs.NamespacePolicy.Trusted)},
		{"UNTRUSTED_NAMESPACE", orDash(cs.NamespacePolicy.Untrusted)},
	}
	for _, row := range rows {
		if _, err := fmt.Fprintf(tw, "%s\t%s\n", row[0], row[1]); err != nil {
			return err
		}
	}
	return tw.Flush()
}

func formatServiceTemplateNames(templates map[string]domain.ServiceTemplate) string {
	if len(templates) == 0 {
		return "-"
	}
	names := make([]string, 0, len(templates))
	for name := range templates {
		names = append(names, name)
	}
	slices.Sort(names)
	return strings.Join(names, ",")
}

func formatPorts(ports []int) string {
	if len(ports) == 0 {
		return "-"
	}
	out := make([]string, len(ports))
	for i, p := range ports {
		out[i] = strconv.Itoa(p)
	}
	return strings.Join(out, ",")
}

func formatNamespaces(ns domain.NamespacePolicy) string {
	if ns.Trusted == "" && ns.Untrusted == "" {
		return "-"
	}
	return fmt.Sprintf("trusted=%s,untrusted=%s", orDash(ns.Trusted), orDash(ns.Untrusted))
}

func orDash(s string) string {
	if strings.TrimSpace(s) == "" {
		return "-"
	}
	return s
}
