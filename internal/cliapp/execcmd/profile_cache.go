// Package execcmd implements chef-cli execution profile, cache-store,
// sidecar/output-input flag parsing, and attempt table formatting helpers.
package execcmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"text/tabwriter"

	"github.com/spf13/pflag"

	"github.com/GroepOnline/Smart-load-orchestra/internal/cliapp/clibase"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type profileListPage struct {
	Items      []domain.ExecutionProfile `json:"items"`
	NextCursor string                    `json:"next_cursor,omitempty"`
}

type cacheStoreListPage struct {
	Items      []domain.CacheStore `json:"items"`
	NextCursor string              `json:"next_cursor,omitempty"`
}

// ProfileCommand returns the command handler for `chef-cli profile`.
func ProfileCommand() clibase.CommandFunc { return profileCmd }

// CacheStoreCommand returns the command handler for `chef-cli cache-store`.
func CacheStoreCommand() clibase.CommandFunc { return cacheStoreCmd }

func isProfileOrCacheSubcommand(arg string) bool {
	return arg == "list" || arg == "get"
}

func profileOrCacheFlagTakesValue(flag string) bool {
	return flag == "--endpoint" || flag == "--cursor"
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

func profileCmd(ctx context.Context, args []string, _ io.Reader, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		profileUsage(stderr)
		return fmt.Errorf("profile requires a subcommand (list, get) or profile id")
	}
	if action, remaining, ok := clibase.ExtractCommandAction(args, profileOrCacheFlagTakesValue, isProfileOrCacheSubcommand); ok {
		if action == "list" {
			return profileListCmd(ctx, remaining, stdout, stderr)
		}
		return profileGetCmd(ctx, remaining, stdout, stderr)
	}
	if clibase.HasCommandHelpArg(args, profileOrCacheFlagTakesValue) {
		profileUsage(stdout)
		return nil
	}
	return profileGetCmd(ctx, args, stdout, stderr)
}

func cacheStoreCmd(ctx context.Context, args []string, _ io.Reader, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		cacheStoreUsage(stderr)
		return fmt.Errorf("cache-store requires a subcommand (list, get) or cache store id")
	}
	if action, remaining, ok := clibase.ExtractCommandAction(args, profileOrCacheFlagTakesValue, isProfileOrCacheSubcommand); ok {
		if action == "list" {
			return cacheStoreListCmd(ctx, remaining, stdout, stderr)
		}
		return cacheStoreGetCmd(ctx, remaining, stdout, stderr)
	}
	if clibase.HasCommandHelpArg(args, profileOrCacheFlagTakesValue) {
		cacheStoreUsage(stdout)
		return nil
	}
	return cacheStoreGetCmd(ctx, args, stdout, stderr)
}

func parseControlListFlags(name string, args []string, stderr io.Writer) (string, string, bool, error) {
	fs := pflag.NewFlagSet(name, pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+clibase.EnvControlEndpoint+")")
	cursor := fs.String("cursor", "", "exclusive cursor from the previous page")
	asJSON := fs.Bool("json", false, "emit raw JSON response")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return "", "", false, clibase.ErrHelpShown
		}
		return "", "", false, err
	}
	if fs.NArg() != 0 {
		return "", "", false, fmt.Errorf("unexpected arguments: %v", fs.Args())
	}
	ep, err := clibase.ResolveEndpoint(*endpoint)
	if err != nil {
		return "", "", false, err
	}
	return ep, strings.TrimSpace(*cursor), *asJSON, nil
}

func parseControlGetFlags(name, idLabel string, args []string, stderr io.Writer) (string, string, bool, error) {
	fs := pflag.NewFlagSet(name, pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+clibase.EnvControlEndpoint+")")
	asJSON := fs.Bool("json", false, "emit raw JSON response")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return "", "", false, clibase.ErrHelpShown
		}
		return "", "", false, err
	}
	if fs.NArg() != 1 {
		return "", "", false, fmt.Errorf("%s requires exactly one %s", name, idLabel)
	}
	id, err := clibase.ResourceID(fs.Arg(0), idLabel)
	if err != nil {
		return "", "", false, err
	}
	ep, err := clibase.ResolveEndpoint(*endpoint)
	if err != nil {
		return "", "", false, err
	}
	return ep, id, *asJSON, nil
}

func buildCursorPath(basePath, cursor string) string {
	if cursor == "" {
		return basePath
	}
	q := url.Values{}
	q.Set("cursor", cursor)
	return basePath + "?" + q.Encode()
}

func profileListCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	ep, cursor, asJSON, err := parseControlListFlags("profile list", args, stderr)
	if errors.Is(err, clibase.ErrHelpShown) {
		return nil
	}
	if err != nil {
		return err
	}
	path := buildCursorPath("/v1/control/profiles", cursor)
	body, err := clibase.APIDoRead(ctx, http.MethodGet, ep+path, path, nil, nil, false)
	if err != nil {
		return err
	}
	if asJSON {
		return clibase.WriteBody(stdout, body)
	}
	var page profileListPage
	if err := json.Unmarshal(body, &page); err != nil {
		return fmt.Errorf("decode %s response: %w", path, err)
	}
	return writeProfilesTable(stdout, page)
}

func profileGetCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	ep, id, asJSON, err := parseControlGetFlags("profile get", "profile id", args, stderr)
	if errors.Is(err, clibase.ErrHelpShown) {
		return nil
	}
	if err != nil {
		return err
	}
	path := "/v1/control/profiles/" + id
	body, err := clibase.APIDoRead(ctx, http.MethodGet, ep+path, path, nil, nil, false)
	if err != nil {
		return err
	}
	if asJSON {
		return clibase.WriteBody(stdout, body)
	}
	var profile domain.ExecutionProfile
	if err := json.Unmarshal(body, &profile); err != nil {
		return fmt.Errorf("decode %s response: %w", path, err)
	}
	return writeProfileDetail(stdout, profile)
}

func cacheStoreListCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	ep, cursor, asJSON, err := parseControlListFlags("cache-store list", args, stderr)
	if errors.Is(err, clibase.ErrHelpShown) {
		return nil
	}
	if err != nil {
		return err
	}
	path := buildCursorPath("/v1/control/cache-stores", cursor)
	body, err := clibase.APIDoRead(ctx, http.MethodGet, ep+path, path, nil, nil, false)
	if err != nil {
		return err
	}
	if asJSON {
		return clibase.WriteBody(stdout, body)
	}
	var page cacheStoreListPage
	if err := json.Unmarshal(body, &page); err != nil {
		return fmt.Errorf("decode %s response: %w", path, err)
	}
	return writeCacheStoresTable(stdout, page)
}

func cacheStoreGetCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	ep, id, asJSON, err := parseControlGetFlags("cache-store get", "cache store id", args, stderr)
	if errors.Is(err, clibase.ErrHelpShown) {
		return nil
	}
	if err != nil {
		return err
	}
	path := "/v1/control/cache-stores/" + id
	body, err := clibase.APIDoRead(ctx, http.MethodGet, ep+path, path, nil, nil, false)
	if err != nil {
		return err
	}
	if asJSON {
		return clibase.WriteBody(stdout, body)
	}
	var store domain.CacheStore
	if err := json.Unmarshal(body, &store); err != nil {
		return fmt.Errorf("decode %s response: %w", path, err)
	}
	return writeCacheStoreDetail(stdout, store)
}

func writeProfilesTable(w io.Writer, page profileListPage) error {
	if len(page.Items) == 0 {
		_, err := fmt.Fprintln(w, "(no profiles)")
		return err
	}
	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	if _, err := fmt.Fprintln(tw, "ID\tREV\tCACHE_POLICY\tCACHE_STORE\tTIMEOUT_S\tSERVICE_TEMPLATES"); err != nil {
		return err
	}
	for _, p := range page.Items {
		cacheStore := "-"
		if p.CacheStoreID != nil && strings.TrimSpace(*p.CacheStoreID) != "" {
			cacheStore = *p.CacheStoreID
		}
		templates := formatServiceTemplateNames(p.ServiceTemplates)
		if _, err := fmt.Fprintf(tw, "%s\t%d\t%s\t%s\t%d\t%s\n",
			p.ID, p.Revision, fallbackDash(p.CachePolicy), cacheStore, p.TimeoutSec, templates); err != nil {
			return err
		}
	}
	if err := tw.Flush(); err != nil {
		return err
	}
	if page.NextCursor != "" {
		_, err := fmt.Fprintf(w, "Next cursor: %s\n", page.NextCursor)
		return err
	}
	return nil
}

func writeProfileDetail(w io.Writer, p domain.ExecutionProfile) error {
	cacheStore := "-"
	if p.CacheStoreID != nil && strings.TrimSpace(*p.CacheStoreID) != "" {
		cacheStore = *p.CacheStoreID
	}
	iso := "-"
	if len(p.PreferredIsolationOrder) > 0 {
		iso = strings.Join(p.PreferredIsolationOrder, ",")
	}
	if _, err := fmt.Fprintf(w, "Profile: %s (rev %d)\n", p.ID, p.Revision); err != nil {
		return err
	}
	if _, err := fmt.Fprintf(w, "Cache policy: %s\nCache store: %s\nTimeout: %ds\nIsolation: %s\n",
		fallbackDash(p.CachePolicy), cacheStore, p.TimeoutSec, iso); err != nil {
		return err
	}
	if len(p.ServiceTemplates) == 0 {
		_, err := fmt.Fprintln(w, "Service templates: (none)")
		return err
	}
	if _, err := fmt.Fprintf(w, "Service templates (%d):\n", len(p.ServiceTemplates)); err != nil {
		return err
	}
	names := make([]string, 0, len(p.ServiceTemplates))
	for name := range p.ServiceTemplates {
		names = append(names, name)
	}
	slices.Sort(names)
	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	if _, err := fmt.Fprintln(tw, "  NAME\tIMAGE\tPORTS\tCPU_M\tMEM_B"); err != nil {
		return err
	}
	for _, name := range names {
		tpl := p.ServiceTemplates[name]
		if _, err := fmt.Fprintf(tw, "  %s\t%s\t%s\t%d\t%d\n",
			name, tpl.Image, formatIntPorts(tpl.Ports), tpl.Resources.CPUMillis, tpl.Resources.MemoryBytes); err != nil {
			return err
		}
	}
	return tw.Flush()
}

func writeCacheStoresTable(w io.Writer, page cacheStoreListPage) error {
	if len(page.Items) == 0 {
		_, err := fmt.Fprintln(w, "(no cache stores)")
		return err
	}
	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	if _, err := fmt.Fprintln(tw, "ID\tREV\tENDPOINT\tBUCKET\tPRESIGN_TTL_S\tTRUSTED_NS\tUNTRUSTED_NS"); err != nil {
		return err
	}
	for _, s := range page.Items {
		if _, err := fmt.Fprintf(tw, "%s\t%d\t%s\t%s\t%d\t%s\t%s\n",
			s.ID, s.Revision, fallbackDash(s.Endpoint), fallbackDash(s.Bucket),
			s.PresignTTLSec, fallbackDash(s.NamespacePolicy.Trusted), fallbackDash(s.NamespacePolicy.Untrusted)); err != nil {
			return err
		}
	}
	if err := tw.Flush(); err != nil {
		return err
	}
	if page.NextCursor != "" {
		_, err := fmt.Fprintf(w, "Next cursor: %s\n", page.NextCursor)
		return err
	}
	return nil
}

func writeCacheStoreDetail(w io.Writer, s domain.CacheStore) error {
	_, err := fmt.Fprintf(w,
		"Cache store: %s (rev %d)\nEndpoint: %s\nBucket: %s\nSecret ref: %s\nPresign TTL: %ds\nPart size: %d bytes\nNamespaces: trusted=%s untrusted=%s\n",
		s.ID, s.Revision, fallbackDash(s.Endpoint), fallbackDash(s.Bucket),
		fallbackDash(s.SecretRef), s.PresignTTLSec, s.PartSizeBytes,
		fallbackDash(s.NamespacePolicy.Trusted), fallbackDash(s.NamespacePolicy.Untrusted),
	)
	return err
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

func formatIntPorts(ports []int) string {
	if len(ports) == 0 {
		return "-"
	}
	parts := make([]string, len(ports))
	for i, p := range ports {
		parts[i] = strconv.Itoa(p)
	}
	return strings.Join(parts, ",")
}

func fallbackDash(v string) string {
	if strings.TrimSpace(v) == "" {
		return "-"
	}
	return v
}
