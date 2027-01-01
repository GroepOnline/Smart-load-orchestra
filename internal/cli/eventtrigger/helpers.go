// Package eventtrigger implements the `chef-cli event-trigger` and `chef-cli webhook`
// subcommand families plus shared paged-list and ETag-delete helpers.
package eventtrigger

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/spf13/pflag"
)

const envControlEndpoint = "CHEF_CONTROL_ENDPOINT"

var errHelpShown = errors.New("help shown")

// Deps supplies the shared transport, auth, formatting, and argument helpers from cmd/chef-cli.
type Deps struct {
	ResolveEndpoint           func(flagVal string) (string, error)
	APIDo                     func(ctx context.Context, method, rawurl string, body []byte, headers http.Header, dryRun bool) (*http.Response, error)
	ReadBody                  func(res *http.Response) ([]byte, error)
	WriteBody                 func(w io.Writer, body []byte) error
	ResponseError             func(method, apiPath string, res *http.Response, body []byte) error
	GetPath                   func(ctx context.Context, ep, path string, stdout io.Writer) error
	GetJSON                   func(ctx context.Context, ep, path string, dst any) error
	ResourceID                func(raw, label string) (string, error)
	NormalizeIfMatch          func(raw string) (string, error)
	ReadPayload               func(path string, stdin io.Reader) ([]byte, error)
	ResolveIdempotencyKey     func(action, target string, dryRun bool, raw string, explicit bool) (string, error)
	WithGeneratedKeyHint      func(err error, key string, generated, dryRun bool) error
	WithCommittedWriteKeyHint func(err error, key string, generated, dryRun bool) error
	ExtractCommandAction      func(args []string, takesValue func(string) bool, isAction func(string) bool) (string, []string, bool)
	HasCommandHelpArg         func(args []string, takesValue func(string) bool) bool
	IDGetCmd                  func(name, pathTemplate string) func(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error
}

// PagedListSpec describes a cursor-paginated control-plane list command.
type PagedListSpec[T any] struct {
	CmdName    string
	TableHelp  string
	APIPath    string
	WriteTable func(io.Writer, []T) error
}

// RunPagedList executes a cursor-paginated GET command with optional --table output.
func RunPagedList[T any](ctx context.Context, deps Deps, spec PagedListSpec[T], args []string, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet(spec.CmdName, pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	cursor := fs.String("cursor", "", "exclusive cursor from the previous page")
	table := fs.Bool("table", false, spec.TableHelp)
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("%s does not accept positional arguments: %v", spec.CmdName, fs.Args())
	}
	ep, err := deps.ResolveEndpoint(*endpoint)
	if err != nil {
		return err
	}
	path := spec.APIPath
	if fs.Changed("cursor") {
		c := strings.TrimSpace(*cursor)
		if c == "" {
			return fmt.Errorf("--cursor must not be empty")
		}
		path += "?" + url.Values{"cursor": []string{c}}.Encode()
	}
	if !*table {
		return deps.GetPath(ctx, ep, path, stdout)
	}
	var page struct {
		Items      []T    `json:"items"`
		NextCursor string `json:"next_cursor,omitempty"`
	}
	if err := deps.GetJSON(ctx, ep, path, &page); err != nil {
		return err
	}
	if err := spec.WriteTable(stdout, page.Items); err != nil {
		return err
	}
	if page.NextCursor != "" {
		_, err = fmt.Fprintf(stderr, "next_cursor: %s\n", page.NextCursor)
		return err
	}
	return nil
}

// ETagDeleteSpec describes a conditional If-Match DELETE command with --yes / --dry-run.
type ETagDeleteSpec struct {
	CmdName     string
	Noun        string
	ArgLabel    string
	IDLabel     string
	APIPrefix   string
	ResolveETag func(ctx context.Context, ep, id, rawIfMatch string, hasIfMatch bool) (string, error)
	PreviewFn   func(ctx context.Context, ep, id, rawIfMatch string, hasIfMatch bool, stdout io.Writer) error
}

// RunETagDelete executes a conditional DELETE command with --yes / --dry-run guardrails.
func RunETagDelete(ctx context.Context, deps Deps, spec ETagDeleteSpec, args []string, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet(spec.CmdName, pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	ifMatch := fs.String("if-match", "", "expected revision ETag (auto-fetched when omitted)")
	yes := fs.Bool("yes", false, "confirm deletion of the "+spec.Noun)
	dryRun := fs.Bool("dry-run", false, "preview the target "+spec.Noun+" without sending DELETE")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 1 {
		return fmt.Errorf("%s requires exactly one %s", spec.CmdName, spec.ArgLabel)
	}
	id, err := deps.ResourceID(fs.Arg(0), spec.IDLabel)
	if err != nil {
		return err
	}
	if !*yes && !*dryRun {
		return fmt.Errorf("%s requires --yes or --dry-run", spec.CmdName)
	}
	ep, err := deps.ResolveEndpoint(*endpoint)
	if err != nil {
		return err
	}
	if *dryRun {
		return spec.PreviewFn(ctx, ep, id, *ifMatch, fs.Changed("if-match"), stdout)
	}
	etag, err := spec.ResolveETag(ctx, ep, id, *ifMatch, fs.Changed("if-match"))
	if err != nil {
		return err
	}
	apiPath := spec.APIPrefix + id
	res, err := deps.APIDo(ctx, http.MethodDelete, ep+apiPath, nil, http.Header{"If-Match": []string{etag}}, false)
	if err != nil {
		return err
	}
	body, err := deps.ReadBody(res)
	_ = res.Body.Close()
	if err != nil {
		return err
	}
	if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
		return deps.ResponseError(http.MethodDelete, apiPath, res, body)
	}
	if len(body) == 0 {
		_, err = fmt.Fprintf(stdout, "deleted %s\n", id)
		return err
	}
	return deps.WriteBody(stdout, body)
}
