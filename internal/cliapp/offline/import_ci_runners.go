package offline

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/bootstrap"
	"github.com/GroepOnline/Smart-load-orchestra/internal/cli/onboard"
	"github.com/GroepOnline/Smart-load-orchestra/internal/cliapp/clibase"
	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"github.com/spf13/pflag"
)

// importReport is the machine-readable dry-run result of import-ci-runners.
// Field order follows the struct declaration so identical input yields
// identical JSON output; result carries the deterministic entity JSON
// rendered by bootstrap.Result.Marshal.
type importReport struct {
	DryRun            bool            `json:"dry_run"`
	At                string          `json:"at"`
	Routing           string          `json:"routing"`
	Policy            string          `json:"policy"`
	Mapping           string          `json:"mapping"`
	AdapterTypes      int             `json:"adapter_types"`
	Pools             int             `json:"pools"`
	Systems           int             `json:"systems"`
	ExecutionProfiles int             `json:"execution_profiles"`
	Rules             int             `json:"rules"`
	Result            json.RawMessage `json:"result"`
}

// importCIRunnersCmd maps the three source inventory documents (workflow
// routing, capacity policy, bootstrap mapping) into Layer-1 domain entities
// with bootstrap.Import. In --dry-run mode it runs completely offline with an
// explicit --at timestamp; in --apply mode it builds the ConfigBundle, fetches
// the active ETag from /v1/control/config/export, and submits PUT
// /v1/control/config/import with If-Match.
func importCIRunnersCmd(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet("import-ci-runners", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+clibase.EnvControlEndpoint+", used with --apply)")
	ifMatch := fs.String("if-match", "", "optional revision precondition override for --apply (default: read from /v1/control/config/export)")
	at := fs.String("at", "", "import timestamp (RFC 3339, must be UTC; required for --dry-run, defaults to UTC now for --apply)")
	asJSON := fs.Bool("json", false, "emit a machine-readable dry-run report")
	bundleOutput := fs.String("config-bundle-output", "", "write canonical ConfigBundle JSON to a new 0600 file")
	dryRun := fs.Bool("dry-run", false, "run the import offline without persisting anything")
	apply := fs.Bool("apply", false, "build ConfigBundle and apply it via PUT /v1/control/config/import with If-Match")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if err := checkImportFlags(fs, *dryRun, *apply, *at); err != nil {
		return err
	}
	atValue := *at
	if *apply && atValue == "" {
		atValue = clock.NowUTC().Truncate(time.Second).Format(time.RFC3339)
	}
	importAt, err := parseImportAt(atValue)
	if err != nil {
		return err
	}
	paths := fs.Args()
	sources, err := readImportSources(stdin, paths)
	if err != nil {
		return err
	}
	result, err := bootstrap.Import(sources[0], sources[1], sources[2], importAt)
	if err != nil {
		return err
	}
	bundle, err := maybeWriteImportBundle(result, *bundleOutput, *apply)
	if err != nil {
		return err
	}
	if *apply {
		return applyImportConfigBundle(ctx, *endpoint, *ifMatch, bundle, stdout)
	}
	return renderDryRunImportOutput(stdout, paths, atValue, *asJSON, result)
}

func maybeWriteImportBundle(result bootstrap.Result, bundleOutput string, apply bool) ([]byte, error) {
	if bundleOutput == "" && !apply {
		return nil, nil
	}
	bundle, err := marshalImportConfigBundle(result)
	if err != nil {
		return nil, err
	}
	if bundleOutput != "" {
		if err := writeNewImportEvidenceFile(bundleOutput, bundle); err != nil {
			return nil, err
		}
	}
	return bundle, nil
}

func renderDryRunImportOutput(stdout io.Writer, paths []string, atValue string, asJSON bool, result bootstrap.Result) error {
	entities, err := result.Marshal()
	if err != nil {
		return fmt.Errorf("marshal import result: %w", err)
	}
	if asJSON {
		return encodeImportReport(stdout, importReport{
			DryRun:            true,
			At:                atValue,
			Routing:           paths[0],
			Policy:            paths[1],
			Mapping:           paths[2],
			AdapterTypes:      len(result.AdapterTypes),
			Pools:             len(result.Pools),
			Systems:           len(result.Systems),
			ExecutionProfiles: len(result.ExecutionProfiles),
			Rules:             len(result.Rules),
			Result:            entities,
		})
	}
	return printImportReport(stdout, paths, atValue, result, entities)
}

func applyImportConfigBundle(ctx context.Context, endpointFlag, ifMatchFlag string, bundle []byte, stdout io.Writer) error {
	ep, err := clibase.ResolveEndpoint(endpointFlag)
	if err != nil {
		return err
	}
	etag, err := resolveImportConfigETag(ctx, ep, ifMatchFlag)
	if err != nil {
		return err
	}
	hdr := http.Header{"If-Match": {etag}}
	body, err := clibase.APIDoRead(ctx, http.MethodPut, ep+"/v1/control/config/import", "/v1/control/config/import", bundle, hdr, false)
	if err != nil {
		return err
	}
	return clibase.WriteBody(stdout, body)
}

func resolveImportConfigETag(ctx context.Context, ep, ifMatchFlag string) (string, error) {
	if ifMatchFlag != "" {
		return clibase.NormalizeIfMatch(ifMatchFlag)
	}
	res, err := clibase.APIDo(ctx, http.MethodGet, ep+"/v1/control/config/export", nil, nil, false)
	if err != nil {
		return "", err
	}
	body, err := clibase.ReadBody(res)
	_ = res.Body.Close()
	if err != nil {
		return "", err
	}
	if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
		return "", clibase.ResponseError(http.MethodGet, "/v1/control/config/export", res, body)
	}
	rawETag, err := onboard.ExtractConfigExportETag(res.Header.Get("ETag"), body)
	if err != nil {
		return "", err
	}
	return clibase.NormalizeIfMatch(rawETag)
}

// checkImportFlags enforces the command's argument contract: exactly three
// source documents (routing, policy, mapping), an explicit mode (--dry-run or
// --apply), and an explicit import timestamp when running in --dry-run mode.
func checkImportFlags(fs *pflag.FlagSet, dryRun, apply bool, at string) error {
	if fs.NArg() != 3 {
		return fmt.Errorf("import-ci-runners requires exactly three source documents (routing, policy, mapping), got %d", fs.NArg())
	}
	if dryRun && apply {
		return fmt.Errorf("import-ci-runners accepts only one of --dry-run or --apply")
	}
	if !dryRun && !apply {
		return fmt.Errorf("import-ci-runners requires either --dry-run or --apply")
	}
	if dryRun && at == "" {
		return fmt.Errorf("--at is required: bootstrap output must be reproducible, never wall-clock derived")
	}
	return nil
}

// parseImportAt parses the explicit import timestamp. It must be RFC 3339
// with a zero UTC offset so the import output stays deterministic.
func parseImportAt(value string) (time.Time, error) {
	at, err := time.Parse(time.RFC3339, value)
	if err != nil {
		return time.Time{}, fmt.Errorf("--at is not an RFC 3339 timestamp: %w", err)
	}
	if _, offset := at.Zone(); offset != 0 {
		return time.Time{}, fmt.Errorf("--at must be UTC, got offset %d seconds", offset)
	}
	return at, nil
}

// readImportSources loads the three source documents, allowing "-" for at
// most one input so the single stdin stream cannot be claimed twice.
func readImportSources(stdin io.Reader, paths []string) ([][]byte, error) {
	stdinClaims := 0
	for _, path := range paths {
		if path == "-" {
			stdinClaims++
		}
	}
	if stdinClaims > 1 {
		return nil, fmt.Errorf("at most one source document may read from stdin, got %d", stdinClaims)
	}
	sources := make([][]byte, len(paths))
	for i, path := range paths {
		data, err := readInput(path, stdin)
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", path, err)
		}
		sources[i] = data
	}
	return sources, nil
}

func marshalImportConfigBundle(result bootstrap.Result) ([]byte, error) {
	return result.MarshalConfigBundle()
}

// writeNewImportEvidenceFile writes deterministic operator evidence without
// overwriting or following an existing path. A partial file is removed so a
// failed write cannot be mistaken for a complete ConfigBundle.
func writeNewImportEvidenceFile(path string, data []byte) (err error) {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600) //nolint:gosec // CLI/server reads operator-specified file path
	if err != nil {
		return fmt.Errorf("create config bundle output %s: %w", path, err)
	}
	defer func() {
		if err != nil {
			_ = file.Close()
			_ = os.Remove(path)
		}
	}()
	if _, err = file.Write(data); err != nil {
		return fmt.Errorf("write config bundle output %s: %w", path, err)
	}
	if err = file.Close(); err != nil {
		return fmt.Errorf("close config bundle output %s: %w", path, err)
	}
	return nil
}

// encodeImportReport writes the machine-readable report with two-space
// indentation, mirroring the other chef-cli --json outputs. The embedded
// result is re-indented by the encoder, keeping the whole document uniform.
func encodeImportReport(w io.Writer, report importReport) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(report)
}

// printImportReport writes the human-readable dry-run report: one summary
// line naming the inputs and entity counts, followed by the deterministic
// entity JSON that a persisted import would produce.
func printImportReport(w io.Writer, paths []string, at string, result bootstrap.Result, entities []byte) error {
	if _, err := fmt.Fprintf(w, "dry-run: %s + %s + %s at %s: %d adapter_types, %d pools, %d systems, %d execution_profiles, %d rules\n",
		paths[0], paths[1], paths[2], at, len(result.AdapterTypes), len(result.Pools), len(result.Systems), len(result.ExecutionProfiles), len(result.Rules)); err != nil {
		return err
	}
	if _, err := w.Write(entities); err != nil {
		return err
	}
	if len(entities) > 0 && entities[len(entities)-1] != '\n' {
		_, err := fmt.Fprintln(w)
		return err
	}
	return nil
}
