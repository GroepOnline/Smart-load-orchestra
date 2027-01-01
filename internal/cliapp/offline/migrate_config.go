package offline

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/santhosh-tekuri/jsonschema/v6"
	"github.com/spf13/pflag"
)

// migrateReport is the machine-readable dry-run result. Field order follows
// the struct declaration so identical input yields identical JSON output.
type migrateReport struct {
	DryRun        bool   `json:"dry_run"`
	Kind          string `json:"kind"`
	InputVersion  string `json:"input_version"`
	TargetVersion string `json:"target_version"`
	Upgraded      bool   `json:"upgraded"`
	Valid         bool   `json:"valid"`
	Errors        []any  `json:"errors,omitempty"`
}

// migrateUpgraderFactory returns the EntityUpgrader registry the command runs
// against. No migration edges are registered in this milestone: documents
// already at the target schema_version pass through unchanged, anything else
// fails with the registry's missing-migration-path diagnostic. Tests replace
// this seam to exercise registered edges without inventing production ones.
var migrateUpgraderFactory = domain.NewEntityUpgrader

// migrateConfigCmd implements the offline `migrate-config --dry-run`
// pipeline: read a JSON entity document, resolve its entity kind, walk it to
// the current schema version with the deterministic domain.EntityUpgrader,
// then validate the migrated document against a Draft 2020-12 JSON schema.
// The command performs no network and no write operations: --dry-run is the
// only mode.
func migrateConfigCmd(_ context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet("migrate-config", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	kindFlag := fs.String("kind", "", "entity kind override (default: derived from the document id prefix)")
	schema := fs.String("schema", "", "JSON Schema file (Draft 2020-12, required)")
	asJSON := fs.Bool("json", false, "emit a machine-readable dry-run report")
	dryRun := fs.Bool("dry-run", false, "required: run the migration without persisting anything")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if err := checkMigrateFlags(fs, *dryRun, *schema); err != nil {
		return err
	}
	instancePath := fs.Arg(0)
	raw, err := readInput(instancePath, stdin)
	if err != nil {
		return fmt.Errorf("read %s: %w", instancePath, err)
	}
	if !json.Valid(raw) {
		return fmt.Errorf("%s is not valid JSON", instancePath)
	}
	kind, err := resolveMigrateKind(raw, *kindFlag)
	if err != nil {
		return err
	}
	report, verr, err := runMigratePipeline(raw, kind, *schema)
	if err != nil {
		return err
	}
	if *asJSON {
		if err := encodeMigrateReport(stdout, report); err != nil {
			return err
		}
		if verr != nil {
			return fmt.Errorf("validation failed: migrated %s document does not conform to %s", report.Kind, *schema)
		}
		return nil
	}
	return printMigrateReport(stdout, instancePath, *schema, report, verr)
}

// checkMigrateFlags enforces the command's argument contract: exactly one
// config file, dry-run as the only mode, and an explicit schema file.
func checkMigrateFlags(fs *pflag.FlagSet, dryRun bool, schema string) error {
	if fs.NArg() != 1 {
		return fmt.Errorf("migrate-config requires exactly one config file, got %d", fs.NArg())
	}
	if !dryRun {
		return fmt.Errorf("migrate-config only supports --dry-run; there is no write mode")
	}
	if schema == "" {
		return fmt.Errorf("--schema is required")
	}
	return nil
}

// resolveMigrateKind derives the entity kind from the document's id prefix,
// or takes the explicit --kind override. An unknown or missing kind is an
// error, never a guess.
func resolveMigrateKind(raw []byte, override string) (domain.EntityKind, error) {
	var env struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(raw, &env); err != nil {
		return "", fmt.Errorf("document is not a JSON object: %w", err)
	}
	if override != "" {
		kind := domain.EntityKind(override)
		if !kind.Valid() {
			return "", fmt.Errorf("%w: %q", domain.ErrUnknownEntityKind, kind)
		}
		return kind, nil
	}
	if env.ID == "" {
		return "", fmt.Errorf("cannot derive entity kind: the document has no id; pass --kind")
	}
	return domain.KindForID(env.ID)
}

// runMigratePipeline upgrades raw to the current schema version with the
// deterministic EntityUpgrader and validates the migrated document. It
// returns the report plus the validation error so the caller can render both
// the success and the failure output before failing the command.
func runMigratePipeline(raw []byte, kind domain.EntityKind, schemaPath string) (migrateReport, error, error) {
	var env struct {
		SchemaVersion domain.SchemaVersion `json:"schema_version"`
	}
	if err := json.Unmarshal(raw, &env); err != nil {
		return migrateReport{}, nil, fmt.Errorf("document is not a JSON object: %w", err)
	}
	migrated, err := migrateUpgraderFactory().Upgrade(kind, domain.SchemaV1, raw)
	if err != nil {
		return migrateReport{}, nil, fmt.Errorf("migrate %s: %w", kind, err)
	}
	var instance any
	if err := json.Unmarshal(migrated, &instance); err != nil {
		return migrateReport{}, nil, fmt.Errorf("migrated %s document is not valid JSON: %w", kind, err)
	}
	compiler := jsonschema.NewCompiler()
	compiler.AssertFormat()
	sch, err := compiler.Compile(schemaPath)
	if err != nil {
		return migrateReport{}, nil, fmt.Errorf("compile schema %s: %w", schemaPath, err)
	}
	verr := sch.Validate(instance)
	var validationErr *jsonschema.ValidationError
	if verr != nil && !errors.As(verr, &validationErr) {
		return migrateReport{}, nil, verr
	}
	report := migrateReport{
		DryRun:        true,
		Kind:          string(kind),
		InputVersion:  string(env.SchemaVersion),
		TargetVersion: string(domain.SchemaV1),
		Upgraded:      env.SchemaVersion != domain.SchemaV1,
		Valid:         verr == nil,
	}
	if validationErr != nil {
		basic := validationErr.BasicOutput().Errors
		errs := make([]any, len(basic))
		for i, unit := range basic {
			errs[i] = unit
		}
		report.Errors = errs
	}
	return report, verr, nil
}

// encodeMigrateReport writes the machine-readable report with two-space
// indentation, mirroring the other chef-cli --json outputs.
func encodeMigrateReport(w io.Writer, report migrateReport) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(report)
}

// printMigrateReport writes the human-readable dry-run report and returns an
// error when the migrated document does not conform to the schema.
func printMigrateReport(w io.Writer, instancePath, schemaPath string, report migrateReport, verr error) error {
	changed := "unchanged"
	if report.Upgraded {
		changed = "upgraded"
	}
	if _, err := fmt.Fprintf(w, "dry-run: %s: %s schema_version %s -> %s (%s)\n",
		instancePath, report.Kind, report.InputVersion, report.TargetVersion, changed); err != nil {
		return err
	}
	if verr == nil {
		_, err := fmt.Fprintf(w, "valid: migrated %s document conforms to %s\n", report.Kind, schemaPath)
		return err
	}
	if _, err := fmt.Fprintf(w, "invalid: migrated %s document does not conform to %s\n%s\n",
		report.Kind, schemaPath, verr.Error()); err != nil {
		return err
	}
	return fmt.Errorf("validation failed: migrated %s document does not conform to %s", report.Kind, schemaPath)
}
