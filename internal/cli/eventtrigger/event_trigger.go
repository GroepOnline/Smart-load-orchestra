package eventtrigger

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"text/tabwriter"

	"github.com/spf13/pflag"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func isEventTriggerSubcommand(arg string) bool {
	switch arg {
	case "list", "get", "create", "update", "delete", "evaluate":
		return true
	default:
		return false
	}
}

func eventTriggerFlagTakesValue(flag string) bool {
	switch flag {
	case "--endpoint", "--cursor", "--file", "-f", "--idempotency-key", "--if-match",
		"--event-id", "--provenance", "--tenant-id", "--event-type", "--raw-source",
		"--subject", "--label", "--label-kv", "--hop-depth", "--trigger-id", "--additional-type":
		return true
	default:
		return false
	}
}

func eventTriggerUsage(w io.Writer) {
	_, _ = fmt.Fprint(w, `Usage:
  chef-cli event-trigger <triggerId> [--endpoint <url>]
  chef-cli event-trigger get <triggerId> [--endpoint <url>]
  chef-cli event-trigger list [--cursor <cursor>] [--table] [--endpoint <url>]
  chef-cli event-trigger create --file <path|-> [--idempotency-key <key>] [--dry-run] [--endpoint <url>]
  chef-cli event-trigger update <triggerId> --file <path|-> [--if-match <rev>] [--idempotency-key <key>] [--dry-run] [--endpoint <url>]
  chef-cli event-trigger delete <triggerId> (--yes | --dry-run) [--if-match <rev>] [--endpoint <url>]
  chef-cli event-trigger evaluate (--file <path|-> | --provenance <internal|webhook> --tenant-id <id> --event-type <type> [flags]) [--table] [--endpoint <url>]
`)
}

// Command returns a chef-cli handler for `chef-cli event-trigger`.
func Command(deps Deps) func(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	return func(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
		return runEventTrigger(ctx, deps, args, stdin, stdout, stderr)
	}
}

func runEventTrigger(ctx context.Context, deps Deps, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		eventTriggerUsage(stderr)
		return fmt.Errorf("event-trigger requires a subcommand or trigger id")
	}
	if action, remaining, ok := deps.ExtractCommandAction(args, eventTriggerFlagTakesValue, isEventTriggerSubcommand); ok {
		switch action {
		case "list":
			return eventTriggerListCmd(ctx, deps, remaining, stdout, stderr)
		case "get":
			return deps.IDGetCmd("event-trigger get", "/v1/control/event-triggers/{id}")(ctx, remaining, stdin, stdout, stderr)
		case "create":
			return eventTriggerCreateCmd(ctx, deps, remaining, stdin, stdout, stderr)
		case "update":
			return eventTriggerUpdateCmd(ctx, deps, remaining, stdin, stdout, stderr)
		case "delete":
			return eventTriggerDeleteCmd(ctx, deps, remaining, stdout, stderr)
		case "evaluate":
			return eventTriggerEvaluateCmd(ctx, deps, remaining, stdin, stdout, stderr)
		}
	}
	if deps.HasCommandHelpArg(args, eventTriggerFlagTakesValue) {
		eventTriggerUsage(stdout)
		return nil
	}
	return deps.IDGetCmd("event-trigger", "/v1/control/event-triggers/{id}")(ctx, args, stdin, stdout, stderr)
}

func eventTriggerListCmd(ctx context.Context, deps Deps, args []string, stdout, stderr io.Writer) error {
	return RunPagedList(ctx, deps, PagedListSpec[domain.EventTrigger]{
		CmdName:    "event-trigger list",
		TableHelp:  "render event triggers as a human-readable table instead of JSON",
		APIPath:    "/v1/control/event-triggers",
		WriteTable: writeEventTriggersTable,
	}, args, stdout, stderr)
}

func writeEventTriggersTable(w io.Writer, items []domain.EventTrigger) error {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	if _, err := fmt.Fprintln(tw, "ID\tNAME\tTENANT\tSOURCE\tENABLED\tEVENT_TYPES\tREV"); err != nil {
		return err
	}
	for _, item := range items {
		name := item.Name
		if name == "" {
			name = "-"
		}
		rev := "-"
		if item.Revision > 0 {
			rev = fmt.Sprintf("rev-%d", item.Revision)
		}
		types := strings.Join(item.EventTypes, ",")
		if types == "" {
			types = "-"
		}
		if _, err := fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%t\t%s\t%s\n",
			item.ID, name, item.TenantID, item.EventSource, item.Enabled, types, rev); err != nil {
			return err
		}
	}
	return tw.Flush()
}

func eventTriggerCreateCmd(ctx context.Context, deps Deps, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet("event-trigger create", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	filePath := fs.StringP("file", "f", "", "path to JSON event trigger document, or '-' for stdin (required)")
	idempotencyKey := fs.String("idempotency-key", "", "replay-safe Idempotency-Key header (randomly generated when omitted)")
	dryRun := fs.Bool("dry-run", false, "validate without persisting")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("event-trigger create does not accept positional arguments: %v", fs.Args())
	}
	if strings.TrimSpace(*filePath) == "" {
		return fmt.Errorf("event-trigger create requires --file")
	}
	payload, err := deps.ReadPayload(*filePath, stdin)
	if err != nil {
		return err
	}
	explicitKey := fs.Changed("idempotency-key")
	key, err := deps.ResolveIdempotencyKey("event-trigger-create", "new", *dryRun, *idempotencyKey, explicitKey)
	if err != nil {
		return err
	}
	ep, err := deps.ResolveEndpoint(*endpoint)
	if err != nil {
		return err
	}
	apiPath := "/v1/control/event-triggers"
	rawurl := ep + apiPath
	if *dryRun {
		rawurl += "?dry_run=true"
	}
	headers := http.Header{
		"Content-Type":    []string{"application/json"},
		"Idempotency-Key": []string{key},
	}
	return sendMutatingJSON(ctx, deps, http.MethodPost, rawurl, apiPath, payload, headers, key, !explicitKey, *dryRun, stdout)
}

func resolveEventTriggerETag(ctx context.Context, deps Deps, ep, id, rawIfMatch string, hasIfMatch bool) (string, error) {
	if hasIfMatch {
		return deps.NormalizeIfMatch(rawIfMatch)
	}
	var current domain.EventTrigger
	if err := deps.GetJSON(ctx, ep, "/v1/control/event-triggers/"+id, &current); err != nil {
		return "", err
	}
	if current.Revision < 1 {
		return "", fmt.Errorf("event-trigger %s response is missing a positive revision (%d)", id, current.Revision)
	}
	return fmt.Sprintf(`"rev-%d"`, current.Revision), nil
}

func eventTriggerUpdateCmd(ctx context.Context, deps Deps, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet("event-trigger update", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	filePath := fs.StringP("file", "f", "", "path to JSON event trigger document, or '-' for stdin (required)")
	ifMatch := fs.String("if-match", "", "expected revision ETag (auto-fetched when omitted)")
	idempotencyKey := fs.String("idempotency-key", "", "replay-safe Idempotency-Key header (randomly generated when omitted)")
	dryRun := fs.Bool("dry-run", false, "validate without persisting")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 1 {
		return fmt.Errorf("event-trigger update requires exactly one trigger id")
	}
	id, err := deps.ResourceID(fs.Arg(0), "event trigger id")
	if err != nil {
		return err
	}
	if strings.TrimSpace(*filePath) == "" {
		return fmt.Errorf("event-trigger update requires --file")
	}
	payload, err := deps.ReadPayload(*filePath, stdin)
	if err != nil {
		return err
	}
	ep, err := deps.ResolveEndpoint(*endpoint)
	if err != nil {
		return err
	}
	etag, err := resolveEventTriggerETag(ctx, deps, ep, id, *ifMatch, fs.Changed("if-match"))
	if err != nil {
		return err
	}
	explicitKey := fs.Changed("idempotency-key")
	key, err := deps.ResolveIdempotencyKey("event-trigger-update", id, *dryRun, *idempotencyKey, explicitKey)
	if err != nil {
		return err
	}
	apiPath := "/v1/control/event-triggers/" + id
	rawurl := ep + apiPath
	if *dryRun {
		rawurl += "?dry_run=true"
	}
	headers := http.Header{
		"Content-Type":    []string{"application/json"},
		"If-Match":        []string{etag},
		"Idempotency-Key": []string{key},
	}
	return sendMutatingJSON(ctx, deps, http.MethodPut, rawurl, apiPath, payload, headers, key, !explicitKey, *dryRun, stdout)
}

func sendMutatingJSON(ctx context.Context, deps Deps, method, rawurl, apiPath string, payload []byte, headers http.Header, key string, generatedKey, dryRun bool, stdout io.Writer) error {
	res, err := deps.APIDo(ctx, method, rawurl, payload, headers, dryRun)
	if err != nil {
		return deps.WithGeneratedKeyHint(err, key, generatedKey, dryRun)
	}
	body, err := deps.ReadBody(res)
	_ = res.Body.Close()
	if err != nil {
		return deps.WithGeneratedKeyHint(err, key, generatedKey, dryRun)
	}
	if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
		return deps.WithGeneratedKeyHint(deps.ResponseError(method, apiPath, res, body), key, generatedKey, dryRun)
	}
	return deps.WithCommittedWriteKeyHint(deps.WriteBody(stdout, body), key, generatedKey, dryRun)
}

func eventTriggerDeleteCmd(ctx context.Context, deps Deps, args []string, stdout, stderr io.Writer) error {
	return RunETagDelete(ctx, deps, ETagDeleteSpec{
		CmdName:   "event-trigger delete",
		Noun:      "event trigger",
		ArgLabel:  "trigger id",
		IDLabel:   "event trigger id",
		APIPrefix: "/v1/control/event-triggers/",
		ResolveETag: func(ctx context.Context, ep, id, rawIfMatch string, hasIfMatch bool) (string, error) {
			return resolveEventTriggerETag(ctx, deps, ep, id, rawIfMatch, hasIfMatch)
		},
		PreviewFn: func(ctx context.Context, ep, id, rawIfMatch string, hasIfMatch bool, out io.Writer) error {
			return previewEventTriggerDelete(ctx, deps, ep, id, rawIfMatch, hasIfMatch, out)
		},
	}, args, stdout, stderr)
}

func previewEventTriggerDelete(ctx context.Context, deps Deps, ep, id, rawIfMatch string, hasIfMatch bool, stdout io.Writer) error {
	var wantETag string
	if hasIfMatch {
		var err error
		wantETag, err = deps.NormalizeIfMatch(rawIfMatch)
		if err != nil {
			return err
		}
	}
	etag, err := resolveEventTriggerETag(ctx, deps, ep, id, "", false)
	if err != nil {
		return err
	}
	if wantETag != "" && wantETag != etag {
		return fmt.Errorf("event-trigger %s revision mismatch: current etag is %s, not %s", id, etag, wantETag)
	}
	_, err = fmt.Fprintf(stdout, "dry-run: would delete event-trigger %s (etag %s)\n", id, etag)
	return err
}

type eventTriggerEvalResponse struct {
	EventID        string                     `json:"event_id"`
	Provenance     string                     `json:"provenance"`
	TenantID       string                     `json:"tenant_id"`
	EventType      string                     `json:"event_type"`
	EvaluatedCount int                        `json:"evaluated_count"`
	MatchedCount   int                        `json:"matched_count"`
	SkippedCount   int                        `json:"skipped_count"`
	Decisions      []eventTriggerEvalDecision `json:"decisions"`
}

type eventTriggerEvalDecision struct {
	TriggerID   string                   `json:"trigger_id"`
	TriggerName string                   `json:"trigger_name,omitempty"`
	EventSource string                   `json:"event_source"`
	Enabled     bool                     `json:"enabled"`
	Matched     bool                     `json:"matched"`
	SkipReason  string                   `json:"skip_reason,omitempty"`
	SkipDetail  string                   `json:"skip_detail,omitempty"`
	Candidate   *eventTriggerEvalSummary `json:"candidate,omitempty"`
}

type eventTriggerEvalSummary struct {
	Kind      string   `json:"kind"`
	PoolID    string   `json:"pool_id,omitempty"`
	StepCount int      `json:"step_count,omitempty"`
	StepIDs   []string `json:"step_ids,omitempty"`
}

func eventTriggerEvaluateCmd(ctx context.Context, deps Deps, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet("event-trigger evaluate", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	filePath := fs.StringP("file", "f", "", "path to JSON evaluate request, or '-' for stdin")
	eventID := fs.String("event-id", "", "optional sample event id")
	provenance := fs.String("provenance", "", "event provenance (internal or webhook)")
	tenantID := fs.String("tenant-id", "", "tenant identifier to evaluate triggers within")
	eventType := fs.String("event-type", "", "event type to evaluate")
	additionalTypes := fs.StringArray("additional-type", nil, "additional event types to match (repeatable)")
	rawSource := fs.String("raw-source", "", "raw webhook source name")
	subject := fs.String("subject", "", "event subject")
	label := fs.String("label", "", "event label")
	labelKVs := fs.StringArray("label-kv", nil, "event label key=value pair (repeatable)")
	hopDepth := fs.Int("hop-depth", 0, "simulated trigger hop depth")
	triggerIDs := fs.StringArray("trigger-id", nil, "limit evaluation to specific trigger IDs (repeatable)")
	table := fs.Bool("table", false, "render evaluation decisions as a human-readable table")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("event-trigger evaluate does not accept positional arguments: %v", fs.Args())
	}
	if strings.TrimSpace(*filePath) != "" && hasInlineEvaluateFlag(fs) {
		return fmt.Errorf("--file cannot be combined with inline evaluate options")
	}
	payload, err := buildEvaluatePayload(deps, *filePath, stdin, *eventID, *provenance, *tenantID, *eventType, *rawSource, *subject, *label, *hopDepth, *additionalTypes, *labelKVs, *triggerIDs)
	if err != nil {
		return err
	}
	ep, err := deps.ResolveEndpoint(*endpoint)
	if err != nil {
		return err
	}
	apiPath := "/v1/control/event-triggers/evaluate"
	res, err := deps.APIDo(ctx, http.MethodPost, ep+apiPath, payload, http.Header{"Content-Type": []string{"application/json"}}, false)
	if err != nil {
		return err
	}
	body, err := deps.ReadBody(res)
	_ = res.Body.Close()
	if err != nil {
		return err
	}
	if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
		return deps.ResponseError(http.MethodPost, apiPath, res, body)
	}
	if !*table {
		return deps.WriteBody(stdout, body)
	}
	var evalResp eventTriggerEvalResponse
	if err := json.Unmarshal(body, &evalResp); err != nil {
		return fmt.Errorf("decode evaluate response: %w", err)
	}
	return writeEventTriggerEvalTable(stdout, evalResp)
}

func buildEvaluatePayload(
	deps Deps,
	filePath string,
	stdin io.Reader,
	eventID, provenance, tenantID, eventType, rawSource, subject, label string,
	hopDepth int,
	additionalTypes, labelKVs, triggerIDs []string,
) ([]byte, error) {
	if strings.TrimSpace(filePath) != "" {
		return deps.ReadPayload(filePath, stdin)
	}
	doc, err := buildEvaluateBaseDoc(provenance, tenantID, eventType, hopDepth)
	if err != nil {
		return nil, err
	}
	setOptionalTrimmed(doc, "event_id", eventID)
	setOptionalTrimmed(doc, "raw_source", rawSource)
	setOptionalTrimmed(doc, "subject", subject)
	setOptionalTrimmed(doc, "label", label)
	if hopDepth > 0 {
		doc["hop_depth"] = hopDepth
	}
	if len(additionalTypes) > 0 {
		doc["additional_types"] = additionalTypes
	}
	if len(triggerIDs) > 0 {
		doc["trigger_ids"] = triggerIDs
	}
	if len(labelKVs) > 0 {
		labels, err := parseKeyValuePairs(labelKVs)
		if err != nil {
			return nil, err
		}
		doc["labels"] = labels
	}
	return json.Marshal(doc)
}

func buildEvaluateBaseDoc(provenance, tenantID, eventType string, hopDepth int) (map[string]any, error) {
	prov := strings.TrimSpace(provenance)
	if prov != string(domain.EventProvenanceInternal) && prov != string(domain.EventProvenanceWebhook) {
		return nil, fmt.Errorf("event-trigger evaluate requires --file or --provenance (internal|webhook)")
	}
	if strings.TrimSpace(tenantID) == "" {
		return nil, fmt.Errorf("event-trigger evaluate requires --tenant-id")
	}
	if strings.TrimSpace(eventType) == "" {
		return nil, fmt.Errorf("event-trigger evaluate requires --event-type")
	}
	if hopDepth < 0 {
		return nil, fmt.Errorf("--hop-depth must be non-negative")
	}
	return map[string]any{
		"provenance": prov,
		"tenant_id":  strings.TrimSpace(tenantID),
		"event_type": strings.TrimSpace(eventType),
	}, nil
}

func setOptionalTrimmed(doc map[string]any, key, value string) {
	if trimmed := strings.TrimSpace(value); trimmed != "" {
		doc[key] = trimmed
	}
}

func hasInlineEvaluateFlag(fs *pflag.FlagSet) bool {
	return slices.ContainsFunc([]string{
		"event-id", "provenance", "tenant-id", "event-type", "additional-type",
		"raw-source", "subject", "label", "label-kv", "hop-depth", "trigger-id",
	}, fs.Changed)
}

func parseKeyValuePairs(pairs []string) (map[string]string, error) {
	out := make(map[string]string, len(pairs))
	for _, raw := range pairs {
		k, v, ok := strings.Cut(raw, "=")
		k = strings.TrimSpace(k)
		if !ok || k == "" {
			return nil, fmt.Errorf("invalid --label-kv %q (expected key=value)", raw)
		}
		if _, exists := out[k]; exists {
			return nil, fmt.Errorf("duplicate --label-kv key %q", k)
		}
		out[k] = v
	}
	return out, nil
}

func writeEventTriggerEvalTable(w io.Writer, resp eventTriggerEvalResponse) error {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	if _, err := fmt.Fprintln(tw, "TRIGGER_ID\tNAME\tSOURCE\tENABLED\tMATCHED\tSKIP_REASON\tCANDIDATE"); err != nil {
		return err
	}
	for _, d := range resp.Decisions {
		name := d.TriggerName
		if name == "" {
			name = "-"
		}
		skip := d.SkipReason
		if skip == "" {
			skip = "-"
		}
		cand := "-"
		if d.Candidate != nil {
			if d.Candidate.Kind == "workflow" {
				cand = fmt.Sprintf("workflow(%d steps)", d.Candidate.StepCount)
			} else {
				cand = fmt.Sprintf("job(%s)", d.Candidate.PoolID)
			}
		}
		if _, err := fmt.Fprintf(tw, "%s\t%s\t%s\t%t\t%t\t%s\t%s\n",
			d.TriggerID, name, d.EventSource, d.Enabled, d.Matched, skip, cand); err != nil {
			return err
		}
	}
	return tw.Flush()
}
