package eventtrigger

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"text/tabwriter"

	"github.com/spf13/pflag"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func webhookFlagTakesValue(flag string) bool {
	switch flag {
	case "--endpoint", "--idempotency-key", "--cursor", "--file", "-f", "--event-id", "--event-type":
		return true
	default:
		return false
	}
}

func webhookUsage(w io.Writer) {
	_, _ = fmt.Fprint(w, `Usage:
  chef-cli webhook list [--cursor <cursor>] [--table] [--endpoint URL]
  chef-cli webhook get <id> [--endpoint URL]
  chef-cli webhook create --file <path|-> [--idempotency-key KEY] [--dry-run] [--endpoint URL]
  chef-cli webhook update <id> --file <path|-> [--if-match <rev>] [--dry-run] [--endpoint URL]
  chef-cli webhook delete <id> (--yes | --dry-run) [--if-match <rev>] [--endpoint URL]
  chef-cli webhook preview <id> [--file <path|->] [--event-id <id>] [--event-type <type>] [--endpoint URL]
  chef-cli webhook test <id> [--endpoint URL] [--idempotency-key KEY]
`)
}

// WebhookCommand returns a chef-cli handler for `chef-cli webhook`.
func WebhookCommand(deps Deps) func(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	return func(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
		return runWebhook(ctx, deps, args, stdin, stdout, stderr)
	}
}

func runWebhook(ctx context.Context, deps Deps, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		webhookUsage(stderr)
		return fmt.Errorf("webhook requires a subcommand (list, get, create, update, delete, preview, test)")
	}
	if deps.HasCommandHelpArg(args, webhookFlagTakesValue) {
		webhookUsage(stdout)
		return nil
	}
	action, remaining, ok := deps.ExtractCommandAction(args, webhookFlagTakesValue, nil)
	if !ok {
		webhookUsage(stderr)
		return fmt.Errorf("webhook requires a subcommand (list, get, create, update, delete, preview, test)")
	}
	switch action {
	case "list":
		return webhookListCmd(ctx, deps, remaining, stdout, stderr)
	case "get":
		return deps.IDGetCmd("webhook get", "/v1/control/webhooks/out/{id}")(ctx, remaining, stdin, stdout, stderr)
	case "preview":
		return webhookPreviewCmd(ctx, deps, remaining, stdin, stdout, stderr)
	case "test":
		return webhookTestCmd(ctx, deps, remaining, stdout, stderr)
	default:
		webhookUsage(stderr)
		return fmt.Errorf("unknown webhook subcommand %q (supported: list, get, create, update, delete, preview, test)", action)
	}
}

func webhookListCmd(ctx context.Context, deps Deps, args []string, stdout, stderr io.Writer) error {
	return RunPagedList(ctx, deps, PagedListSpec[domain.WebhookDestination]{
		CmdName:    "webhook list",
		TableHelp:  "render webhooks as a human-readable table instead of JSON",
		APIPath:    "/v1/control/webhooks/out",
		WriteTable: writeWebhooksTable,
	}, args, stdout, stderr)
}

func writeWebhooksTable(w io.Writer, items []domain.WebhookDestination) error {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	if _, err := fmt.Fprintln(tw, "ID\tENDPOINT\tCONNECTOR\tEVENT_TYPES\tREV"); err != nil {
		return err
	}
	for _, item := range items {
		connector := string(domain.WebhookConnectorKindGeneric)
		if item.Connector != nil && item.Connector.Kind != "" {
			connector = string(item.Connector.Kind)
		}
		types := strings.Join(item.EventTypes, ",")
		if types == "" {
			types = "-"
		}
		rev := "-"
		if item.Revision > 0 {
			rev = fmt.Sprintf("rev-%d", item.Revision)
		}
		if _, err := fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\n",
			item.ID, item.Endpoint, connector, types, rev); err != nil {
			return err
		}
	}
	return tw.Flush()
}

func webhookPreviewCmd(ctx context.Context, deps Deps, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet("webhook preview", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	filePath := fs.StringP("file", "f", "", "optional path to JSON sample event payload, or '-' for stdin")
	eventID := fs.String("event-id", "", "optional sample event id")
	eventType := fs.String("event-type", "", "optional sample event type")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 1 {
		return fmt.Errorf("webhook preview requires exactly one webhook id")
	}
	id, err := deps.ResourceID(fs.Arg(0), "webhook id")
	if err != nil {
		return err
	}
	bodyBytes, err := buildWebhookPreviewBody(deps, *filePath, stdin, *eventID, *eventType)
	if err != nil {
		return err
	}
	ep, err := deps.ResolveEndpoint(*endpoint)
	if err != nil {
		return err
	}
	apiPath := "/v1/control/webhooks/out/" + id + "/preview"
	hdr := http.Header{}
	if len(bodyBytes) > 0 {
		hdr.Set("Content-Type", "application/json")
	}
	res, err := deps.APIDo(ctx, http.MethodPost, ep+apiPath, bodyBytes, hdr, false)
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
	return deps.WriteBody(stdout, body)
}

func buildWebhookPreviewBody(deps Deps, filePath string, stdin io.Reader, eventID, eventType string) ([]byte, error) {
	req := map[string]any{}
	if strings.TrimSpace(filePath) != "" {
		raw, err := deps.ReadPayload(filePath, stdin)
		if err != nil {
			return nil, err
		}
		var doc map[string]any
		if err := json.Unmarshal(raw, &doc); err != nil {
			return nil, fmt.Errorf("decode webhook preview payload %s: %w", filePath, err)
		}
		req["payload"] = doc
		if id, ok := doc["id"].(string); ok && strings.TrimSpace(id) != "" && strings.TrimSpace(eventID) == "" {
			eventID = id
		}
		if typ, ok := doc["type"].(string); ok && strings.TrimSpace(typ) != "" && strings.TrimSpace(eventType) == "" {
			eventType = typ
		}
	}
	if strings.TrimSpace(eventID) != "" {
		req["event_id"] = strings.TrimSpace(eventID)
	}
	if strings.TrimSpace(eventType) != "" {
		req["event_type"] = strings.TrimSpace(eventType)
	}
	if len(req) == 0 {
		return nil, nil
	}
	return json.Marshal(req)
}

type webhookTestRequest struct {
	endpoint       string
	path           string
	idempotencyKey string
	generatedKey   bool
}

func parseWebhookTestRequest(deps Deps, args []string, stderr io.Writer) (webhookTestRequest, error) {
	var zero webhookTestRequest
	fs := pflag.NewFlagSet("webhook test", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	idempotencyKey := fs.String("idempotency-key", "", "replay-safe Idempotency-Key header (randomly generated with replay hint when omitted)")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return zero, errHelpShown
		}
		return zero, err
	}
	if fs.NArg() != 1 {
		return zero, fmt.Errorf("webhook test requires exactly one webhook id")
	}
	id, err := deps.ResourceID(fs.Arg(0), "webhook id")
	if err != nil {
		return zero, err
	}
	explicitKey := fs.Changed("idempotency-key")
	key, err := deps.ResolveIdempotencyKey("webhook-test", id, false, *idempotencyKey, explicitKey)
	if err != nil {
		return zero, err
	}
	ep, err := deps.ResolveEndpoint(*endpoint)
	if err != nil {
		return zero, err
	}
	return webhookTestRequest{
		endpoint:       ep,
		path:           "/v1/control/webhooks/out/" + id + "/test",
		idempotencyKey: key,
		generatedKey:   !explicitKey,
	}, nil
}

func webhookTestCmd(ctx context.Context, deps Deps, args []string, stdout, stderr io.Writer) error {
	req, err := parseWebhookTestRequest(deps, args, stderr)
	if errors.Is(err, errHelpShown) {
		return nil
	}
	if err != nil {
		return err
	}
	hdr := http.Header{"Idempotency-Key": {req.idempotencyKey}}
	res, err := deps.APIDo(ctx, http.MethodPost, req.endpoint+req.path, nil, hdr, false)
	if err != nil {
		return deps.WithGeneratedKeyHint(err, req.idempotencyKey, req.generatedKey, false)
	}
	body, err := deps.ReadBody(res)
	_ = res.Body.Close()
	if err != nil {
		return deps.WithGeneratedKeyHint(err, req.idempotencyKey, req.generatedKey, false)
	}
	if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
		return deps.WithGeneratedKeyHint(deps.ResponseError(http.MethodPost, req.path, res, body), req.idempotencyKey, req.generatedKey, false)
	}
	return deps.WithCommittedWriteKeyHint(deps.WriteBody(stdout, body), req.idempotencyKey, req.generatedKey, false)
}
