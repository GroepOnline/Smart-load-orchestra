package controlcmd

import (
	"context"
	"fmt"
	"io"
	"net/http"

	controlsdk "github.com/GroepOnline/Smart-load-orchestra/pkg/sdk/control"
)

type eventTriggerOps struct{}

func (eventTriggerOps) List(ctx context.Context, client *controlsdk.Client, cursor *string) (*http.Response, error) {
	return client.ListEventTrigger(ctx, &controlsdk.ListEventTriggerParams{Cursor: cursor})
}

func (eventTriggerOps) Get(ctx context.Context, client *controlsdk.Client, id string) (*http.Response, error) {
	return client.GetEventTrigger(ctx, id)
}

func (eventTriggerOps) Create(ctx context.Context, client *controlsdk.Client, key string, dryRun bool, body io.Reader) (*http.Response, error) {
	return client.CreateEventTriggerWithBody(ctx, &controlsdk.CreateEventTriggerParams{IdempotencyKey: key, DryRun: dryRunPtr(dryRun)}, "application/json", body)
}

func (eventTriggerOps) Update(ctx context.Context, client *controlsdk.Client, id, ifMatch string, dryRun bool, body io.Reader) (*http.Response, error) {
	return client.PutEventTriggerWithBody(ctx, id, &controlsdk.PutEventTriggerParams{IfMatch: ifMatch, DryRun: dryRunPtr(dryRun)}, "application/json", body)
}

func (eventTriggerOps) Delete(ctx context.Context, client *controlsdk.Client, id, ifMatch string) (*http.Response, error) {
	return client.DeleteEventTrigger(ctx, id, &controlsdk.DeleteEventTriggerParams{IfMatch: ifMatch})
}

var eventTriggerCRUD = resourceCRUD{
	name:     "event-trigger",
	docLabel: "EventTrigger",
	basePath: "/v1/control/event-triggers",
	ops:      eventTriggerOps{},
}

func isEventTriggerSubcommand(arg string) bool {
	switch arg {
	case "list", "get", "create", "update", "delete":
		return true
	default:
		return false
	}
}

func eventTriggerFlagTakesValue(flag string) bool {
	switch flag {
	case "--endpoint", "--cursor", "--file", "-f", "--idempotency-key", "--if-match":
		return true
	default:
		return false
	}
}

func eventTriggerUsage(w io.Writer) {
	_, _ = fmt.Fprint(w, `Usage:
  chef-cli event-trigger list [--cursor <cursor>] [--endpoint <url>]
  chef-cli event-trigger get <triggerId> [--endpoint <url>]
  chef-cli event-trigger create --file <path|-> [--idempotency-key <key>] [--dry-run] [--endpoint <url>]
  chef-cli event-trigger update <triggerId> --file <path|-> [--if-match <rev>] [--dry-run] [--endpoint <url>]
  chef-cli event-trigger delete <triggerId> (--yes | --dry-run) [--if-match <rev>] [--endpoint <url>]
`)
}

// EventTriggerCommand returns the `chef-cli event-trigger` command handler.
func (r *Runner) EventTriggerCommand() func(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	return r.eventTriggerCmd
}

func (r *Runner) eventTriggerCmd(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		eventTriggerUsage(stderr)
		return fmt.Errorf("event-trigger requires a subcommand (list, get, create, update, delete)")
	}
	if action, remaining, ok := extractCommandAction(args, eventTriggerFlagTakesValue, isEventTriggerSubcommand); ok {
		switch action {
		case "list":
			return r.runList(ctx, eventTriggerCRUD, remaining, stdout, stderr)
		case "get":
			return r.runGet(ctx, eventTriggerCRUD, remaining, stdout, stderr)
		case "create":
			return r.runCreate(ctx, eventTriggerCRUD, remaining, stdin, stdout, stderr)
		case "update":
			return r.runUpdate(ctx, eventTriggerCRUD, remaining, stdin, stdout, stderr)
		case "delete":
			return r.runDelete(ctx, eventTriggerCRUD, remaining, stdout, stderr)
		}
	}
	if hasCommandHelpArg(args, eventTriggerFlagTakesValue) {
		eventTriggerUsage(stdout)
		return nil
	}
	eventTriggerUsage(stderr)
	return fmt.Errorf("unknown event-trigger subcommand (supported: list, get, create, update, delete)")
}
