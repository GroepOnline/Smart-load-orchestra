package controlcmd

import (
	"context"
	"io"
	"net/http"

	controlsdk "github.com/GroepOnline/Smart-load-orchestra/pkg/sdk/control"
)

type scheduleUpdateOps struct{}

func (scheduleUpdateOps) Get(ctx context.Context, client *controlsdk.Client, id string) (*http.Response, error) {
	return client.GetSchedule(ctx, id)
}

func (scheduleUpdateOps) Update(ctx context.Context, client *controlsdk.Client, id, ifMatch string, dryRun bool, body io.Reader) (*http.Response, error) {
	return client.PutScheduleWithBody(ctx, id, &controlsdk.PutScheduleParams{IfMatch: ifMatch, DryRun: dryRunPtr(dryRun)}, "application/json", body)
}

var scheduleCRUD = resourceCRUD{
	name:     "schedule",
	docLabel: "Schedule",
	basePath: "/v1/control/schedules",
	upd:      scheduleUpdateOps{},
}

// ScheduleUpdate implements `chef-cli schedule update <scheduleId> --file <path|->`.
func (r *Runner) ScheduleUpdate(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	return r.runUpdate(ctx, scheduleCRUD, args, stdin, stdout, stderr)
}
