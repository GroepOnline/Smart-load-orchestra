package control

import (
	"context"
	"testing"

	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type stubExecutionProfileService struct {
	lastOpts controlsvc.MutateOptions
}

func (s *stubExecutionProfileService) ListExecutionProfiles(context.Context, string, int) (controlsvc.ListPage[domain.ExecutionProfile], error) {
	return controlsvc.ListPage[domain.ExecutionProfile]{}, nil
}
func (s *stubExecutionProfileService) CreateExecutionProfile(_ context.Context, opts controlsvc.MutateOptions, p domain.ExecutionProfile) (domain.ExecutionProfile, int64, error) {
	s.lastOpts = opts
	return p, 1, nil
}
func (s *stubExecutionProfileService) GetExecutionProfile(context.Context, string) (domain.ExecutionProfile, int64, error) {
	return domain.ExecutionProfile{}, 1, nil
}
func (s *stubExecutionProfileService) PutExecutionProfile(_ context.Context, _ string, opts controlsvc.MutateOptions, p domain.ExecutionProfile) (domain.ExecutionProfile, int64, error) {
	s.lastOpts = opts
	return p, 1, nil
}
func (s *stubExecutionProfileService) DeleteExecutionProfile(_ context.Context, _ string, opts controlsvc.MutateOptions) error {
	s.lastOpts = opts
	return nil
}

func TestExecutionProfileTransportCreateMapsOptions(t *testing.T) {
	dry := true
	stub := &stubExecutionProfileService{}
	adapter := NewExecutionProfileTransport(stub, 20)
	body := ExecutionProfile{}
	res, err := adapter.CreateExecutionProfile(context.Background(), CreateExecutionProfileRequestObject{
		Params: CreateExecutionProfileParams{IdempotencyKey: "idem-profile", DryRun: &dry},
		Body:   &body,
	})
	if err != nil {
		t.Fatal(err)
	}
	created, ok := res.(CreateExecutionProfile201JSONResponse)
	if !ok {
		t.Fatalf("response type=%T", res)
	}
	if stub.lastOpts.IdempotencyKey != "idem-profile" || !stub.lastOpts.DryRun {
		t.Fatalf("opts=%+v", stub.lastOpts)
	}
	if created.Headers.ETag == nil || *created.Headers.ETag != `"rev-1"` {
		t.Fatalf("etag=%v", created.Headers.ETag)
	}
}
