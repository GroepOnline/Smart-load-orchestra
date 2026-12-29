package codegen

import "fmt"

func renderAdapterTestStub(name string, v testVariants) string {
	return fmt.Sprintf(`
type stub%sService struct {
	page       controlsvc.ListPage[domain.%s]
	item       domain.%s
	rev        int64
	err        error
	lastOpts   controlsvc.MutateOptions
	lastID     string
	lastCursor string
	lastLimit  int%s
}

%s
func (s *stub%sService) Create%s(_ context.Context, opts controlsvc.MutateOptions, item domain.%s) (domain.%s, int64, error) {
	s.lastOpts = opts
	return s.item, s.rev, s.err
}
func (s *stub%sService) Get%s(_ context.Context, id string) (domain.%s, int64, error) {
	s.lastID = id
	return s.item, s.rev, s.err
}
func (s *stub%sService) Put%s(_ context.Context, id string, opts controlsvc.MutateOptions, item domain.%s) (domain.%s, int64, error) {
	s.lastID = id
	s.lastOpts = opts
	return s.item, s.rev, s.err
}
func (s *stub%sService) Delete%s(_ context.Context, id string, opts controlsvc.MutateOptions) error {
	s.lastID = id
	s.lastOpts = opts
	return s.err
}
%s`,
		name, name, name, v.stubExtraFields,
		v.stubListMethod,
		name, name, name, name,
		name, name, name,
		name, name, name, name,
		name, name,
		v.extraStubMethods,
	)
}

func renderAdapterTestCases(name, varName string, v testVariants) string {
	return fmt.Sprintf(`
func Test%sTransportCRUDMapping(t *testing.T) {
	stub := &stub%sService{
		page: controlsvc.ListPage[domain.%s]{Items: []domain.%s{{}}, NextCursor: "next"},
		rev:  1,
	}
	adapter := New%sTransport(stub, 20)
	ctx := context.Background()
	cursor := "cursor"
	dry := true

	listRes, err := adapter.List%s(ctx, List%sRequestObject{Params: List%sParams{Cursor: &cursor}})
	if err != nil {
		t.Fatal(err)
	}
	list, ok := listRes.(List%s200JSONResponse)
	if !ok {
		t.Fatalf("list response type=%%T", listRes)
	}
	if len(list.Items) != 1 || list.NextCursor == nil || *list.NextCursor != "next" {
		t.Fatalf("list response=%%+v", list)
	}
	if stub.lastCursor != "cursor" || stub.lastLimit != 20 {
		t.Fatalf("list cursor/limit=%%q/%%d", stub.lastCursor, stub.lastLimit)
	}

	body := %s%s
	createRes, err := adapter.Create%s(ctx, Create%sRequestObject{
		Params: Create%sParams{IdempotencyKey: "idem-%s", DryRun: &dry},
		Body:   &%s,
	})
	if err != nil {
		t.Fatal(err)
	}
	created, ok := createRes.(Create%s201JSONResponse)
	if !ok {
		t.Fatalf("create response type=%%T", createRes)
	}
	if stub.lastOpts.IdempotencyKey != "idem-%s" || !stub.lastOpts.DryRun {
		t.Fatalf("create opts=%%+v", stub.lastOpts)
	}
%s
	if created.Headers.ETag == nil || *created.Headers.ETag != `+"`\"rev-1\"`"+` {
		t.Fatalf("create etag=%%v", created.Headers.ETag)
	}

	getRes, err := adapter.Get%s(ctx, Get%sRequestObject{Id: "id-1"})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := getRes.(Get%s200JSONResponse); !ok {
		t.Fatalf("get response type=%%T", getRes)
	}
	if stub.lastID != "id-1" {
		t.Fatalf("get id=%%q", stub.lastID)
	}

	putRes, err := adapter.Put%s(ctx, Put%sRequestObject{
		Id:     "id-2",
		Params: Put%sParams{IfMatch: `+"`\"rev-1\"`"+`, DryRun: &dry},
		Body:   &body,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := putRes.(Put%s200JSONResponse); !ok {
		t.Fatalf("put response type=%%T", putRes)
	}
	if stub.lastOpts.Precondition.IfMatch == nil || *stub.lastOpts.Precondition.IfMatch != `+"`\"rev-1\"`"+` {
		t.Fatalf("put opts=%%+v", stub.lastOpts)
	}

	deleteRes, err := adapter.Delete%s(ctx, Delete%sRequestObject{
		Id:     "id-3",
		Params: Delete%sParams{IfMatch: `+"`\"rev-1\"`"+`},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := deleteRes.(Delete%s204Response); !ok {
		t.Fatalf("delete response type=%%T", deleteRes)
	}
	if stub.lastID != "id-3" || stub.lastOpts.Precondition.IfMatch == nil {
		t.Fatalf("delete id/opts=%%q/%%+v", stub.lastID, stub.lastOpts)
	}
}
`,
		name, name, name, name, name,
		name, name, name, name,
		v.bodyInit, v.createBodyDecl,
		name, name, name, varName, v.createBodyVar,
		name, varName, v.tenantAssert,
		name, name, name,
		name, name, name, name,
		name, name, name, name,
	)
}
