package codegen

import "fmt"

func renderAdapterImpl(name, plural string) string {
	varName := lowerFirst(name)
	v := buildImplVariants(name, plural)
	return renderAdapterImplHeader(name, varName, v) + renderAdapterImplHandlers(name, varName, v)
}

func renderAdapterImplHeader(name, varName string, v implVariants) string {
	return fmt.Sprintf(`
type %sService interface {
	%s
	Create%s(ctx context.Context, opts controlsvc.MutateOptions, item domain.%s) (domain.%s, int64, error)
	Get%s(ctx context.Context, id string) (domain.%s, int64, error)
	Put%s(ctx context.Context, id string, opts controlsvc.MutateOptions, item domain.%s) (domain.%s, int64, error)
	Delete%s(ctx context.Context, id string, opts controlsvc.MutateOptions) error%s
}

var _ %sService = (*controlsvc.Service)(nil)

// %sTransport is the generated transport/domain boundary for the %s family.
type %sTransport struct {
	svc          %sService
	defaultLimit int
}

func New%sTransport(svc %sService, defaultLimit int) *%sTransport {
	return &%sTransport{svc: svc, defaultLimit: defaultLimit}
}

func generated%sFromDomain(item domain.%s) (%s, error) {
	return convertJSON[domain.%s, %s](item)
}

func domain%sFromGenerated(item %s) (domain.%s, error) {
	return convertJSON[%s, domain.%s](item)
}
%s`,
		varName, v.listSig,
		name, name, name,
		name, name,
		name, name, name,
		name, v.extraServiceMethods,
		varName,
		name, name, name, varName,
		name, varName, name, name,
		name, name, name, name, name,
		name, name, name, name, name,
		v.createConversion,
	)
}

func renderAdapterImplHandlers(name, varName string, v implVariants) string {
	return fmt.Sprintf(`
func (a *%sTransport) List%s(ctx context.Context, request List%sRequestObject) (List%sResponseObject, error) {
%s
	if err != nil {
		return nil, err
	}
	items := make([]%s, 0, len(page.Items))
	for _, item := range page.Items {
		converted, err := generated%sFromDomain(item)
		if err != nil {
			return nil, err
		}
		items = append(items, converted)
	}
	response := List%s200JSONResponse{Items: items}
	if page.NextCursor != "" {
		response.NextCursor = &page.NextCursor
	}
	return response, nil
}

func (a *%sTransport) Create%s(ctx context.Context, request Create%sRequestObject) (Create%sResponseObject, error) {
	if request.Body == nil {
		return nil, transportBadRequest("create %s body is required")
	}
	domainBody, err := %s
	if err != nil {
		return nil, err
	}
%s	created, rev, err := a.svc.Create%s(ctx, %s, domainBody)
	if err != nil {
		return nil, err
	}
	body, err := generated%sFromDomain(created)
	if err != nil {
		return nil, err
	}
	return Create%s201JSONResponse{Body: body, Headers: Create%s201ResponseHeaders{ETag: revisionETag(rev)}}, nil
}

func (a *%sTransport) Get%s(ctx context.Context, request Get%sRequestObject) (Get%sResponseObject, error) {
	item, rev, err := a.svc.Get%s(ctx, request.Id)
	if err != nil {
		return nil, err
	}
	body, err := generated%sFromDomain(item)
	if err != nil {
		return nil, err
	}
	return Get%s200JSONResponse{Body: body, Headers: Get%s200ResponseHeaders{ETag: revisionETag(rev)}}, nil
}

func (a *%sTransport) Put%s(ctx context.Context, request Put%sRequestObject) (Put%sResponseObject, error) {
	if request.Body == nil {
		return nil, transportBadRequest("put %s body is required")
	}
	domainBody, err := domain%sFromGenerated(*request.Body)
	if err != nil {
		return nil, err
	}
	updated, rev, err := a.svc.Put%s(ctx, request.Id, conditionalMutationOptions(ctx, request.Params.IfMatch, request.Params.DryRun), domainBody)
	if err != nil {
		return nil, err
	}
	body, err := generated%sFromDomain(updated)
	if err != nil {
		return nil, err
	}
	return Put%s200JSONResponse{Body: body, Headers: Put%s200ResponseHeaders{ETag: revisionETag(rev)}}, nil
}

func (a *%sTransport) Delete%s(ctx context.Context, request Delete%sRequestObject) (Delete%sResponseObject, error) {
	if err := a.svc.Delete%s(ctx, request.Id, conditionalMutationOptions(ctx, request.Params.IfMatch, nil)); err != nil {
		return nil, err
	}
	return Delete%s204Response{}, nil
}
`,
		name, name, name, name, v.listCall, name, name, name,
		name, name, name, name, varName, v.createBodyConversion, v.createOptsSetup, name, v.createOpts, name, name, name,
		name, name, name, name, name, name, name, name,
		name, name, name, name, varName, name, name, name, name, name,
		name, name, name, name, name, name,
	)
}

func renderAdapterTest(name, plural string) string {
	varName := lowerFirst(name)
	v := buildTestVariants(name, plural)
	return renderAdapterTestStub(name, v) + renderAdapterTestCRUD(name, varName, v)
}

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

func renderAdapterTestCRUD(name, varName string, v testVariants) string {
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
