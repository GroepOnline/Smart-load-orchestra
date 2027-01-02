package tests

import (
	"encoding/json"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	controlapi "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/control"
	"go.yaml.in/yaml/v3"
)

// These tests pin the A2.0 contract-hardening invariants from PR #47 so a
// later spec edit cannot silently undo them while every generated-code test
// still passes. They read the specs as data; `go generate` only proves that
// the specs and the generated files agree with each other.

func loadOpenAPISpec(t *testing.T, plane string) map[string]any {
	t.Helper()
	var doc map[string]any
	if err := yaml.Unmarshal(readFile(t, "../api/openapi/"+plane+"-v1.yaml"), &doc); err != nil {
		t.Fatalf("%s-v1.yaml: %v", plane, err)
	}
	return doc
}

func specMap(t *testing.T, parent map[string]any, keys ...string) map[string]any {
	t.Helper()
	cur := parent
	for _, key := range keys {
		next, ok := cur[key].(map[string]any)
		if !ok {
			t.Fatalf("expected map at %q, got %T", strings.Join(keys, "."), cur[key])
		}
		cur = next
	}
	return cur
}

func specList(t *testing.T, parent map[string]any, key string) []any {
	t.Helper()
	list, ok := parent[key].([]any)
	if !ok {
		t.Fatalf("expected list at %q, got %T", key, parent[key])
	}
	return list
}

func specInt(t *testing.T, parent map[string]any, key string) int {
	t.Helper()
	switch v := parent[key].(type) {
	case int:
		return v
	case int64:
		return int(v)
	case float64:
		return int(v)
	default:
		t.Fatalf("expected integer at %q, got %T", key, parent[key])
		return 0
	}
}

func walkSpecObjects(node any, visit func(map[string]any)) {
	switch v := node.(type) {
	case map[string]any:
		visit(v)
		for _, child := range v {
			walkSpecObjects(child, visit)
		}
	case []any:
		for _, child := range v {
			walkSpecObjects(child, visit)
		}
	}
}

func specOperations(t *testing.T, doc map[string]any) map[string]map[string]map[string]any {
	t.Helper()
	out := map[string]map[string]map[string]any{}
	for path, rawItem := range specMap(t, doc, "paths") {
		item, ok := rawItem.(map[string]any)
		if !ok {
			continue
		}
		ops := map[string]map[string]any{}
		for method, rawOp := range item {
			op, ok := rawOp.(map[string]any)
			if ok {
				ops[method] = op
			}
		}
		out[path] = ops
	}
	return out
}

func problemCodeEnum(t *testing.T, doc map[string]any) []string {
	t.Helper()
	props := specMap(t, doc, "components", "schemas", "Problem", "properties")
	code := specMap(t, props, "code")
	var out []string
	for _, raw := range specList(t, code, "enum") {
		value, ok := raw.(string)
		if !ok {
			t.Fatalf("Problem.code enum contains non-string %T", raw)
		}
		out = append(out, value)
	}
	if len(out) == 0 {
		t.Fatal("Problem.code enum is empty")
	}
	return out
}

func TestOpenAPIPlaneInvariants(t *testing.T) {
	for _, plane := range []string{"control", "node", "telemetry"} {
		t.Run(plane, func(t *testing.T) {
			doc := loadOpenAPISpec(t, plane)
			if got := doc["openapi"]; got != "3.1.2" {
				t.Fatalf("openapi = %v, want 3.1.2", got)
			}
			// PR #47 removed speculative exec-*.chefgroep.online server URLs
			// because no control endpoint exists yet; do not reintroduce one
			// without a verified origin.
			if servers, ok := doc["servers"]; ok && servers != nil {
				if list, _ := servers.([]any); len(list) > 0 {
					t.Errorf("spec declares servers %v; A2.0 removed unverified plane URLs", list)
				}
			}

			// Every date-time is RFC 3339 UTC, so the pattern must be anchored
			// on a literal Z (the domain's checkUTC rejects non-zero offsets).
			walkSpecObjects(doc, func(node map[string]any) {
				if node["format"] == "date-time" && node["pattern"] != "Z$" {
					t.Errorf("date-time without Z$ pattern: %v", node)
				}
			})

			for path, ops := range specOperations(t, doc) {
				if op, ok := ops["post"]; ok {
					// Lock acquisition is deliberately non-idempotent: replaying an
					// expired acquisition response as success would fabricate lock authority.
					// Conditional renew/release and ILB promote/rollback use required strong
					// ETags as their replay key.
					// Side-effect-free dry-run evaluation and webhook template preview are
					// read-only POST queries that perform zero mutations.
					// ILB autoresearch enforces strong If-Match for live staging and performs
					// zero mutations when dry_run=true.
					if path == "/v1/control/exclusive-leases/acquire" ||
						path == "/v1/control/event-triggers/evaluate" ||
						path == "/v1/control/webhooks/out/{id}/preview" ||
						path == "/v1/control/policy/ilb/autoresearch" ||
						path == "/v1/control/sources/{id}/preview" ||
						path == "/v1/control/webhooks/in/{sourceId}" ||
						(postUsesETagInsteadOfIdempotency(op) &&
							(strings.HasPrefix(path, "/v1/control/exclusive-leases/") ||
								strings.HasPrefix(path, "/v1/control/policy/ilb/"))) {
						continue
					}
					assertIdempotencyKey(t, plane, path, op)
				}
				if op, ok := ops["put"]; ok {
					assertETagSuccessResponse(t, plane, path, op)
				}
			}
		})
	}
}

func TestOpenAPIPostCoverage(t *testing.T) {
	posts := 0
	for _, plane := range []string{"control", "node", "telemetry"} {
		for _, ops := range specOperations(t, loadOpenAPISpec(t, plane)) {
			if _, ok := ops["post"]; ok {
				posts++
			}
		}
	}
	if posts != 68 {
		t.Errorf("mutating POST count = %d, want 68 (the contract hardening covers every current POST)", posts)
	}
}

func TestOpenAPIPutETagCoverage(t *testing.T) {
	puts := 0
	for _, plane := range []string{"control", "node", "telemetry"} {
		for _, ops := range specOperations(t, loadOpenAPISpec(t, plane)) {
			if _, ok := ops["put"]; ok {
				puts++
			}
		}
	}
	if puts != 22 {
		t.Errorf("PUT count = %d, want 22 (every write returns a revision ETag)", puts)
	}
}

func postUsesETagInsteadOfIdempotency(op map[string]any) bool {
	params, _ := op["parameters"].([]any)
	for _, raw := range params {
		param, ok := raw.(map[string]any)
		if ok && param["name"] == "If-Match" && param["in"] == "header" {
			if required, _ := param["required"].(bool); required {
				return true
			}
		}
	}
	return false
}

func assertIdempotencyKey(t *testing.T, plane, path string, op map[string]any) {
	t.Helper()
	params, _ := op["parameters"].([]any)
	for _, raw := range params {
		param, ok := raw.(map[string]any)
		if !ok || param["name"] != "Idempotency-Key" || param["in"] != "header" {
			continue
		}
		if required, _ := param["required"].(bool); !required {
			t.Errorf("%s %s: Idempotency-Key is not required", plane, path)
		}
		schema := specMap(t, param, "schema")
		if got := specInt(t, schema, "minLength"); got < 1 {
			t.Errorf("%s %s: Idempotency-Key minLength = %d, want >= 1", plane, path, got)
		}
		return
	}
	t.Errorf("%s %s: POST has no Idempotency-Key header parameter", plane, path)
}

func assertETagSuccessResponse(t *testing.T, plane, path string, op map[string]any) {
	t.Helper()
	responses := specMap(t, op, "responses")
	found := false
	for code, raw := range responses {
		if !strings.HasPrefix(code, "2") {
			continue
		}
		response, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		headers, ok := response["headers"].(map[string]any)
		if !ok {
			continue
		}
		etag, ok := headers["ETag"].(map[string]any)
		if !ok {
			continue
		}
		schema := specMap(t, etag, "schema")
		if got := schema["pattern"]; got != `^"rev-[0-9]+"$` {
			t.Errorf("%s %s: ETag pattern = %v", plane, path, got)
		}
		found = true
	}
	if !found {
		t.Errorf("%s %s: PUT success response has no ETag header", plane, path)
	}
}

func TestProblemCodeEnumsIdentical(t *testing.T) {
	control := problemCodeEnum(t, loadOpenAPISpec(t, "control"))
	if len(control) != 49 {
		t.Errorf("control Problem.code has %d values, want 49", len(control))
	}
	seen := map[string]bool{}
	for _, code := range control {
		if seen[code] {
			t.Errorf("control Problem.code duplicates %q", code)
		}
		seen[code] = true
	}
	for _, plane := range []string{"node", "telemetry"} {
		enum := problemCodeEnum(t, loadOpenAPISpec(t, plane))
		if !reflect.DeepEqual(control, enum) {
			t.Errorf("%s Problem.code enum differs from control: %d vs %d values", plane, len(enum), len(control))
		}
	}
}

func TestOpenAPISecurityOverrides(t *testing.T) {
	control := loadOpenAPISpec(t, "control")
	assertOperationSecurity(t, control, "/v1/control/webhooks/in/{sourceId}", "post", "WebhookHMAC")

	node := loadOpenAPISpec(t, "node")
	assertOperationSecurity(t, node, "/v1/node/enroll", "post", "BootstrapEnroll")
}

func assertOperationSecurity(t *testing.T, doc map[string]any, path, method, scheme string) {
	t.Helper()
	paths := specMap(t, doc, "paths")
	item, ok := paths[path].(map[string]any)
	if !ok {
		t.Fatalf("missing path %s", path)
	}
	op, ok := item[method].(map[string]any)
	if !ok {
		t.Fatalf("missing operation %s %s", method, path)
	}
	security, ok := op["security"].([]any)
	if !ok || len(security) != 1 {
		t.Fatalf("%s %s security = %v, want exactly one override for %s", method, path, op["security"], scheme)
	}
	requirement, ok := security[0].(map[string]any)
	if !ok {
		t.Fatalf("%s %s security requirement is %T", method, path, security[0])
	}
	if _, ok := requirement[scheme]; !ok {
		t.Fatalf("%s %s security = %v, want %s", method, path, requirement, scheme)
	}
	schemes := specMap(t, doc, "components", "securitySchemes")
	if _, ok := schemes[scheme]; !ok {
		t.Fatalf("%s %s references undefined security scheme %s", method, path, scheme)
	}
}

func TestGlobalSecurityRemainsBearer(t *testing.T) {
	for _, plane := range []string{"control", "node", "telemetry"} {
		doc := loadOpenAPISpec(t, plane)
		security, ok := doc["security"].([]any)
		if !ok || len(security) != 1 {
			t.Fatalf("%s global security = %v, want one BearerJWT requirement", plane, doc["security"])
		}
		requirement, ok := security[0].(map[string]any)
		if !ok {
			t.Fatalf("%s global security requirement is %T", plane, security[0])
		}
		if _, ok := requirement["BearerJWT"]; !ok {
			t.Errorf("%s global security = %v, want BearerJWT", plane, requirement)
		}
	}
}

func TestAuthProblemCodesAreContractEnums(t *testing.T) {
	known := map[string]bool{}
	for _, code := range problemCodeEnum(t, loadOpenAPISpec(t, "control")) {
		known[code] = true
	}
	for _, err := range []error{
		auth.ErrMissingToken,
		auth.ErrMalformedToken,
		auth.ErrToken,
		auth.ErrTokenExpired,
		auth.ErrTokenTTLExceeded,
		auth.ErrSubjectMismatch,
		auth.ErrTokenInactive,
		auth.ErrJWKSUnavailable,
		auth.ErrIntrospectionUnavailable,
		auth.ErrUnknownSecretProvider,
		auth.ErrInvalidSecretRef,
		auth.ErrSecretBindingDenied,
		auth.ErrSecretNotFound,
	} {
		if code := auth.ProblemCode(err); !known[code] {
			t.Errorf("auth emits Problem.code %q (%v) that is not in the contract enum", code, err)
		}
	}
}

func TestScheduleOpenAPIHandlerParity(t *testing.T) {
	control := loadOpenAPISpec(t, "control")
	ops := specOperations(t, control)

	wantOps := map[string][]string{
		"/v1/control/schedules":               {"get", "post"},
		"/v1/control/schedules/{id}":          {"get", "put", "delete"},
		"/v1/control/schedules/{id}/pause":    {"post"},
		"/v1/control/schedules/{id}/resume":   {"post"},
		"/v1/control/schedules/{id}/trigger":  {"post"},
		"/v1/control/schedules/{id}/backfill": {"post"},
	}
	for path, methods := range wantOps {
		pathOps, ok := ops[path]
		if !ok {
			t.Fatalf("control-v1.yaml missing schedule path %s", path)
		}
		for _, method := range methods {
			op, ok := pathOps[method]
			if !ok {
				t.Errorf("control-v1.yaml missing %s %s", strings.ToUpper(method), path)
				continue
			}
			if method == "post" && strings.HasPrefix(path, "/v1/control/schedules/{id}/") {
				assertIdempotencyKey(t, "control", path, op)
				if !postUsesETagInsteadOfIdempotency(op) {
					t.Errorf("control %s: mutating schedule action must require If-Match header", path)
				}
			}
		}
	}

	// Verify overlap_policy enum parity across OpenAPI, JSON Schema, and domain constants.
	wantPolicies := []string{
		string(domain.OverlapSkip),
		string(domain.OverlapAllow),
		string(domain.OverlapCancelOther),
		string(domain.OverlapBufferOne),
	}
	slices.Sort(wantPolicies)

	openAPIPolicySchema := specMap(t, control, "components", "schemas", "Schedule", "properties", "overlap_policy")
	var openAPIPolicies []string
	for _, raw := range specList(t, openAPIPolicySchema, "enum") {
		openAPIPolicies = append(openAPIPolicies, raw.(string))
	}
	slices.Sort(openAPIPolicies)
	if !reflect.DeepEqual(openAPIPolicies, wantPolicies) {
		t.Errorf("OpenAPI ScheduleOverlapPolicy enum = %v, want %v", openAPIPolicies, wantPolicies)
	}

	var jsonSchema map[string]any
	if err := json.Unmarshal(readFile(t, "../schemas/schedule.schema.json"), &jsonSchema); err != nil {
		t.Fatalf("schemas/schedule.schema.json: %v", err)
	}
	schemaProps := specMap(t, jsonSchema, "properties", "overlap_policy")
	var schemaPolicies []string
	for _, raw := range specList(t, schemaProps, "enum") {
		schemaPolicies = append(schemaPolicies, raw.(string))
	}
	slices.Sort(schemaPolicies)
	if !reflect.DeepEqual(schemaPolicies, wantPolicies) {
		t.Errorf("JSON Schema overlap_policy enum = %v, want %v", schemaPolicies, wantPolicies)
	}

	// Verify control HTTP Transport implements StrictServerInterface and every schedule handler method.
	var _ controlapi.StrictServerInterface = (*controlapi.Transport)(nil)
	transportType := reflect.TypeFor[*controlapi.Transport]()
	for _, method := range []string{
		"ListSchedule",
		"CreateSchedule",
		"GetSchedule",
		"PutSchedule",
		"DeleteSchedule",
		"PauseSchedule",
		"ResumeSchedule",
		"TriggerSchedule",
		"BackfillSchedule",
	} {
		if _, ok := transportType.MethodByName(method); !ok {
			t.Errorf("controlapi.Transport missing schedule handler method %s", method)
		}
	}
}
