package conformance

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
)

// TB is the minimal testing surface the suite needs; *testing.T satisfies it
// and a port to another harness only has to reproduce these methods.
type TB interface {
	Helper()
	Errorf(format string, args ...any)
	Fatalf(format string, args ...any)
	Skipf(format string, args ...any)
	Logf(format string, args ...any)
	Cleanup(func())
	Context() context.Context
}

// Suite is a black-box Plane-2 conformance client. It knows nothing about the
// reference mock: swap baseURL and TokenProvider to test any implementation.
type Suite struct {
	base     string
	hc       *http.Client
	tokens   TokenProvider
	fixtures map[string]string
	live     bool
	idemSeq  atomic.Int64
}

// Options configures a Suite against an arbitrary target.
type Options struct {
	BaseURL  string
	Tokens   TokenProvider
	Fixtures map[string]string
	LiveMode bool // enables env-documented skip semantics
}

// NewSuite builds a Suite; fixtures absent from the map make dependent
// checks skip via fixture().
func NewSuite(opts Options) *Suite {
	return &Suite{
		base:     strings.TrimRight(opts.BaseURL, "/"),
		hc:       &http.Client{},
		tokens:   opts.Tokens,
		fixtures: opts.Fixtures,
		live:     opts.LiveMode,
	}
}

// MockSuite returns a Suite wired to a fresh reference MockServer.
func MockSuite(t TB) *Suite {
	t.Helper()
	srv := NewMockServer(t)
	return NewSuite(Options{
		BaseURL:  srv.URL,
		Tokens:   MockTokenProvider{},
		Fixtures: mockFixtures(),
	})
}

// mockFixtures maps every fixture key the checks consume to the seeded mock
// world. Values that are lists use "," separation.
func mockFixtures() map[string]string {
	return map[string]string{
		"sys.online":            SysOnline,
		"reg.bound":             RegBound,
		"attempt.offered":       AttOffer1 + "," + AttOffer2 + "," + AttOffer3,
		"attempt.running":       AttRun,
		"attempt.running.fence": strconv.FormatInt(FenceRun, 10),
		"attempt.expired":       AttExpired,
		"attempt.expired.fence": strconv.FormatInt(FenceExpired, 10),
		"attempt.claim.reject": SysDraining + "/" + AttOfferDrain + "," +
			SysOffline + "/" + AttOfferOffline + "," +
			SysActive + "/" + AttOfferActive + "," +
			SysPaused + "/" + AttOfferPaused,
		"attempt.renew.reject": SysDraining + "/" + AttRunDrain + ":" + strconv.FormatInt(FenceRunDrain, 10) + "," +
			SysOffline + "/" + AttRunOffline + ":" + strconv.FormatInt(FenceRunOff, 10) + "," +
			SysActive + "/" + AttRunActive + ":" + strconv.FormatInt(FenceRunAct, 10) + "," +
			SysPaused + "/" + AttRunPaused + ":" + strconv.FormatInt(FenceRunPaus, 10),
		"attempt.claim.foreign":     AttOfferOther,
		"attempt.foreign":           AttRunOther,
		"attempt.foreign.fence":     strconv.FormatInt(FenceRunOth, 10),
		"attempt.reconciling":       AttRecon,
		"attempt.reconciling.fence": strconv.FormatInt(FenceRecon, 10),
	}
}

// envFixtureNames maps fixture keys to CHEF_CONFORMANCE_* variables for live
// runs; documented in tests/conformance/README.md.
var envFixtureNames = map[string]string{
	"sys.online":                "CHEF_CONFORMANCE_SYS_ID",
	"reg.bound":                 "CHEF_CONFORMANCE_REG_ID",
	"attempt.offered":           "CHEF_CONFORMANCE_ATTEMPT_OFFERED",
	"attempt.running":           "CHEF_CONFORMANCE_ATTEMPT_RUNNING",
	"attempt.running.fence":     "CHEF_CONFORMANCE_ATTEMPT_RUNNING_FENCE",
	"attempt.expired":           "CHEF_CONFORMANCE_ATTEMPT_EXPIRED",
	"attempt.expired.fence":     "CHEF_CONFORMANCE_ATTEMPT_EXPIRED_FENCE",
	"attempt.claim.reject":      "CHEF_CONFORMANCE_ATTEMPT_CLAIM_REJECT",
	"attempt.renew.reject":      "CHEF_CONFORMANCE_ATTEMPT_RENEW_REJECT",
	"attempt.claim.foreign":     "CHEF_CONFORMANCE_ATTEMPT_CLAIM_FOREIGN",
	"attempt.foreign":           "CHEF_CONFORMANCE_ATTEMPT_FOREIGN",
	"attempt.foreign.fence":     "CHEF_CONFORMANCE_ATTEMPT_FOREIGN_FENCE",
	"attempt.reconciling":       "CHEF_CONFORMANCE_ATTEMPT_RECONCILING",
	"attempt.reconciling.fence": "CHEF_CONFORMANCE_ATTEMPT_RECONCILING_FENCE",
}

// LiveSuite builds a Suite from CHEF_CONFORMANCE_* environment variables.
func LiveSuite() (*Suite, error) {
	base := os.Getenv("CHEF_CONFORMANCE_TARGET_URL")
	if base == "" {
		return nil, errors.New("CHEF_CONFORMANCE_TARGET_URL is required for live conformance")
	}
	fixtures := map[string]string{}
	for key, env := range envFixtureNames {
		if v := os.Getenv(env); v != "" {
			fixtures[key] = v
		}
	}
	return NewSuite(Options{
		BaseURL:  base,
		Tokens:   NewEnvTokenProvider(),
		Fixtures: fixtures,
		LiveMode: true,
	}), nil
}

// fixture returns a provisioned value or skips the check when the target
// does not provide it (live runs only provision what the operator seeded).
func (s *Suite) fixture(t TB, key string) string {
	t.Helper()
	v, ok := s.fixtures[key]
	if !ok || v == "" {
		t.Skipf("fixture %q unavailable; set %s (see tests/conformance/README.md)", key, envFixtureNames[key])
	}
	return v
}

// fixtureList splits a comma-separated fixture.
func (s *Suite) fixtureList(t TB, key string) []string {
	t.Helper()
	return strings.Split(s.fixture(t, key), ",")
}

// consumeFixture pops the next entry of a list fixture; skips when drained.
func (s *Suite) consumeFixture(t TB, key string) string {
	t.Helper()
	list := s.fixtureList(t, key)
	curKey := key + "#cursor"
	cur := 0
	if v, ok := s.fixtures[curKey]; ok {
		cur, _ = strconv.Atoi(v)
	}
	if cur >= len(list) {
		t.Skipf("fixture %q exhausted (%d entries)", key, len(list))
	}
	s.fixtures[curKey] = strconv.Itoa(cur + 1)
	return strings.TrimSpace(list[cur])
}

// token fetches a scenario token, skipping when the provider cannot mint it.
func (s *Suite) token(t TB, kind TokenKind, sysID string) string {
	t.Helper()
	tok, err := s.tokens.Token(kind, sysID)
	if errors.Is(err, ErrTokenUnavailable) {
		t.Skipf("token scenario %q unavailable: %v", kind, err)
	}
	if err != nil {
		t.Fatalf("token scenario %q: %v", kind, err)
	}
	return tok
}

// ---- HTTP plumbing ----

type reqOpts struct {
	tokenKind TokenKind // empty string means no Authorization header
	noAuth    bool
	sysID     string // subject the token is minted for
	token     string // explicit bearer token override
	idem      string // "AUTO" generates a fresh key; "" omits the header
	fence     string // raw X-Fence-Token value; "OMIT" omits header
	body      any    // marshaled as JSON when non-nil
	rawBody   []byte // sent verbatim instead of body
	ua        string // User-Agent override; "" uses the conforming default
	headers   map[string]string
}

type resp struct {
	status int
	header http.Header
	body   []byte
	obj    map[string]any
}

func (s *Suite) do(t TB, method, path string, opts reqOpts) *resp {
	t.Helper()
	var rdr io.Reader
	var raw []byte
	if opts.rawBody != nil {
		raw = opts.rawBody
		rdr = bytes.NewReader(raw)
	} else if opts.body != nil {
		raw, _ = json.Marshal(opts.body)
		rdr = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(t.Context(), method, s.base+path, rdr)
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	ua := opts.ua
	if ua == "" {
		ua = userAgent
	}
	if ua != "OMIT" {
		req.Header.Set("User-Agent", ua)
	}
	if opts.noAuth {
		req.Header["Authorization"] = nil
	} else {
		tok := opts.token
		if tok == "" && opts.tokenKind != "" {
			sysID := opts.sysID
			if sysID == "" {
				sysID = s.fixture(t, "sys.online")
			}
			tok = s.token(t, opts.tokenKind, sysID)
		}
		if tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
	}
	if opts.idem == "AUTO" {
		req.Header.Set("Idempotency-Key", fmt.Sprintf("idem-%06d", s.idemSeq.Add(1)))
	} else if opts.idem != "" && opts.idem != "OMIT" {
		req.Header.Set("Idempotency-Key", opts.idem)
	}
	if opts.fence == "OMIT" {
		// leave unset
	} else if opts.fence != "" {
		req.Header.Set("X-Fence-Token", opts.fence)
	}
	for k, v := range opts.headers {
		req.Header.Set(k, v)
	}
	res, err := s.hc.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer func() {
		if err := res.Body.Close(); err != nil {
			t.Errorf("close body: %v", err)
		}
	}()
	body, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	out := &resp{status: res.StatusCode, header: res.Header, body: body}
	if ct := res.Header.Get("Content-Type"); strings.HasPrefix(ct, "application/json") || strings.HasPrefix(ct, "application/problem+json") {
		_ = json.Unmarshal(body, &out.obj)
	}
	return out
}

// ---- assertions ----

func expectStatus(t TB, r *resp, want int) {
	t.Helper()
	if r.status != want {
		t.Fatalf("status = %d; want %d (body: %s)", r.status, want, truncate(r.body))
	}
}

func expectProblem(t TB, r *resp, want int) {
	t.Helper()
	expectStatus(t, r, want)
	ct := r.header.Get("Content-Type")
	if !strings.HasPrefix(ct, "application/problem+json") {
		t.Fatalf("Content-Type = %q; want application/problem+json", ct)
	}
	if r.obj == nil {
		t.Fatalf("problem body is not JSON: %s", truncate(r.body))
	}
	for _, k := range []string{"type", "title", "status"} {
		if _, ok := r.obj[k]; !ok {
			t.Fatalf("problem missing required field %q: %v", k, r.obj)
		}
	}
	if got, _ := reqInt(r.obj, "status"); got != int64(want) {
		t.Fatalf("problem.status = %d; want %d", got, want)
	}
	for k := range r.obj {
		switch k {
		case "type", "title", "status", "detail", "instance", "code":
		default:
			t.Fatalf("problem has unexpected field %q (additionalProperties: false)", k)
		}
	}
}

func expectJSON(t TB, r *resp, want int) {
	t.Helper()
	expectStatus(t, r, want)
	ct := r.header.Get("Content-Type")
	if !strings.HasPrefix(ct, "application/json") || strings.HasPrefix(ct, "application/problem+json") {
		t.Fatalf("Content-Type = %q; want application/json", ct)
	}
	if r.obj == nil {
		t.Fatalf("response is not a JSON object: %s", truncate(r.body))
	}
}

func expectProblemCode(t TB, r *resp, want int, code string) {
	t.Helper()
	expectProblem(t, r, want)
	got, _ := reqString(r.obj, "code")
	if got != code {
		t.Fatalf("problem.code = %q; want %q", got, code)
	}
}

func truncate(b []byte) string {
	const max = 400
	if len(b) > max {
		return string(b[:max]) + "…"
	}
	return string(b)
}

// ---- entity validators (mirror api/openapi/node-v1.yaml schemas) ----

var (
	reULIDTail   = regexp.MustCompile(`^[0-7][0-9A-HJKMNP-TV-Z]{25}$`)
	reRFC3339UTC = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?Z$`)
)

func checkULID(t TB, obj map[string]any, key, prefix string) {
	t.Helper()
	id, ok := reqString(obj, key)
	if !ok || !strings.HasPrefix(id, prefix+"_") || !reULIDTail.MatchString(strings.TrimPrefix(id, prefix+"_")) {
		t.Fatalf("%s = %q; want %s_<ulid>", key, id, prefix)
	}
}

func checkEntityBase(t TB, obj map[string]any, allowed ...string) {
	t.Helper()
	if v, ok := obj["schema_version"]; !ok || v != "1.0" {
		t.Fatalf("schema_version = %v; want \"1.0\"", v)
	}
	if rev, ok := reqInt(obj, "revision"); !ok || rev < 1 {
		t.Fatalf("revision = %v; want integer >= 1", obj["revision"])
	}
	for _, k := range []string{"created_at", "updated_at"} {
		ts, ok := reqString(obj, k)
		if !ok || !reRFC3339UTC.MatchString(ts) {
			t.Fatalf("%s = %q; want RFC3339 UTC", k, ts)
		}
	}
	for k := range obj {
		found := false
		for _, a := range allowed {
			if k == a {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("entity has unexpected field %q (additionalProperties: false)", k)
		}
	}
}

func validateRegistration(t TB, obj map[string]any) {
	t.Helper()
	checkEntityBase(t, obj, "id", "schema_version", "revision", "created_at", "updated_at", "status", "resources", "capabilities", "system_id")
	checkULID(t, obj, "id", "reg")
	status, _ := reqString(obj, "status")
	switch status {
	case "pending", "approved", "rejected":
	default:
		t.Fatalf("status = %q; want pending|approved|rejected", status)
	}
	res, ok := obj["resources"].(map[string]any)
	if !ok {
		t.Fatalf("resources missing or not an object")
	}
	for _, k := range []string{"cpu_millis", "memory_bytes"} {
		if v, ok := reqInt(res, k); !ok || v < 1 {
			t.Fatalf("resources.%s = %v; want integer >= 1", k, res[k])
		}
	}
	if caps, ok := obj["capabilities"].([]any); !ok {
		t.Fatalf("capabilities missing or not an array")
	} else {
		for _, c := range caps {
			if s, ok := c.(string); !ok || s == "" {
				t.Fatalf("capability %v is not a non-empty string", c)
			}
		}
	}
}

func validateAttempt(t TB, obj map[string]any) {
	t.Helper()
	checkEntityBase(t, obj, "id", "schema_version", "revision", "created_at", "updated_at", "job_id", "system_id", "fence_token", "lease_expires_at_ms", "handoff_mode", "isolation_class", "estimated_units", "state", "measured_usage")
	checkULID(t, obj, "id", "att")
	checkULID(t, obj, "job_id", "job")
	checkULID(t, obj, "system_id", "sys")
	if v, ok := reqInt(obj, "fence_token"); !ok || v < 1 {
		t.Fatalf("fence_token = %v; want integer >= 1", obj["fence_token"])
	}
	if v, ok := reqInt(obj, "lease_expires_at_ms"); !ok || v < 1 {
		t.Fatalf("lease_expires_at_ms = %v; want integer >= 1", obj["lease_expires_at_ms"])
	}
	hm, _ := reqString(obj, "handoff_mode")
	switch hm {
	case "jit_ephemeral", "external-ci", "http-burst", "cd":
	default:
		t.Fatalf("handoff_mode = %q; want jit_ephemeral|external-ci|http-burst|cd", hm)
	}
	if v, ok := reqString(obj, "isolation_class"); !ok || v == "" {
		t.Fatalf("isolation_class missing")
	}
	if v, ok := reqInt(obj, "estimated_units"); !ok || v < 1 {
		t.Fatalf("estimated_units = %v; want integer >= 1", obj["estimated_units"])
	}
	state, _ := reqString(obj, "state")
	switch state {
	case "offered", "claimed", "running", "reconciling", "succeeded", "failed", "cancelled":
	default:
		t.Fatalf("state = %q; want offered|claimed|running|reconciling|succeeded|failed|cancelled", state)
	}
}

func validateTicket(t TB, obj map[string]any) {
	t.Helper()
	// Ticket is a credential payload, not a versioned entity: it carries only
	// {ticket, expires_at} and no schema_version/revision/timestamps.
	for k := range obj {
		switch k {
		case "ticket", "expires_at":
		default:
			t.Fatalf("Ticket has unexpected field %q (additionalProperties: false)", k)
		}
	}
	if v, ok := reqString(obj, "ticket"); !ok || v == "" {
		t.Fatalf("ticket missing")
	}
	if ts, ok := reqString(obj, "expires_at"); !ok || !reRFC3339UTC.MatchString(ts) {
		t.Fatalf("expires_at = %q; want RFC3339", ts)
	}
}

// validateNodeFrame checks a decoded WS NodeFrame object.
func validateNodeFrame(t TB, obj map[string]any) {
	t.Helper()
	for k := range obj {
		switch k {
		case "type", "sequence", "payload":
		default:
			t.Fatalf("NodeFrame has unexpected field %q", k)
		}
	}
	typ, _ := reqString(obj, "type")
	switch typ {
	case "heartbeat", "offer", "ack", "log", "completion":
	default:
		t.Fatalf("NodeFrame.type = %q; want heartbeat|offer|ack|log|completion", typ)
	}
	if seq, ok := reqInt(obj, "sequence"); !ok || seq < 0 {
		t.Fatalf("NodeFrame.sequence = %v; want integer >= 0", obj["sequence"])
	}
	if _, ok := obj["payload"].(map[string]any); !ok {
		t.Fatalf("NodeFrame.payload missing or not an object")
	}
}
