//go:build integration

package control

import (
	"bytes"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	controlhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/control"
)

// requirePool decodes a generated Pool response or fails with the raw status
// and body for diagnosis.
func requirePool(t *testing.T, status int, body []byte) controlhttp.Pool {
	t.Helper()
	if status != http.StatusCreated && status != http.StatusOK {
		t.Fatalf("status = %d, want 200/201; body: %s", status, body)
	}
	var pool controlhttp.Pool
	if err := json.Unmarshal(body, &pool); err != nil {
		t.Fatalf("decode pool: %v; body: %s", err, body)
	}
	return pool
}

// TestControlProcessPoolIdempotency proves the write contract of POST
// /v1/control/pools against the real server and a real Valkey: idempotency-key
// requirement, dry-run isolation, replay byte-equality, mismatch rejection and
// the conditional-update boundary. Conditional create-only semantics and 409
// under concurrency are deliberately not claimed in this slice.
func TestControlProcessPoolIdempotency(t *testing.T) {
	valkeyAddr := startValkey(t)
	jwks, key, _ := startJWKS(t)
	base := startControl(t, valkeyAddr, jwks.URL, jwks.URL+"/jwks.json", "")
	token := controlToken(t, key, jwks.URL, "control:read control:write")

	const payload = `{"name":"a25-pool","tiers":[{"tier":1,"placement":"spread"}]}`
	poolsURL := base + "/v1/control/pools"

	post := func(url, keyHeader string, extra http.Header) (int, []byte, http.Header) {
		t.Helper()
		headers := extra
		if headers == nil {
			headers = http.Header{}
		}
		if keyHeader != "" {
			headers.Set("Idempotency-Key", keyHeader)
		}
		return request(t, http.MethodPost, url, token, payload, headers)
	}

	t.Run("missing idempotency key rejected", func(t *testing.T) {
		status, _, _ := post(poolsURL, "", nil)
		if status != http.StatusBadRequest {
			t.Fatalf("POST without Idempotency-Key status = %d, want 400", status)
		}
	})

	t.Run("dry run validates without persistence", func(t *testing.T) {
		status, body, _ := post(poolsURL+"?dry_run=true", "a25-dry-run", nil)
		dry := requirePool(t, status, body)
		getStatus, _, _ := request(t, http.MethodGet, poolsURL+"/"+dry.Id, token, "", nil)
		if getStatus != http.StatusNotFound {
			t.Fatalf("GET dry-run pool status = %d, want 404", getStatus)
		}
		listStatus, listBody, _ := request(t, http.MethodGet, poolsURL, token, "", nil)
		if listStatus != http.StatusOK {
			t.Fatalf("list status = %d, want 200", listStatus)
		}
		var list struct {
			Items []controlhttp.Pool `json:"items"`
		}
		if err := json.Unmarshal(listBody, &list); err != nil {
			t.Fatalf("decode list: %v", err)
		}
		if len(list.Items) != 0 {
			t.Fatalf("dry run persisted %d items, want 0", len(list.Items))
		}
	})

	var id string
	var createdBody []byte
	t.Run("create persists with revision one", func(t *testing.T) {
		status, body, headers := post(poolsURL, "a25-create-pool", nil)
		if status != http.StatusCreated {
			t.Fatalf("create status = %d, want 201", status)
		}
		created := requirePool(t, status, body)
		if created.Id == "" {
			t.Fatal("created pool has empty id")
		}
		if created.Name != "a25-pool" {
			t.Fatalf("name = %q, want a25-pool", created.Name)
		}
		if created.Revision != 1 {
			t.Fatalf("revision = %d, want 1", created.Revision)
		}
		if etag := headers.Get("ETag"); etag != `"rev-1"` {
			t.Fatalf("ETag = %q, want \"rev-1\"", etag)
		}
		id = created.Id
		createdBody = body
	})
	if id == "" {
		t.Fatal("create subtest did not produce a pool id")
	}

	t.Run("replay returns identical stored response", func(t *testing.T) {
		status, body, headers := post(poolsURL, "a25-create-pool", nil)
		if status != http.StatusCreated {
			t.Fatalf("replay status = %d, want 201", status)
		}
		replayed := requirePool(t, status, body)
		if replayed.Id != id {
			t.Fatalf("replay id = %q, want %q", replayed.Id, id)
		}
		if !bytes.Equal(body, createdBody) {
			t.Fatalf("replay body differs:\nfirst:  %s\nsecond: %s", createdBody, body)
		}
		if etag := headers.Get("ETag"); etag != `"rev-1"` {
			t.Fatalf("replay ETag = %q, want \"rev-1\"", etag)
		}
	})

	t.Run("same key with changed payload rejected", func(t *testing.T) {
		changed := strings.Replace(payload, "a25-pool", "a25-other", 1)
		headers := http.Header{}
		headers.Set("Idempotency-Key", "a25-create-pool")
		status, body, responseHeaders := request(t, http.MethodPost, poolsURL, token, changed, headers)
		if status != http.StatusUnprocessableEntity {
			t.Fatalf("mismatch status = %d, want 422; body: %s", status, body)
		}
		mediaType := ""
		if ct := responseHeaders.Get("Content-Type"); ct != "" {
			if idx := strings.Index(ct, ";"); idx >= 0 {
				mediaType = strings.TrimSpace(ct[:idx])
			} else {
				mediaType = ct
			}
		}
		if mediaType != "application/problem+json" {
			t.Fatalf("media type = %q, want application/problem+json", mediaType)
		}
		var problem controlhttp.Problem
		if err := json.Unmarshal(body, &problem); err != nil {
			t.Fatalf("decode problem: %v", err)
		}
		if problem.Status != 422 {
			t.Fatalf("problem status = %d, want 422", problem.Status)
		}
		if problem.Code == nil || *problem.Code != controlhttp.ProblemCodeERRIDEMPOTENCYMISMATCH {
			t.Fatalf("problem code = %v, want ERR_IDEMPOTENCY_MISMATCH", problem.Code)
		}
	})

	t.Run("exactly one pool stored", func(t *testing.T) {
		status, body, _ := request(t, http.MethodGet, poolsURL, token, "", nil)
		if status != http.StatusOK {
			t.Fatalf("list status = %d, want 200", status)
		}
		var list struct {
			Items []controlhttp.Pool `json:"items"`
		}
		if err := json.Unmarshal(body, &list); err != nil {
			t.Fatalf("decode list: %v", err)
		}
		if len(list.Items) != 1 {
			t.Fatalf("list has %d items, want exactly 1", len(list.Items))
		}
		if list.Items[0].Id != id || list.Items[0].Revision != 1 {
			t.Fatalf("list item id %q rev %d, want %q rev 1", list.Items[0].Id, list.Items[0].Revision, id)
		}
	})

	t.Run("read back with revision one etag", func(t *testing.T) {
		status, _, headers := request(t, http.MethodGet, poolsURL+"/"+id, token, "", nil)
		if status != http.StatusOK {
			t.Fatalf("GET pool status = %d, want 200", status)
		}
		if etag := headers.Get("ETag"); etag != `"rev-1"` {
			t.Fatalf("ETag = %q, want \"rev-1\"", etag)
		}
	})

	t.Run("conditional update boundary", func(t *testing.T) {
		status, body, responseHeaders := request(t, http.MethodPut, poolsURL+"/"+id, token, payload, nil)
		if status != http.StatusPreconditionRequired {
			t.Fatalf("PUT without If-Match status = %d, want 428", status)
		}
		if ct := responseHeaders.Get("Content-Type"); !strings.HasPrefix(ct, "application/problem+json") {
			t.Fatalf("missing If-Match content type = %q, want application/problem+json", ct)
		}
		var problem controlhttp.Problem
		if err := json.Unmarshal(body, &problem); err != nil {
			t.Fatalf("decode missing If-Match problem: %v", err)
		}
		if problem.Status != 428 {
			t.Fatalf("problem status = %d, want 428", problem.Status)
		}
		if problem.Code == nil || *problem.Code != controlhttp.ProblemCodeERRPRECONDITIONREQUIRED {
			t.Fatalf("problem code = %v, want ERR_PRECONDITION_REQUIRED", problem.Code)
		}
		stale := http.Header{}
		stale.Set("If-Match", `"rev-2"`)
		status, _, _ = request(t, http.MethodPut, poolsURL+"/"+id, token, payload, stale)
		if status != http.StatusPreconditionFailed {
			t.Fatalf("PUT with stale If-Match status = %d, want 412", status)
		}
		status, body, headers := request(t, http.MethodGet, poolsURL+"/"+id, token, "", nil)
		if status != http.StatusOK {
			t.Fatalf("GET after rejected updates status = %d, want 200", status)
		}
		pool := requirePool(t, status, body)
		if pool.Revision != 1 || pool.Name != "a25-pool" {
			t.Fatalf("pool drifted to rev %d name %q, want rev 1 a25-pool", pool.Revision, pool.Name)
		}
		if etag := headers.Get("ETag"); etag != `"rev-1"` {
			t.Fatalf("ETag after rejected updates = %q, want \"rev-1\"", etag)
		}
	})
}
