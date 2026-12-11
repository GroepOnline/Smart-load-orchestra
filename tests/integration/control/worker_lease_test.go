//go:build integration

package control

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"testing"

	controlhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/control"
)

// TestWorkerLeaseControlPlaneConcurrentAcquireEndToEnd proves the singleton
// projector lock against the real HTTP control plane and real Valkey Lua path:
// one acquisition wins, concurrent holders fail closed, explicit release removes
// the current-state projection while Redis retains the next fence, and scope
// separation is enforced.
func TestWorkerLeaseControlPlaneConcurrentAcquireEndToEnd(t *testing.T) {
	valkeyAddr := startValkey(t)
	jwks, key, _ := startJWKS(t)
	base := startControl(t, valkeyAddr, jwks.URL, jwks.URL+"/jwks.json", "")
	reader := controlToken(t, key, jwks.URL, "control:read")
	worker := controlToken(t, key, jwks.URL, "control:read control:lease:worker")
	keyName := "worker:smart-ci-evidence:projection"
	acquireURL := base + "/v1/control/exclusive-leases/acquire"
	acquireBody := func(holder string) string {
		return fmt.Sprintf(`{"key":%q,"holder_id":%q,"ttl_ms":30000}`, keyName, holder)
	}

	status, deniedBody, _ := request(t, http.MethodPost, acquireURL, reader, acquireBody("read-only"), nil)
	if status != http.StatusForbidden {
		t.Fatalf("read-only acquire status=%d body=%s, want 403", status, deniedBody)
	}

	status, body, headers := request(t, http.MethodPost, acquireURL, worker, acquireBody("winner"), nil)
	if status != http.StatusCreated {
		t.Fatalf("initial acquire status=%d body=%s", status, body)
	}
	var first controlhttp.ExclusiveLease
	if err := json.Unmarshal(body, &first); err != nil {
		t.Fatalf("decode first lease: %v", err)
	}
	if first.FenceToken != 1 || first.HolderId != "winner" || headers.Get("ETag") != `"rev-1"` {
		t.Fatalf("first lease=%+v etag=%q", first, headers.Get("ETag"))
	}

	const contenders = 8
	results := make(chan int, contenders)
	var wg sync.WaitGroup
	for i := 0; i < contenders; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			status, _, _ := request(t, http.MethodPost, acquireURL, worker, acquireBody(fmt.Sprintf("contender-%d", i)), nil)
			results <- status
		}(i)
	}
	wg.Wait()
	close(results)
	conflicts := 0
	for status := range results {
		if status == http.StatusConflict {
			conflicts++
			continue
		}
		t.Fatalf("concurrent acquire status=%d, want 409", status)
	}
	if conflicts != contenders {
		t.Fatalf("conflicts=%d contenders=%d", conflicts, contenders)
	}

	renewHeaders := http.Header{"If-Match": []string{`"rev-1"`}}
	status, body, renewHeadersOut := request(t, http.MethodPost, base+"/v1/control/exclusive-leases/"+first.Id+"/renew", worker, `{"ttl_ms":60000}`, renewHeaders)
	if status != http.StatusOK {
		t.Fatalf("renew status=%d body=%s", status, body)
	}
	var renewed controlhttp.ExclusiveLease
	if err := json.Unmarshal(body, &renewed); err != nil {
		t.Fatalf("decode renewed lease: %v", err)
	}
	if renewed.Id != first.Id || renewed.FenceToken != 1 || renewed.HolderId != "winner" || renewHeadersOut.Get("ETag") != `"rev-2"` {
		t.Fatalf("renewed lease=%+v etag=%q", renewed, renewHeadersOut.Get("ETag"))
	}
	status, body, _ = request(t, http.MethodPost, base+"/v1/control/exclusive-leases/"+first.Id+"/renew", worker, `{"ttl_ms":60000}`, renewHeaders)
	if status != http.StatusPreconditionFailed {
		t.Fatalf("stale renew status=%d body=%s, want 412", status, body)
	}

	releaseHeaders := http.Header{"If-Match": []string{`"rev-2"`}}
	status, body, _ = request(t, http.MethodPost, base+"/v1/control/exclusive-leases/"+first.Id+"/release", worker, "", releaseHeaders)
	if status != http.StatusNoContent || len(body) != 0 {
		t.Fatalf("release status=%d body=%s", status, body)
	}
	status, body, _ = request(t, http.MethodGet, base+"/v1/control/exclusive-leases/"+first.Id, worker, "", nil)
	if status != http.StatusNotFound {
		t.Fatalf("released lease read status=%d body=%s, want 404", status, body)
	}

	status, body, headers = request(t, http.MethodPost, acquireURL, worker, acquireBody("next-winner"), nil)
	if status != http.StatusCreated {
		t.Fatalf("post-release acquire status=%d body=%s", status, body)
	}
	var second controlhttp.ExclusiveLease
	if err := json.Unmarshal(body, &second); err != nil {
		t.Fatalf("decode second lease: %v", err)
	}
	if second.FenceToken != 2 || second.HolderId != "next-winner" {
		t.Fatalf("second lease=%+v, want fence 2", second)
	}
	releaseHeaders.Set("If-Match", headers.Get("ETag"))
	status, body, _ = request(t, http.MethodPost, base+"/v1/control/exclusive-leases/"+second.Id+"/release", worker, "", releaseHeaders)
	if status != http.StatusNoContent {
		t.Fatalf("second release status=%d body=%s", status, body)
	}
}
