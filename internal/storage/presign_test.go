package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

func TestPresignerSTSSessionPolicyAndGuardIsolation(t *testing.T) {
	now := time.Date(2026, 12, 14, 15, 0, 0, 0, time.UTC)
	var lastPolicy string
	var lastRoleARN string
	var lastAuthHeader string

	stsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			t.Errorf("unexpected STS method %s", r.Method)
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if !strings.HasPrefix(r.Header.Get("User-Agent"), "chefgroep-exec-storage/") {
			t.Errorf("unexpected STS User-Agent: %q", r.Header.Get("User-Agent"))
		}
		lastAuthHeader = r.Header.Get("Authorization")
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			t.Fatal(err)
		}
		vals, err := url.ParseQuery(string(raw))
		if err != nil {
			t.Fatal(err)
		}
		if vals.Get("Action") != "AssumeRole" {
			t.Errorf("unexpected STS Action: %q", vals.Get("Action"))
		}
		lastRoleARN = vals.Get("RoleArn")
		lastPolicy = vals.Get("Policy")
		w.Header().Set("Content-Type", "text/xml")
		_, _ = io.WriteString(w, `<AssumeRoleResponse xmlns="https://sts.local/doc/2011-06-15/">
  <AssumeRoleResult>
    <Credentials>
      <AccessKeyId>ASIATEMPKEY123456</AccessKeyId>
      <SecretAccessKey>temp-secret-key</SecretAccessKey>
      <SessionToken>temp-session-token-xyz</SessionToken>
      <Expiration>`+now.Add(15*time.Minute).Format(time.RFC3339)+`</Expiration>
    </Credentials>
  </AssumeRoleResult>
</AssumeRoleResponse>`)
	}))
	defer stsSrv.Close()

	presigner, err := NewPresigner(PresignerConfig{
		Endpoint:    "https://s3.local:9000",
		Bucket:      "chef-artifacts",
		Region:      "eu-west-1",
		STSEndpoint: stsSrv.URL,
		STSRoleARN:  "arn:aws:iam::123456789012:role/chef-artifact-presigner",
		BaseCredentials: staticCredentialsProvider{creds: aws.Credentials{
			AccessKeyID:     "AKIABASE",
			SecretAccessKey: "base-secret",
		}},
		Namespaces:       NamespacePolicy{Trusted: "trusted", Untrusted: "untrusted"},
		PresignTTL:       5 * time.Minute,
		STSTimeout:       time.Second,
		MaxResponseBytes: 16384,
		UsePathStyle:     true,
		Version:          "test",
		Clock:            func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewPresigner: %v", err)
	}

	// PUT presign for untrusted tenant-a.
	putRes, err := presigner.Presign(context.Background(), ScopeUntrusted, "tenant-a", "att_01", "logs/build.tar.gz", http.MethodPut)
	if err != nil {
		t.Fatalf("Presign PUT: %v", err)
	}
	if putRes.Key != "untrusted/tenant-a/logs/build.tar.gz" {
		t.Fatalf("resolved key=%q", putRes.Key)
	}
	if !strings.Contains(putRes.URL, "X-Amz-Security-Token=temp-session-token-xyz") {
		t.Fatalf("presigned PUT URL missing STS session token: %s", putRes.URL)
	}
	if !strings.Contains(putRes.URL, "/chef-artifacts/untrusted/tenant-a/logs/build.tar.gz") {
		t.Fatalf("presigned PUT URL missing scoped object path: %s", putRes.URL)
	}
	if !strings.HasPrefix(lastAuthHeader, "AWS4-HMAC-SHA256 ") {
		t.Fatalf("STS request not SigV4 signed: %q", lastAuthHeader)
	}
	if lastRoleARN != "arn:aws:iam::123456789012:role/chef-artifact-presigner" {
		t.Fatalf("roleARN=%q", lastRoleARN)
	}
	var policyDoc struct {
		Version   string `json:"Version"`
		Statement []struct {
			Effect   string   `json:"Effect"`
			Action   []string `json:"Action"`
			Resource string   `json:"Resource"`
		} `json:"Statement"`
	}
	if err := json.Unmarshal([]byte(lastPolicy), &policyDoc); err != nil {
		t.Fatalf("decode session policy: %v", err)
	}
	if len(policyDoc.Statement) != 1 || policyDoc.Statement[0].Action[0] != "s3:PutObject" ||
		policyDoc.Statement[0].Resource != "arn:aws:s3:::chef-artifacts/untrusted/tenant-a/*" {
		t.Fatalf("unexpected session policy: %s", lastPolicy)
	}

	// GET presign for trusted tenant-b.
	getRes, err := presigner.Presign(context.Background(), ScopeTrusted, "tenant-b", "att_02", "dist/app.bin", http.MethodGet)
	if err != nil {
		t.Fatalf("Presign GET: %v", err)
	}
	if getRes.Key != "trusted/tenant-b/dist/app.bin" {
		t.Fatalf("GET key=%q", getRes.Key)
	}
	if !strings.Contains(lastPolicy, `"s3:GetObject"`) || !strings.Contains(lastPolicy, `"arn:aws:s3:::chef-artifacts/trusted/tenant-b/*"`) {
		t.Fatalf("unexpected GET session policy: %s", lastPolicy)
	}

	// Path traversal must fail closed before STS is called.
	if _, err := presigner.Presign(context.Background(), ScopeUntrusted, "tenant-a", "att_03", "../trusted/secret", http.MethodGet); !errors.Is(err, ErrInvalidPresignInput) {
		t.Fatalf("traversal err=%v, want ErrInvalidPresignInput", err)
	}
	// Unsupported method must fail closed.
	if _, err := presigner.Presign(context.Background(), ScopeUntrusted, "tenant-a", "att_03", "ok.txt", http.MethodDelete); !errors.Is(err, ErrInvalidPresignInput) {
		t.Fatalf("bad method err=%v, want ErrInvalidPresignInput", err)
	}
}

func TestScopeForTrustTierAndPresignerValidation(t *testing.T) {
	if s, err := ScopeForTrustTier("trusted"); err != nil || s != ScopeTrusted {
		t.Fatalf("trusted=%q err=%v", s, err)
	}
	if s, err := ScopeForTrustTier("untrusted"); err != nil || s != ScopeUntrusted {
		t.Fatalf("untrusted=%q err=%v", s, err)
	}
	if _, err := ScopeForTrustTier("unknown"); !errors.Is(err, ErrInvalidPresignInput) {
		t.Fatalf("unknown err=%v, want ErrInvalidPresignInput", err)
	}
	if _, err := NewPresigner(PresignerConfig{}); err == nil {
		t.Fatal("expected error for empty PresignerConfig")
	}
}

type stubSTSAssumer struct {
	fn func(ctx context.Context, input STSAssumeRoleInput) (aws.Credentials, error)
}

func (s stubSTSAssumer) AssumeRole(ctx context.Context, input STSAssumeRoleInput) (aws.Credentials, error) {
	return s.fn(ctx, input)
}

func newTestPresignerWithAssumer(tb testing.TB, assumer STSAssumer, presignTTL time.Duration, clock func() time.Time) *Presigner {
	tb.Helper()
	p, err := NewPresigner(PresignerConfig{
		Endpoint:         "https://s3.local:9000",
		Bucket:           "chef-artifacts",
		Region:           "eu-west-1",
		STSRoleARN:       "arn:aws:iam::123456789012:role/chef-artifact-presigner",
		Namespaces:       NamespacePolicy{Trusted: "trusted", Untrusted: "untrusted"},
		PresignTTL:       presignTTL,
		STSTimeout:       time.Second,
		MaxResponseBytes: 16384,
		UsePathStyle:     true,
		Version:          "test",
		Assumer:          assumer,
		Clock:            clock,
	})
	if err != nil {
		tb.Fatalf("NewPresigner: %v", err)
	}
	return p
}

func waitForInFlightWaiters(t *testing.T, p *Presigner, key stsCacheKey, want int64) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		p.cacheMu.RLock()
		call := p.inFlight[key]
		p.cacheMu.RUnlock()
		if call != nil && call.waiters.Load() >= want {
			return
		}
		time.Sleep(time.Millisecond)
	}
	p.cacheMu.RLock()
	call := p.inFlight[key]
	p.cacheMu.RUnlock()
	var got int64
	if call != nil {
		got = call.waiters.Load()
	}
	t.Fatalf("timed out waiting for %d in-flight waiters for %+v (got %d)", want, key, got)
}

func TestPresignerCacheReuseAcrossPathsAndAttempts(t *testing.T) {
	now := time.Date(2026, 12, 14, 15, 0, 0, 0, time.UTC)
	var calls atomic.Int64
	var gotSessionName string
	assumer := stubSTSAssumer{fn: func(_ context.Context, input STSAssumeRoleInput) (aws.Credentials, error) {
		n := calls.Add(1)
		gotSessionName = input.RoleSessionName
		return aws.Credentials{
			AccessKeyID:     fmt.Sprintf("ASIAKEY%d", n),
			SecretAccessKey: "temp-secret",
			SessionToken:    fmt.Sprintf("tok-%d", n),
			CanExpire:       true,
			Expires:         now.Add(15 * time.Minute),
		}, nil
	}}

	p := newTestPresignerWithAssumer(t, assumer, 5*time.Minute, func() time.Time { return now })

	first, err := p.Presign(context.Background(), ScopeUntrusted, "tenant-a", "att_01", "logs/build.tar.gz", http.MethodPut)
	if err != nil {
		t.Fatalf("first Presign: %v", err)
	}
	second, err := p.Presign(context.Background(), ScopeUntrusted, "tenant-a", "att_02", "dist/out.bin", http.MethodPut)
	if err != nil {
		t.Fatalf("second Presign: %v", err)
	}

	if got := calls.Load(); got != 1 {
		t.Fatalf("AssumeRole calls=%d, want 1", got)
	}
	if strings.Contains(gotSessionName, "att_01") || gotSessionName != "chef-untrusted-put-tenant-a" {
		t.Fatalf("RoleSessionName=%q, want tenant/scope-level chef-untrusted-put-tenant-a", gotSessionName)
	}
	if !strings.Contains(first.URL, "X-Amz-Security-Token=tok-1") || !strings.Contains(second.URL, "X-Amz-Security-Token=tok-1") {
		t.Fatalf("expected reused session token tok-1: first=%s second=%s", first.URL, second.URL)
	}
	if first.Key != "untrusted/tenant-a/logs/build.tar.gz" || second.Key != "untrusted/tenant-a/dist/out.bin" {
		t.Fatalf("unexpected keys: first=%q second=%q", first.Key, second.Key)
	}
}

func TestPresignerCacheIsolationByScopeTenantAction(t *testing.T) {
	now := time.Date(2026, 12, 14, 15, 0, 0, 0, time.UTC)
	var calls atomic.Int64
	assumer := stubSTSAssumer{fn: func(_ context.Context, input STSAssumeRoleInput) (aws.Credentials, error) {
		n := calls.Add(1)
		return aws.Credentials{
			AccessKeyID:     fmt.Sprintf("ASIAKEY%d", n),
			SecretAccessKey: "temp-secret",
			SessionToken:    fmt.Sprintf("tok-%d", n),
			CanExpire:       true,
			Expires:         now.Add(15 * time.Minute),
		}, nil
	}}

	p := newTestPresignerWithAssumer(t, assumer, 5*time.Minute, func() time.Time { return now })

	cases := []struct {
		scope  Scope
		tenant string
		method string
	}{
		{ScopeUntrusted, "tenant-a", http.MethodPut},
		{ScopeUntrusted, "tenant-a", http.MethodGet},
		{ScopeTrusted, "tenant-a", http.MethodPut},
		{ScopeUntrusted, "tenant-b", http.MethodPut},
	}

	tokens := make(map[string]struct{}, len(cases))
	for i, tc := range cases {
		res, err := p.Presign(context.Background(), tc.scope, tc.tenant, fmt.Sprintf("att_%d", i), "artifact.bin", tc.method)
		if err != nil {
			t.Fatalf("Presign[%d] (%s, %s, %s): %v", i, tc.scope, tc.tenant, tc.method, err)
		}
		parsed, err := url.Parse(res.URL)
		if err != nil {
			t.Fatalf("parse URL: %v", err)
		}
		tok := parsed.Query().Get("X-Amz-Security-Token")
		if tok == "" {
			t.Fatalf("missing session token in %s", res.URL)
		}
		if _, dup := tokens[tok]; dup {
			t.Fatalf("expected isolated session token for (%s, %s, %s), got duplicate %q", tc.scope, tc.tenant, tc.method, tok)
		}
		tokens[tok] = struct{}{}
	}
	if got := calls.Load(); got != int64(len(cases)) {
		t.Fatalf("AssumeRole calls=%d, want %d", got, len(cases))
	}
}

func TestPresignerCacheRefreshBeforeExpiryAndPrune(t *testing.T) {
	var mu sync.Mutex
	now := time.Date(2026, 12, 14, 15, 0, 0, 0, time.UTC)
	clock := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		mu.Lock()
		defer mu.Unlock()
		now = now.Add(d)
	}

	var calls atomic.Int64
	assumer := stubSTSAssumer{fn: func(_ context.Context, _ STSAssumeRoleInput) (aws.Credentials, error) {
		n := calls.Add(1)
		return aws.Credentials{
			AccessKeyID:     fmt.Sprintf("ASIAKEY%d", n),
			SecretAccessKey: "temp-secret",
			SessionToken:    fmt.Sprintf("tok-%d", n),
			CanExpire:       true,
			Expires:         clock().Add(15 * time.Minute),
		}, nil
	}}

	p := newTestPresignerWithAssumer(t, assumer, 5*time.Minute, clock)

	// Populate tenant-a and tenant-b at t=0.
	if _, err := p.Presign(context.Background(), ScopeUntrusted, "tenant-a", "att_01", "a.bin", http.MethodPut); err != nil {
		t.Fatalf("tenant-a initial Presign: %v", err)
	}
	if _, err := p.Presign(context.Background(), ScopeUntrusted, "tenant-b", "att_02", "b.bin", http.MethodPut); err != nil {
		t.Fatalf("tenant-b initial Presign: %v", err)
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("initial AssumeRole calls=%d, want 2", got)
	}

	// At t=9m29s (1s before refresh threshold = 15m - 5m - 30s = 9m30s), still cached.
	advance(9*time.Minute + 29*time.Second)
	res, err := p.Presign(context.Background(), ScopeUntrusted, "tenant-a", "att_03", "a2.bin", http.MethodPut)
	if err != nil {
		t.Fatalf("Presign before refresh threshold: %v", err)
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("AssumeRole calls before threshold=%d, want 2", got)
	}
	if !strings.Contains(res.URL, "X-Amz-Security-Token=tok-1") {
		t.Fatalf("expected cached tok-1, got %s", res.URL)
	}

	// At t=9m30s, remaining lifetime equals presignTTL + margin (5m30s), triggering refresh and pruning tenant-b.
	advance(1 * time.Second)
	refreshed, err := p.Presign(context.Background(), ScopeUntrusted, "tenant-a", "att_04", "a3.bin", http.MethodPut)
	if err != nil {
		t.Fatalf("Presign at refresh threshold: %v", err)
	}
	if got := calls.Load(); got != 3 {
		t.Fatalf("AssumeRole calls after refresh=%d, want 3", got)
	}
	if !strings.Contains(refreshed.URL, "X-Amz-Security-Token=tok-3") {
		t.Fatalf("expected refreshed tok-3, got %s", refreshed.URL)
	}

	p.cacheMu.RLock()
	cacheLen := len(p.sessions)
	_, hasTenantB := p.sessions[stsCacheKey{scope: ScopeUntrusted, tenant: "tenant-b", action: "s3:PutObject"}]
	p.cacheMu.RUnlock()
	if cacheLen != 1 || hasTenantB {
		t.Fatalf("expected expired tenant-b pruned, cacheLen=%d hasTenantB=%v", cacheLen, hasTenantB)
	}
}

func TestPresignerCacheSingleFlightCoalescing(t *testing.T) {
	now := time.Date(2026, 12, 14, 15, 0, 0, 0, time.UTC)
	var calls atomic.Int64
	started := make(chan struct{})
	release := make(chan struct{})

	assumer := stubSTSAssumer{fn: func(_ context.Context, _ STSAssumeRoleInput) (aws.Credentials, error) {
		if calls.Add(1) == 1 {
			close(started)
		}
		<-release
		return aws.Credentials{
			AccessKeyID:     "ASIACOALESCED",
			SecretAccessKey: "temp-secret",
			SessionToken:    "tok-coalesced",
			CanExpire:       true,
			Expires:         now.Add(15 * time.Minute),
		}, nil
	}}

	p := newTestPresignerWithAssumer(t, assumer, 5*time.Minute, func() time.Time { return now })

	const workers = 16
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := range workers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			res, err := p.Presign(context.Background(), ScopeUntrusted, "tenant-burst", fmt.Sprintf("att_%d", idx), fmt.Sprintf("out/%d.bin", idx), http.MethodPut)
			if err != nil {
				errs <- err
				return
			}
			if !strings.Contains(res.URL, "X-Amz-Security-Token=tok-coalesced") {
				errs <- fmt.Errorf("worker %d missing coalesced token: %s", idx, res.URL)
			}
		}(i)
	}

	<-started
	// Deterministically wait until all 15 non-leader workers have joined inFlight before releasing.
	waitForInFlightWaiters(t, p, stsCacheKey{scope: ScopeUntrusted, tenant: "tenant-burst", action: "s3:PutObject"}, workers-1)
	close(release)
	wg.Wait()
	close(errs)

	for err := range errs {
		t.Fatal(err)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("AssumeRole calls under burst=%d, want 1", got)
	}
}

func TestPresignerCacheWaiterContextCancellation(t *testing.T) {
	now := time.Date(2026, 12, 14, 15, 0, 0, 0, time.UTC)
	var calls atomic.Int64
	started := make(chan struct{})
	release := make(chan struct{})

	assumer := stubSTSAssumer{fn: func(ctx context.Context, _ STSAssumeRoleInput) (aws.Credentials, error) {
		calls.Add(1)
		close(started)
		select {
		case <-release:
			return aws.Credentials{
				AccessKeyID:     "ASIALEADER",
				SecretAccessKey: "temp-secret",
				SessionToken:    "tok-leader",
				CanExpire:       true,
				Expires:         now.Add(15 * time.Minute),
			}, nil
		case <-ctx.Done():
			return aws.Credentials{}, ctx.Err()
		}
	}}

	p := newTestPresignerWithAssumer(t, assumer, 5*time.Minute, func() time.Time { return now })

	leaderDone := make(chan error, 1)
	go func() {
		res, err := p.Presign(context.Background(), ScopeUntrusted, "tenant-wait", "att_leader", "leader.bin", http.MethodPut)
		if err == nil && !strings.Contains(res.URL, "X-Amz-Security-Token=tok-leader") {
			err = fmt.Errorf("unexpected leader URL: %s", res.URL)
		}
		leaderDone <- err
	}()

	<-started

	waiterCtx, cancelWaiter := context.WithCancel(context.Background())
	waiterDone := make(chan error, 1)
	go func() {
		_, err := p.Presign(waiterCtx, ScopeUntrusted, "tenant-wait", "att_cancel", "cancel.bin", http.MethodPut)
		waiterDone <- err
	}()

	otherWaiterDone := make(chan error, 1)
	go func() {
		res, err := p.Presign(context.Background(), ScopeUntrusted, "tenant-wait", "att_other", "other.bin", http.MethodPut)
		if err == nil && !strings.Contains(res.URL, "X-Amz-Security-Token=tok-leader") {
			err = fmt.Errorf("unexpected other waiter URL: %s", res.URL)
		}
		otherWaiterDone <- err
	}()

	// Deterministically wait until both concurrent waiters have joined the leader's in-flight call.
	waitForInFlightWaiters(t, p, stsCacheKey{scope: ScopeUntrusted, tenant: "tenant-wait", action: "s3:PutObject"}, 2)

	cancelWaiter()
	if err := <-waiterDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled waiter err=%v, want context.Canceled", err)
	}

	close(release)
	if err := <-leaderDone; err != nil {
		t.Fatalf("leader err=%v", err)
	}
	if err := <-otherWaiterDone; err != nil {
		t.Fatalf("other waiter err=%v", err)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("AssumeRole calls=%d, want 1", got)
	}
}

func TestPresignerCacheLeaderContextCancellation(t *testing.T) {
	now := time.Date(2026, 12, 14, 15, 0, 0, 0, time.UTC)
	var calls atomic.Int64
	started := make(chan struct{})
	release := make(chan struct{})
	var hadDeadline atomic.Bool

	assumer := stubSTSAssumer{fn: func(ctx context.Context, _ STSAssumeRoleInput) (aws.Credentials, error) {
		calls.Add(1)
		if _, ok := ctx.Deadline(); ok {
			hadDeadline.Store(true)
		}
		close(started)
		select {
		case <-release:
			return aws.Credentials{
				AccessKeyID:     "ASIALEADERDETACH",
				SecretAccessKey: "temp-secret",
				SessionToken:    "tok-detached",
				CanExpire:       true,
				Expires:         now.Add(15 * time.Minute),
			}, nil
		case <-ctx.Done():
			return aws.Credentials{}, ctx.Err()
		}
	}}

	p := newTestPresignerWithAssumer(t, assumer, 5*time.Minute, func() time.Time { return now })

	leaderCtx, cancelLeader := context.WithCancel(context.Background())
	leaderDone := make(chan error, 1)
	go func() {
		_, err := p.Presign(leaderCtx, ScopeUntrusted, "tenant-detach", "att_leader", "leader.bin", http.MethodPut)
		leaderDone <- err
	}()

	<-started

	waiterDone := make(chan error, 1)
	go func() {
		res, err := p.Presign(context.Background(), ScopeUntrusted, "tenant-detach", "att_waiter", "waiter.bin", http.MethodPut)
		if err == nil && !strings.Contains(res.URL, "X-Amz-Security-Token=tok-detached") {
			err = fmt.Errorf("unexpected waiter URL: %s", res.URL)
		}
		waiterDone <- err
	}()

	waitForInFlightWaiters(t, p, stsCacheKey{scope: ScopeUntrusted, tenant: "tenant-detach", action: "s3:PutObject"}, 1)

	cancelLeader()
	if err := <-leaderDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled leader err=%v, want context.Canceled", err)
	}

	close(release)
	if err := <-waiterDone; err != nil {
		t.Fatalf("waiter should succeed after leader cancellation, got err=%v", err)
	}
	if !hadDeadline.Load() {
		t.Fatal("expected detached AssumeRole context to carry a bounded deadline")
	}

	// Subsequent caller should hit the cached session stored by the detached call.
	cached, err := p.Presign(context.Background(), ScopeUntrusted, "tenant-detach", "att_next", "next.bin", http.MethodPut)
	if err != nil {
		t.Fatalf("follow-up Presign err=%v", err)
	}
	if !strings.Contains(cached.URL, "X-Amz-Security-Token=tok-detached") {
		t.Fatalf("expected cached tok-detached, got %s", cached.URL)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("AssumeRole calls=%d, want 1", got)
	}
}

func TestPresignerCacheReuseForLongPresignTTLs(t *testing.T) {
	cases := []struct {
		name           string
		ttl            time.Duration
		wantDuration   int32
		reuseAdvance   time.Duration
		refreshAdvance time.Duration
	}{
		{
			name:           "14m30s",
			ttl:            14*time.Minute + 30*time.Second,
			wantDuration:   1770,
			reuseAdvance:   14*time.Minute + 29*time.Second,
			refreshAdvance: time.Second,
		},
		{
			name:           "15m",
			ttl:            15 * time.Minute,
			wantDuration:   1830,
			reuseAdvance:   14*time.Minute + 59*time.Second,
			refreshAdvance: time.Second,
		},
		{
			name:           "30m",
			ttl:            30 * time.Minute,
			wantDuration:   3600,
			reuseAdvance:   29*time.Minute + 29*time.Second,
			refreshAdvance: time.Second,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			now := time.Date(2026, 12, 14, 15, 0, 0, 0, time.UTC)
			clock := func() time.Time {
				mu.Lock()
				defer mu.Unlock()
				return now
			}
			advance := func(d time.Duration) {
				mu.Lock()
				defer mu.Unlock()
				now = now.Add(d)
			}

			var calls atomic.Int64
			var gotDuration atomic.Int32
			assumer := stubSTSAssumer{fn: func(_ context.Context, input STSAssumeRoleInput) (aws.Credentials, error) {
				n := calls.Add(1)
				gotDuration.Store(input.DurationSeconds)
				return aws.Credentials{
					AccessKeyID:     fmt.Sprintf("ASIALONG%d", n),
					SecretAccessKey: "temp-secret",
					SessionToken:    fmt.Sprintf("tok-long-%d", n),
					CanExpire:       true,
					Expires:         clock().Add(time.Duration(input.DurationSeconds) * time.Second),
				}, nil
			}}

			p := newTestPresignerWithAssumer(t, assumer, tc.ttl, clock)

			first, err := p.Presign(context.Background(), ScopeUntrusted, "tenant-long", "att_01", "a.bin", http.MethodPut)
			if err != nil {
				t.Fatalf("first Presign: %v", err)
			}
			if got := gotDuration.Load(); got != tc.wantDuration {
				t.Fatalf("DurationSeconds=%d, want %d", got, tc.wantDuration)
			}

			advance(tc.reuseAdvance)
			second, err := p.Presign(context.Background(), ScopeUntrusted, "tenant-long", "att_02", "b.bin", http.MethodPut)
			if err != nil {
				t.Fatalf("second Presign: %v", err)
			}
			if got := calls.Load(); got != 1 {
				t.Fatalf("AssumeRole calls before refresh=%d, want 1", got)
			}
			if !strings.Contains(first.URL, "X-Amz-Security-Token=tok-long-1") || !strings.Contains(second.URL, "X-Amz-Security-Token=tok-long-1") {
				t.Fatalf("expected reused tok-long-1: first=%s second=%s", first.URL, second.URL)
			}

			advance(tc.refreshAdvance)
			third, err := p.Presign(context.Background(), ScopeUntrusted, "tenant-long", "att_03", "c.bin", http.MethodPut)
			if err != nil {
				t.Fatalf("third Presign: %v", err)
			}
			if got := calls.Load(); got != 2 {
				t.Fatalf("AssumeRole calls after refresh=%d, want 2", got)
			}
			if !strings.Contains(third.URL, "X-Amz-Security-Token=tok-long-2") {
				t.Fatalf("expected refreshed tok-long-2, got %s", third.URL)
			}
		})
	}
}

func TestPresignerCacheUncachedErrors(t *testing.T) {
	now := time.Date(2026, 12, 14, 15, 0, 0, 0, time.UTC)
	var calls atomic.Int64
	errBoom := errors.New("sts unavailable")

	assumer := stubSTSAssumer{fn: func(_ context.Context, _ STSAssumeRoleInput) (aws.Credentials, error) {
		if calls.Add(1) == 1 {
			return aws.Credentials{}, errBoom
		}
		return aws.Credentials{
			AccessKeyID:     "ASIARETRY",
			SecretAccessKey: "temp-secret",
			SessionToken:    "tok-retry",
			CanExpire:       true,
			Expires:         now.Add(15 * time.Minute),
		}, nil
	}}

	p := newTestPresignerWithAssumer(t, assumer, 5*time.Minute, func() time.Time { return now })

	if _, err := p.Presign(context.Background(), ScopeUntrusted, "tenant-err", "att_1", "a.bin", http.MethodPut); !errors.Is(err, errBoom) {
		t.Fatalf("first Presign err=%v, want %v", err, errBoom)
	}
	if _, err := p.Presign(context.Background(), ScopeUntrusted, "tenant-err", "att_2", "a.bin", http.MethodPut); err != nil {
		t.Fatalf("second Presign err=%v", err)
	}
	if _, err := p.Presign(context.Background(), ScopeUntrusted, "tenant-err", "att_3", "b.bin", http.MethodPut); err != nil {
		t.Fatalf("third Presign err=%v", err)
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("AssumeRole calls=%d, want 2", got)
	}
}

func TestPresignerCacheZeroExpiryNotCached(t *testing.T) {
	now := time.Date(2026, 12, 14, 15, 0, 0, 0, time.UTC)
	var calls atomic.Int64

	assumer := stubSTSAssumer{fn: func(_ context.Context, _ STSAssumeRoleInput) (aws.Credentials, error) {
		n := calls.Add(1)
		return aws.Credentials{
			AccessKeyID:     fmt.Sprintf("ASIAZERO%d", n),
			SecretAccessKey: "temp-secret",
			SessionToken:    fmt.Sprintf("tok-zero-%d", n),
		}, nil
	}}

	p := newTestPresignerWithAssumer(t, assumer, 5*time.Minute, func() time.Time { return now })

	res1, err := p.Presign(context.Background(), ScopeUntrusted, "tenant-zero", "att_1", "a.bin", http.MethodPut)
	if err != nil {
		t.Fatalf("first Presign: %v", err)
	}
	res2, err := p.Presign(context.Background(), ScopeUntrusted, "tenant-zero", "att_2", "b.bin", http.MethodPut)
	if err != nil {
		t.Fatalf("second Presign: %v", err)
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("AssumeRole calls=%d, want 2", got)
	}
	if !strings.Contains(res1.URL, "X-Amz-Security-Token=tok-zero-1") || !strings.Contains(res2.URL, "X-Amz-Security-Token=tok-zero-2") {
		t.Fatalf("expected distinct uncached tokens: res1=%s res2=%s", res1.URL, res2.URL)
	}
}

func TestPresignerCacheShortSTSLifetimeClampsAndRefreshes(t *testing.T) {
	now := time.Date(2026, 12, 14, 15, 0, 0, 0, time.UTC)
	shortExp := now.Add(5 * time.Minute)
	var calls atomic.Int64

	assumer := stubSTSAssumer{fn: func(_ context.Context, _ STSAssumeRoleInput) (aws.Credentials, error) {
		n := calls.Add(1)
		return aws.Credentials{
			AccessKeyID:     fmt.Sprintf("ASIASHORT%d", n),
			SecretAccessKey: "temp-secret",
			SessionToken:    fmt.Sprintf("tok-short-%d", n),
			CanExpire:       true,
			Expires:         shortExp,
		}, nil
	}}

	// PresignTTL (10m) exceeds returned STS lifetime (5m).
	p := newTestPresignerWithAssumer(t, assumer, 10*time.Minute, func() time.Time { return now })

	res1, err := p.Presign(context.Background(), ScopeUntrusted, "tenant-short", "att_1", "a.bin", http.MethodPut)
	if err != nil {
		t.Fatalf("first Presign: %v", err)
	}
	if !res1.ExpiresAt.Equal(shortExp) {
		t.Fatalf("ExpiresAt=%v, want clamped %v", res1.ExpiresAt, shortExp)
	}
	res2, err := p.Presign(context.Background(), ScopeUntrusted, "tenant-short", "att_2", "b.bin", http.MethodPut)
	if err != nil {
		t.Fatalf("second Presign: %v", err)
	}
	if !res2.ExpiresAt.Equal(shortExp) {
		t.Fatalf("second ExpiresAt=%v, want clamped %v", res2.ExpiresAt, shortExp)
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("AssumeRole calls=%d, want 2", got)
	}
}

type fixedTimeS3Presigner struct {
	signer *v4.Signer
	now    time.Time
}

func newFixedTimeS3Presigner(now time.Time) fixedTimeS3Presigner {
	return fixedTimeS3Presigner{
		signer: v4.NewSigner(func(so *v4.SignerOptions) {
			so.DisableURIPathEscaping = true
		}),
		now: now,
	}
}

func (f fixedTimeS3Presigner) PresignHTTP(
	ctx context.Context,
	credentials aws.Credentials,
	r *http.Request,
	payloadHash string,
	service string,
	region string,
	_ time.Time,
	optFns ...func(*v4.SignerOptions),
) (string, http.Header, error) {
	return f.signer.PresignHTTP(ctx, credentials, r, payloadHash, service, region, f.now, optFns...)
}

func TestPresignerSigV4MatchesAWSSDK(t *testing.T) {
	baseTime := time.Date(2026, 12, 14, 23, 59, 50, 0, time.UTC)

	cases := []struct {
		name         string
		endpoint     string
		bucket       string
		region       string
		usePathStyle bool
		method       string
		artifactPath string
		ttl          time.Duration
		creds        aws.Credentials
		signTime     time.Time
	}{
		{
			name:         "path-style PUT with session token",
			endpoint:     "https://s3.local:9000",
			bucket:       "chef-artifacts",
			region:       "eu-west-1",
			usePathStyle: true,
			method:       http.MethodPut,
			artifactPath: "logs/build.tar.gz",
			ttl:          5 * time.Minute,
			creds: aws.Credentials{
				AccessKeyID:     "ASIATEMPKEY123456",
				SecretAccessKey: "temp-secret-key+with/chars=",
				SessionToken:    "tok+with/special=chars%20end",
				CanExpire:       true,
				Expires:         baseTime.Add(30 * time.Minute),
			},
			signTime: baseTime,
		},
		{
			name:         "virtual-hosted GET with session token",
			endpoint:     "https://s3.eu-west-1.amazonaws.com",
			bucket:       "chef-artifacts",
			region:       "eu-west-1",
			usePathStyle: false,
			method:       http.MethodGet,
			artifactPath: "dist/app.bin",
			ttl:          15 * time.Minute,
			creds: aws.Credentials{
				AccessKeyID:     "ASIATEMPKEY789",
				SecretAccessKey: "another-secret",
				SessionToken:    "session-token-abc",
				CanExpire:       true,
				Expires:         baseTime.Add(45 * time.Minute),
			},
			signTime: baseTime,
		},
		{
			name:         "path-style GET without session token and default http port 80",
			endpoint:     "http://minio.local:80",
			bucket:       "chef-artifacts",
			region:       "us-east-1",
			usePathStyle: true,
			method:       http.MethodGet,
			artifactPath: "nested/dir/file.txt",
			ttl:          30 * time.Second,
			creds: aws.Credentials{
				AccessKeyID:     "AKIAPLAIN",
				SecretAccessKey: "plain-secret",
				CanExpire:       true,
				Expires:         baseTime.Add(30 * time.Minute),
			},
			signTime: baseTime,
		},
		{
			name:         "path-style PUT with default https port 443 and endpoint base path",
			endpoint:     "https://storage.local:443/s3-prefix",
			bucket:       "chef-artifacts",
			region:       "eu-central-1",
			usePathStyle: true,
			method:       http.MethodPut,
			artifactPath: "special/a b+c%20d~e_f-g.h/café&x=1?y#z.tar.gz",
			ttl:          2 * time.Minute,
			creds: aws.Credentials{
				AccessKeyID:     "ASIASPECIAL",
				SecretAccessKey: "secret-special",
				SessionToken:    "tok-special",
				CanExpire:       true,
				Expires:         baseTime.Add(30 * time.Minute),
			},
			signTime: baseTime,
		},
		{
			name:         "virtual-hosted PUT with custom port and special characters",
			endpoint:     "https://s3.local:9443",
			bucket:       "chef-artifacts",
			region:       "ap-southeast-1",
			usePathStyle: false,
			method:       http.MethodPut,
			artifactPath: "builds/v1.0+rc1 (final)/out[0].bin",
			ttl:          10 * time.Minute,
			creds: aws.Credentials{
				AccessKeyID:     "ASIAVHOST",
				SecretAccessKey: "vhost-secret",
				SessionToken:    "vhost-tok",
				CanExpire:       true,
				Expires:         baseTime.Add(30 * time.Minute),
			},
			signTime: baseTime,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assumer := stubSTSAssumer{fn: func(_ context.Context, _ STSAssumeRoleInput) (aws.Credentials, error) {
				return tc.creds, nil
			}}
			p, err := NewPresigner(PresignerConfig{
				Endpoint:         tc.endpoint,
				Bucket:           tc.bucket,
				Region:           tc.region,
				STSRoleARN:       "arn:aws:iam::123456789012:role/chef-artifact-presigner",
				Namespaces:       NamespacePolicy{Trusted: "trusted", Untrusted: "untrusted"},
				PresignTTL:       tc.ttl,
				STSTimeout:       time.Second,
				MaxResponseBytes: 16384,
				UsePathStyle:     tc.usePathStyle,
				Version:          "test",
				Assumer:          assumer,
				Clock:            func() time.Time { return tc.signTime },
			})
			if err != nil {
				t.Fatalf("NewPresigner: %v", err)
			}

			got, err := p.Presign(context.Background(), ScopeUntrusted, "tenant-a", "att_01", tc.artifactPath, tc.method)
			if err != nil {
				t.Fatalf("Presign: %v", err)
			}

			// Reference AWS SDK v2 s3.PresignClient with the exact same fixed clock.
			awsCfg := aws.Config{
				Region:                     tc.region,
				Credentials:                staticCredentialsProvider{creds: tc.creds},
				RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired,
				ResponseChecksumValidation: aws.ResponseChecksumValidationWhenRequired,
			}
			s3Client := s3.NewFromConfig(awsCfg, func(o *s3.Options) {
				o.BaseEndpoint = aws.String(tc.endpoint)
				o.UsePathStyle = tc.usePathStyle
			})
			refClient := s3.NewPresignClient(s3Client, func(o *s3.PresignOptions) {
				o.Presigner = newFixedTimeS3Presigner(tc.signTime)
			})

			var wantURL string
			switch tc.method {
			case http.MethodGet:
				res, err := refClient.PresignGetObject(context.Background(), &s3.GetObjectInput{
					Bucket: aws.String(tc.bucket),
					Key:    aws.String(got.Key),
				}, s3.WithPresignExpires(tc.ttl))
				if err != nil {
					t.Fatalf("ref PresignGetObject: %v", err)
				}
				wantURL = res.URL
			case http.MethodPut:
				res, err := refClient.PresignPutObject(context.Background(), &s3.PutObjectInput{
					Bucket: aws.String(tc.bucket),
					Key:    aws.String(got.Key),
				}, s3.WithPresignExpires(tc.ttl))
				if err != nil {
					t.Fatalf("ref PresignPutObject: %v", err)
				}
				wantURL = res.URL
			}

			if got.URL != wantURL {
				t.Fatalf("presigned URL mismatch:\ngot:  %s\nwant: %s", got.URL, wantURL)
			}
		})
	}
}

func TestPresignerSigV4MidnightRolloverMatchesAWSSDK(t *testing.T) {
	var mu sync.Mutex
	now := time.Date(2026, 12, 14, 23, 59, 50, 0, time.UTC)
	clock := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	creds := aws.Credentials{
		AccessKeyID:     "ASIAMIDNIGHT",
		SecretAccessKey: "midnight-secret",
		SessionToken:    "tok-midnight",
		CanExpire:       true,
		Expires:         now.Add(15 * time.Minute),
	}
	var calls atomic.Int64
	assumer := stubSTSAssumer{fn: func(_ context.Context, _ STSAssumeRoleInput) (aws.Credentials, error) {
		calls.Add(1)
		return creds, nil
	}}
	p := newTestPresignerWithAssumer(t, assumer, 5*time.Minute, clock)

	// First call populates cached session with 20261214 signing key.
	if _, err := p.Presign(context.Background(), ScopeUntrusted, "tenant-mid", "att_1", "a.bin", http.MethodPut); err != nil {
		t.Fatalf("first Presign: %v", err)
	}

	// Advance past UTC midnight while cached STS session is still valid.
	mu.Lock()
	now = now.Add(20 * time.Second) // 2026-12-15T00:00:10Z
	afterMidnight := now
	mu.Unlock()

	got, err := p.Presign(context.Background(), ScopeUntrusted, "tenant-mid", "att_2", "b.bin", http.MethodPut)
	if err != nil {
		t.Fatalf("after-midnight Presign: %v", err)
	}
	if calls.Load() != 1 {
		t.Fatalf("AssumeRole calls=%d, want 1 (cached across midnight)", calls.Load())
	}

	awsCfg := aws.Config{
		Region:                     "eu-west-1",
		Credentials:                staticCredentialsProvider{creds: creds},
		RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired,
		ResponseChecksumValidation: aws.ResponseChecksumValidationWhenRequired,
	}
	s3Client := s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		o.BaseEndpoint = aws.String("https://s3.local:9000")
		o.UsePathStyle = true
	})
	refClient := s3.NewPresignClient(s3Client, func(o *s3.PresignOptions) {
		o.Presigner = newFixedTimeS3Presigner(afterMidnight)
	})
	ref, err := refClient.PresignPutObject(context.Background(), &s3.PutObjectInput{
		Bucket: aws.String("chef-artifacts"),
		Key:    aws.String(got.Key),
	}, s3.WithPresignExpires(5*time.Minute))
	if err != nil {
		t.Fatalf("ref PresignPutObject: %v", err)
	}
	if got.URL != ref.URL {
		t.Fatalf("after-midnight URL mismatch:\ngot:  %s\nwant: %s", got.URL, ref.URL)
	}
}

func TestPresignerPolicyTooLargeFailsOnMissWithoutSTS(t *testing.T) {
	now := time.Date(2026, 12, 14, 15, 0, 0, 0, time.UTC)
	var calls atomic.Int64
	assumer := stubSTSAssumer{fn: func(_ context.Context, _ STSAssumeRoleInput) (aws.Credentials, error) {
		calls.Add(1)
		return aws.Credentials{}, nil
	}}
	p, err := NewPresigner(PresignerConfig{
		Endpoint:         "https://s3.local:9000",
		Bucket:           strings.Repeat("b", MaxSTSSessionPolicyBytes),
		Region:           "eu-west-1",
		STSRoleARN:       "arn:aws:iam::123456789012:role/chef-artifact-presigner",
		Namespaces:       NamespacePolicy{Trusted: "trusted", Untrusted: "untrusted"},
		PresignTTL:       5 * time.Minute,
		STSTimeout:       time.Second,
		MaxResponseBytes: 16384,
		UsePathStyle:     true,
		Version:          "test",
		Assumer:          assumer,
		Clock:            func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewPresigner: %v", err)
	}
	_, err = p.Presign(context.Background(), ScopeUntrusted, "tenant-a", "att_1", "a.bin", http.MethodPut)
	if err == nil || !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("err=%v, want session policy size limit error", err)
	}
	if calls.Load() != 0 {
		t.Fatalf("AssumeRole calls=%d, want 0 when policy exceeds limit", calls.Load())
	}
}

func BenchmarkPresignerPresign(b *testing.B) {
	now := time.Date(2026, 12, 14, 15, 0, 0, 0, time.UTC)
	var calls atomic.Int64
	assumer := stubSTSAssumer{fn: func(_ context.Context, _ STSAssumeRoleInput) (aws.Credentials, error) {
		calls.Add(1)
		return aws.Credentials{
			AccessKeyID:     "ASIABENCH",
			SecretAccessKey: "temp-secret",
			SessionToken:    "tok-bench",
			CanExpire:       true,
			Expires:         now.Add(15 * time.Minute),
		}, nil
	}}

	p := newTestPresignerWithAssumer(b, assumer, 5*time.Minute, func() time.Time { return now })
	ctx := context.Background()

	b.ResetTimer()
	for i := range b.N {
		if _, err := p.Presign(ctx, ScopeUntrusted, "tenant-bench", "att_bench", fmt.Sprintf("logs/part-%d.tar.gz", i), http.MethodPut); err != nil {
			b.Fatalf("Presign: %v", err)
		}
	}
	b.StopTimer()
	if got := calls.Load(); got != 1 {
		b.Fatalf("AssumeRole calls=%d across %d presigns, want 1", got, b.N)
	}
	b.ReportMetric(float64(calls.Load())/float64(b.N), "sts_calls/op")
}
