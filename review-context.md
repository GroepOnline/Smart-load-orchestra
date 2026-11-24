# PR context for GroepOnline/Smart-load-orchestra#39

- Title: fix(redisstore): declare reap keys and preflight script slots (1GR-1105)
- Author: MisterWanted
- Head: `fix/redisstore-reap-keys` @ `214a6906dece478b6755c66bda88e1aa061629f6` (fork: GroepOnline/Smart-load-orchestra)
- Base: `main`
- URL: https://github.com/GroepOnline/Smart-load-orchestra/pull/39
- Draft: false

## CI check conclusions (real GitHub data)

```json
[
  {
    "name": "verify",
    "status": "completed",
    "conclusion": "success",
    "details_url": "https://github.com/GroepOnline/Smart-load-orchestra/actions/runs/45454852203/job/138663118488"
  },
  {
    "name": "cubic · AI code reviewer",
    "status": "completed",
    "conclusion": "neutral",
    "details_url": "https://www.cubic.dev/pr/GroepOnline/Smart-load-orchestra/pull/39"
  },
  {
    "name": "Socket Security: Pull Request Alerts",
    "status": "completed",
    "conclusion": "success",
    "details_url": "https://socket.dev"
  },
  {
    "name": "CodeRabbit",
    "status": "completed",
    "conclusion": "neutral",
    "details_url": "https://coderabbit.ai?utm_source=cr_app&utm_medium=github"
  },
  {
    "name": "Socket Security: Project Report",
    "status": "completed",
    "conclusion": "success",
    "details_url": "https://socket.dev/dashboard/org/groeponline/sbom/9c14b69c-b853-41bb-9c06-8a4edcb706bd"
  },
  {
    "name": "verify (arm64)",
    "status": "completed",
    "conclusion": "success",
    "details_url": "https://github.com/GroepOnline/Smart-load-orchestra/actions/runs/45454852203/job/138661411738"
  },
  {
    "name": "verify (amd64)",
    "status": "completed",
    "conclusion": "success",
    "details_url": "https://github.com/GroepOnline/Smart-load-orchestra/actions/runs/45454852203/job/138661411048"
  },
  {
    "name": "Structural hygiene",
    "status": "completed",
    "conclusion": "success",
    "details_url": "https://github.com/GroepOnline/Smart-load-orchestra/actions/runs/45454852212/job/138661409888"
  },
  {
    "name": "Proof",
    "status": "completed",
    "conclusion": "skipped",
    "details_url": "https://dashboardbackend.blacksmith.sh/track/run-proof?expires=1798135251&installation_model_id=430891&pr_number=39&ref=codesmith_check&repository=GroepOnline%2FSmart-load-orchestra&return_to=https%3A%2F%2Fgithub.com%2FGroepOnline%2FSmart-load-orchestra%2Fpull%2F39&utm_campaign=GroepOnline%2FSmart-load-orchestra&utm_source=codesmith-check&variant=check&signature=a4eee349a877a7f695dba6b0e49981c08a81e9fe0836fb63fe110eac5fa765cb"
  }
]
```

## Diff stat

```
internal/redisstore/durability.go               |  46 ++++++++-
 internal/redisstore/durability_test.go          |  75 ++++++++++++++
 internal/redisstore/fake_test.go                |  75 ++++++++++----
 internal/redisstore/keys.go                     |  22 +++-
 internal/redisstore/keys_test.go                |  34 +++++++
 internal/redisstore/lua.go                      |   2 +-
 internal/redisstore/lua/claim_attempt.lua       |  18 +++-
 internal/redisstore/lua/complete_attempt.lua    |  16 ++-
 internal/redisstore/lua/reap_expired_leases.lua |  78 +++++++++------
 internal/redisstore/lua/renew_lease.lua         |  15 ++-
 internal/redisstore/lua_lint_test.go            |  64 ++++++++++--
 internal/redisstore/scripts_test.go             | 128 ++++++++++++++++++++++++
 internal/redisstore/store.go                    |  44 +++++---
 internal/redisstore/valkey_test.go              |  36 +++++++
 tests/architecture_test.go                      |   2 +-
 15 files changed, 577 insertions(+), 78 deletions(-)
```

## Full diff

```diff
diff --git a/internal/redisstore/durability.go b/internal/redisstore/durability.go
index 608bd82..e49dae8 100644
--- a/internal/redisstore/durability.go
+++ b/internal/redisstore/durability.go
@@ -3,6 +3,7 @@ package redisstore
 import (
 	"context"
 	"fmt"
+	"strconv"
 	"time"
 
 	"github.com/redis/go-redis/v9"
@@ -36,6 +37,9 @@ func (p Pin) validate() error {
 // write on its own connection.
 type DurabilityPin interface {
 	Run(ctx context.Context, script *Script, keys []string, args []any, pin Pin) (any, error)
+	// RangeByScore reads up to limit members of the zset at key scored at most
+	// maxScore, lowest first, from the node that owns key's slot.
+	RangeByScore(ctx context.Context, key string, maxScore int64, limit int) ([]string, error)
 }
 
 // scriptConn is the connection surface a pinned run needs; *redis.Conn
@@ -66,11 +70,19 @@ func (p *StandalonePin) Run(ctx context.Context, script *Script, keys []string,
 	if len(keys) == 0 {
 		return nil, fmt.Errorf("%w: script %s needs a slot key", ErrPinConfig, script.Name)
 	}
+	if err := AssertSameSlot(keys); err != nil {
+		return nil, err
+	}
 	conn := p.client.Conn()
 	defer func() { _ = conn.Close() }()
 	return runPinned(ctx, conn, script, keys, args, pin)
 }
 
+// RangeByScore reads expired zset members on the standalone server.
+func (p *StandalonePin) RangeByScore(ctx context.Context, key string, maxScore int64, limit int) ([]string, error) {
+	return rangeByScore(ctx, p.client, key, maxScore, limit)
+}
+
 // MasterResolver resolves the master client for a key's slot;
 // *redis.ClusterClient satisfies it.
 type MasterResolver interface {
@@ -89,8 +101,8 @@ func NewClusterPin(cluster *redis.ClusterClient) *ClusterPin {
 	return &ClusterPin{resolver: cluster}
 }
 
-// Run resolves the master for keys[0]'s slot and executes the script plus
-// WAITAOF on one pinned master connection.
+// Run rejects keys spanning more than one slot, resolves the master for that
+// slot and executes the script plus WAITAOF on one pinned master connection.
 func (p *ClusterPin) Run(ctx context.Context, script *Script, keys []string, args []any, pin Pin) (any, error) {
 	if err := pin.validate(); err != nil {
 		return nil, err
@@ -98,6 +110,9 @@ func (p *ClusterPin) Run(ctx context.Context, script *Script, keys []string, arg
 	if len(keys) == 0 {
 		return nil, fmt.Errorf("%w: script %s needs a slot key", ErrPinConfig, script.Name)
 	}
+	if err := AssertSameSlot(keys); err != nil {
+		return nil, err
+	}
 	master, err := p.resolver.MasterForKey(ctx, keys[0])
 	if err != nil {
 		return nil, fmt.Errorf("redisstore: resolve master for %q: %w", keys[0], err)
@@ -107,6 +122,33 @@ func (p *ClusterPin) Run(ctx context.Context, script *Script, keys []string, arg
 	return runPinned(ctx, conn, script, keys, args, pin)
 }
 
+// RangeByScore reads expired zset members on the master owning key's slot,
+// the same node the follow-up script runs on.
+func (p *ClusterPin) RangeByScore(ctx context.Context, key string, maxScore int64, limit int) ([]string, error) {
+	master, err := p.resolver.MasterForKey(ctx, key)
+	if err != nil {
+		return nil, fmt.Errorf("redisstore: resolve master for %q: %w", key, err)
+	}
+	return rangeByScore(ctx, master, key, maxScore, limit)
+}
+
+func rangeByScore(ctx context.Context, c redis.Cmdable, key string, maxScore int64, limit int) ([]string, error) {
+	if limit < 1 {
+		return nil, ErrBadInput
+	}
+	members, err := c.ZRangeArgs(ctx, redis.ZRangeArgs{
+		Key:     key,
+		Start:   "-inf",
+		Stop:    strconv.FormatInt(maxScore, 10),
+		ByScore: true,
+		Count:   int64(limit),
+	}).Result()
+	if err != nil {
+		return nil, fmt.Errorf("redisstore: range %q: %w", key, err)
+	}
+	return members, nil
+}
+
 // runPinned executes EVALSHA with a bounded NOSCRIPT reload, then enforces the
 // WAITAOF pin on the same connection.
 func runPinned(ctx context.Context, conn scriptConn, script *Script, keys []string, args []any, pin Pin) (any, error) {
diff --git a/internal/redisstore/durability_test.go b/internal/redisstore/durability_test.go
index c16c7b6..e62678c 100644
--- a/internal/redisstore/durability_test.go
+++ b/internal/redisstore/durability_test.go
@@ -160,6 +160,81 @@ func TestClusterPinResolverError(t *testing.T) {
 	}
 }
 
+func TestPinsRejectMixedSlots(t *testing.T) {
+	ctx := context.Background()
+	a, _ := PoolCtrKey("p1")
+	b, _ := PoolCtrKey("p2")
+	if SameSlot(a, b) {
+		t.Fatal("fixture keys share a slot")
+	}
+
+	t.Run("standalone", func(t *testing.T) {
+		env := newEnv(t, nil)
+		evals := 0
+		env.fake.mu.Lock()
+		env.fake.onCommand = func(args []string) {
+			if strings.EqualFold(args[0], "EVALSHA") || strings.EqualFold(args[0], "EVAL") {
+				evals++
+			}
+		}
+		env.fake.mu.Unlock()
+		_, err := env.store.pin.Run(ctx, ReapExpiredLeases, []string{a, b}, []any{int64(1)}, Pin{})
+		if !errors.Is(err, ErrKey) {
+			t.Fatalf("err=%v, want ErrKey", err)
+		}
+		env.fake.mu.Lock()
+		defer env.fake.mu.Unlock()
+		if evals != 0 {
+			t.Fatalf("script reached the server %d times", evals)
+		}
+	})
+
+	t.Run("cluster", func(t *testing.T) {
+		r := &countingResolver{}
+		pin := &ClusterPin{resolver: r}
+		_, err := pin.Run(ctx, ClaimAttempt, []string{a, b}, nil, Pin{})
+		if !errors.Is(err, ErrKey) {
+			t.Fatalf("err=%v, want ErrKey", err)
+		}
+		if r.calls != 0 {
+			t.Fatalf("MasterForKey called %d times before slot preflight", r.calls)
+		}
+	})
+}
+
+func TestRangeByScoreContracts(t *testing.T) {
+	ctx := context.Background()
+	env := newEnv(t, nil)
+	leases, _ := PoolLeasesKey("p1")
+	if _, err := env.store.pin.RangeByScore(ctx, leases, 1, 0); !errors.Is(err, ErrBadInput) {
+		t.Fatalf("standalone limit 0 err=%v", err)
+	}
+	pin := &ClusterPin{resolver: stubResolver{err: errors.New("no slots")}}
+	if _, err := pin.RangeByScore(ctx, leases, 1, 1); err == nil || !strings.Contains(err.Error(), "resolve master") {
+		t.Fatalf("cluster resolver err=%v", err)
+	}
+	env.fake.mu.Lock()
+	env.fake.zset(leases)["a"] = 5
+	env.fake.zset(leases)["b"] = 7
+	env.fake.zset(leases)["c"] = 9
+	env.fake.mu.Unlock()
+	got, err := env.store.pin.RangeByScore(ctx, leases, 8, 1)
+	if err != nil || len(got) != 1 || got[0] != "a" {
+		t.Fatalf("range=%v err=%v, want [a]", got, err)
+	}
+	got, err = env.store.pin.RangeByScore(ctx, leases, 8, 10)
+	if err != nil || len(got) != 2 || got[1] != "b" {
+		t.Fatalf("range=%v err=%v, want [a b]", got, err)
+	}
+}
+
+type countingResolver struct{ calls int }
+
+func (r *countingResolver) MasterForKey(context.Context, string) (*redis.Client, error) {
+	r.calls++
+	return nil, errors.New("unexpected resolve")
+}
+
 type stubResolver struct{ err error }
 
 func (r stubResolver) MasterForKey(context.Context, string) (*redis.Client, error) {
diff --git a/internal/redisstore/fake_test.go b/internal/redisstore/fake_test.go
index 437188a..41ee488 100644
--- a/internal/redisstore/fake_test.go
+++ b/internal/redisstore/fake_test.go
@@ -7,6 +7,7 @@ import (
 	"fmt"
 	"io"
 	"net"
+	"regexp"
 	"sort"
 	"strconv"
 	"strings"
@@ -324,6 +325,8 @@ func (f *fakeServer) exec(args []string) any {
 		return nil
 	case "ZRANGEBYSCORE":
 		return f.zrange(args)
+	case "ZRANGE":
+		return f.zrangeByScore(args)
 	case "SCRIPT":
 		return f.script(args[1:])
 	case "EVALSHA", "EVAL":
@@ -376,6 +379,20 @@ func (f *fakeServer) zrange(args []string) any {
 	return out
 }
 
+// zrangeByScore serves ZRANGE key min max BYSCORE [LIMIT offset count].
+func (f *fakeServer) zrangeByScore(args []string) any {
+	if len(args) < 5 || !strings.EqualFold(args[4], "BYSCORE") {
+		return errReply("ERR fake: only ZRANGE ... BYSCORE is supported")
+	}
+	out := f.zrange(args[:4]).([]any)
+	if len(args) == 8 && strings.EqualFold(args[5], "LIMIT") {
+		off, count := int(atoi(args[6])), int(atoi(args[7]))
+		out = out[min(off, len(out)):]
+		out = out[:min(count, len(out))]
+	}
+	return out
+}
+
 func (f *fakeServer) script(args []string) any {
 	sub := strings.ToUpper(args[0])
 	switch sub {
@@ -457,9 +474,25 @@ func fakeOnline(f *fakeServer, sysKey string) bool {
 	return v == "online"
 }
 
+var poolBasePattern = regexp.MustCompile(`^\{[^{}]+\}$`)
+
+// poolShapeBase mirrors the scripts' strip_suffix + base pattern check.
+func poolShapeBase(key, suffix string) (string, bool) {
+	base, ok := strings.CutSuffix(key, suffix)
+	if !ok || base == "" || !poolBasePattern.MatchString(base) {
+		return "", false
+	}
+	return base, true
+}
+
 func mirrorClaim(f *fakeServer, keys, args []string) (any, *replyError) {
 	now, ttl := atoi(args[0]), atoi(args[1])
 	sysID, aid := args[2], args[3]
+	base, ok := poolShapeBase(keys[0], ":ctr")
+	if !ok || sysID == "" || aid == "" || keys[1] != base+":sys:"+sysID ||
+		keys[2] != base+":att:"+aid || keys[3] != base+":leases" {
+		return nil, errReply("ERR_BAD_INPUT")
+	}
 	if !fakeOnline(f, keys[1]) {
 		return nil, errReply("ERR_SYSTEM_NOT_ONLINE")
 	}
@@ -488,6 +521,10 @@ func mirrorClaim(f *fakeServer, keys, args []string) (any, *replyError) {
 func mirrorRenew(f *fakeServer, keys, args []string) (any, *replyError) {
 	now, ttl := atoi(args[0]), atoi(args[1])
 	fence, sysID, aid := args[2], args[3], args[4]
+	base, ok := poolShapeBase(keys[2], ":leases")
+	if !ok || sysID == "" || aid == "" || keys[0] != base+":sys:"+sysID || keys[1] != base+":att:"+aid {
+		return nil, errReply("ERR_BAD_INPUT")
+	}
 	if !fakeOnline(f, keys[0]) {
 		return nil, errReply("ERR_SYSTEM_NOT_ONLINE")
 	}
@@ -519,6 +556,11 @@ func mirrorRenew(f *fakeServer, keys, args []string) (any, *replyError) {
 
 func mirrorComplete(f *fakeServer, keys, args []string) (any, *replyError) {
 	now, fence, sysID, aid, outcome, reason := atoi(args[0]), args[1], args[2], args[3], args[4], args[5]
+	base, ok := poolShapeBase(keys[0], ":ctr")
+	if !ok || sysID == "" || aid == "" || keys[1] != base+":att:"+aid ||
+		keys[2] != base+":leases" || keys[3] != base+":sys:"+sysID {
+		return nil, errReply("ERR_BAD_INPUT")
+	}
 	att := f.db[keys[1]]
 	state, ok := att["state"]
 	if !ok {
@@ -560,30 +602,27 @@ func mirrorComplete(f *fakeServer, keys, args []string) (any, *replyError) {
 }
 
 func mirrorReapLeases(f *fakeServer, keys, args []string) (any, *replyError) {
-	now, base := atoi(args[0]), args[1]
-	expired := []string{}
-	for m, s := range f.zsets[keys[1]] {
-		if s <= now {
-			expired = append(expired, m)
-		}
+	now, aids := atoi(args[0]), args[1:]
+	base, ok := poolShapeBase(keys[1], ":leases")
+	if !ok || len(keys) != len(aids)+2 || keys[0] != base+":ctr" {
+		return nil, errReply("ERR_BAD_INPUT")
 	}
-	sort.Slice(expired, func(i, j int) bool {
-		a, b := expired[i], expired[j]
-		if f.zsets[keys[1]][a] == f.zsets[keys[1]][b] {
-			return a < b
+	for i, aid := range aids {
+		if aid == "" || keys[i+2] != base+":att:"+aid {
+			return nil, errReply("ERR_BAD_INPUT")
 		}
-		return f.zsets[keys[1]][a] < f.zsets[keys[1]][b]
-	})
-	expired = expired[:min(len(expired), int(atoi(args[2])))]
+	}
 	reaped := []any{}
-	for _, aid := range expired {
-		attKey := base + ":att:" + aid
-		state := f.db[attKey]["state"]
-		if state == "claimed" || state == "running" {
+	for i, aid := range aids {
+		exp, ok := f.zsets[keys[1]][aid]
+		if !ok || exp > now {
+			continue
+		}
+		att := f.hash(keys[i+2])
+		if state := att["state"]; state == "claimed" || state == "running" {
 			ctr := f.hash(keys[0])
 			fence := atoi(ctr["seq"]) + 1
 			ctr["seq"] = strconv.FormatInt(fence, 10)
-			att := f.hash(attKey)
 			att["state"] = "reconciling"
 			att["fence"] = strconv.FormatInt(fence, 10)
 			att["reconciled_ms"] = strconv.FormatInt(now, 10)
diff --git a/internal/redisstore/keys.go b/internal/redisstore/keys.go
index 14c9470..821d256 100644
--- a/internal/redisstore/keys.go
+++ b/internal/redisstore/keys.go
@@ -107,9 +107,14 @@ func BudgetSettledKey(budgetID string) (string, error) {
 // TenantKey returns the {tenant:<tid>} tenant slot base.
 func TenantKey(tenantID string) (string, error) { return tagged("tenant", tenantID) }
 
+// eventStreamShards bounds the {ev:0..15} shard range fixed by the keyspace spec.
+// source: https://app.notion.com/p/SPEC-BUILD-EXEC-01
+// checked: 2026-11-24
+const eventStreamShards = 16
+
 // EventStreamKey returns the {ev:<n>} event-stream slot base for a shard.
 func EventStreamKey(shard int) (string, error) {
-	if shard < 0 {
+	if shard < 0 || shard >= eventStreamShards {
 		return "", fmt.Errorf("%w: event shard %d", errBadID, shard)
 	}
 	return "{ev:" + strconv.Itoa(shard) + "}", nil
@@ -162,3 +167,18 @@ func Slot(key string) uint16 { return crc16(HashTag(key)) % (1 << 14) }
 
 // SameSlot reports whether two keys land in the same cluster slot.
 func SameSlot(a, b string) bool { return Slot(a) == Slot(b) }
+
+// AssertSameSlot rejects an empty key list or keys spread over more than one
+// cluster slot, before any of them reaches a server.
+func AssertSameSlot(keys []string) error {
+	if len(keys) == 0 {
+		return fmt.Errorf("%w: no keys to route", ErrKey)
+	}
+	slot := Slot(keys[0])
+	for _, k := range keys[1:] {
+		if Slot(k) != slot {
+			return fmt.Errorf("%w: key %q is not in the slot of %q", ErrKey, k, keys[0])
+		}
+	}
+	return nil
+}
diff --git a/internal/redisstore/keys_test.go b/internal/redisstore/keys_test.go
index d861197..e067ae4 100644
--- a/internal/redisstore/keys_test.go
+++ b/internal/redisstore/keys_test.go
@@ -2,6 +2,7 @@ package redisstore
 
 import (
 	"errors"
+	"strconv"
 	"testing"
 )
 
@@ -65,6 +66,39 @@ func TestKeyBuilderValidation(t *testing.T) {
 	}
 }
 
+func TestEventStreamKeyShardRange(t *testing.T) {
+	for _, n := range []int{0, 15} {
+		k, err := EventStreamKey(n)
+		if err != nil || HashTag(k) != "ev:"+strconv.Itoa(n) {
+			t.Fatalf("shard %d: key=%q err=%v", n, k, err)
+		}
+	}
+	for _, n := range []int{-1, 16, 1 << 20} {
+		if _, err := EventStreamKey(n); !errors.Is(err, ErrKey) {
+			t.Fatalf("shard %d err=%v, want ErrKey", n, err)
+		}
+	}
+}
+
+func TestAssertSameSlot(t *testing.T) {
+	ctr, _ := PoolCtrKey("p1")
+	att, _ := PoolAttemptKey("p1", "a1")
+	other, _ := PoolCtrKey("p2")
+	if Slot(ctr) == Slot(other) {
+		t.Fatal("fixture keys share a slot; pick different pool ids")
+	}
+	for _, keys := range [][]string{{ctr}, {ctr, att}} {
+		if err := AssertSameSlot(keys); err != nil {
+			t.Fatalf("keys %v: %v", keys, err)
+		}
+	}
+	for _, keys := range [][]string{nil, {}, {ctr, other}, {ctr, att, other}} {
+		if err := AssertSameSlot(keys); !errors.Is(err, ErrKey) {
+			t.Fatalf("keys %v err=%v, want ErrKey", keys, err)
+		}
+	}
+}
+
 func TestHashTag(t *testing.T) {
 	for in, want := range map[string]string{
 		"plain":           "plain",
diff --git a/internal/redisstore/lua.go b/internal/redisstore/lua.go
index a525049..8bbee84 100644
--- a/internal/redisstore/lua.go
+++ b/internal/redisstore/lua.go
@@ -44,7 +44,7 @@ var budgetSettleLua string
 //go:embed lua/reap_expired_reservations.lua
 var reapExpiredReservationsLua string
 
-// ClaimAttempt leases a queued or reconciling attempt to an online system.
+// ClaimAttempt leases an offered attempt to an online system.
 var ClaimAttempt = newScript("claim_attempt", claimAttemptLua)
 
 // RenewLease extends a held lease and marks the attempt running.
diff --git a/internal/redisstore/lua/claim_attempt.lua b/internal/redisstore/lua/claim_attempt.lua
index 0437e91..8f2236a 100644
--- a/internal/redisstore/lua/claim_attempt.lua
+++ b/internal/redisstore/lua/claim_attempt.lua
@@ -1,6 +1,7 @@
--- claim_attempt.lua — atomically lease a offered attempt to an online system.
+-- claim_attempt.lua — atomically lease an offered attempt to an online system.
 --
--- Single slot: every key shares the {pool:<pid>} hash tag.
+-- Single slot: every key shares the {pool:<pid>} hash tag. KEYS must match
+-- sys_id/attempt_id exactly; a mismatch is rejected before any read or write.
 -- KEYS[1] = {pool:<pid>}:ctr        hash: seq (fence counter), inflight
 -- KEYS[2] = {pool:<pid>}:sys:<sid>  hash: status, err_streak
 -- KEYS[3] = {pool:<pid>}:att:<aid>  hash: state, kind, sys, fence, lease_exp, ...
@@ -22,6 +23,19 @@ end
 local sys_id = ARGV[3]
 local aid = ARGV[4]
 
+local function strip_suffix(key, suffix)
+  if type(key) ~= 'string' or #key <= #suffix or string.sub(key, -#suffix) ~= suffix then
+    return nil
+  end
+  return string.sub(key, 1, #key - #suffix)
+end
+local base = strip_suffix(KEYS[1], ':ctr')
+if not base or not base:match('^%{[^{}]+%}$') or not sys_id or sys_id == '' or not aid or aid == ''
+  or KEYS[2] ~= base .. ':sys:' .. sys_id or KEYS[3] ~= base .. ':att:' .. aid
+  or KEYS[4] ~= base .. ':leases' then
+  return redis.error_reply('ERR_BAD_INPUT')
+end
+
 local status = redis.call('HGET', KEYS[2], 'status')
 if status ~= 'online' then
   return redis.error_reply('ERR_SYSTEM_NOT_ONLINE')
diff --git a/internal/redisstore/lua/complete_attempt.lua b/internal/redisstore/lua/complete_attempt.lua
index 39d4576..2f84717 100644
--- a/internal/redisstore/lua/complete_attempt.lua
+++ b/internal/redisstore/lua/complete_attempt.lua
@@ -2,7 +2,8 @@
 --
 -- No System.status check: completing is reporting a fact and must stay
 -- possible after the system left 'online'.
--- Single slot: every key shares the {pool:<pid>} hash tag.
+-- Single slot: every key shares the {pool:<pid>} hash tag. KEYS must match
+-- sys_id/attempt_id exactly; a mismatch is rejected before any read or write.
 -- KEYS[1] = {pool:<pid>}:ctr        hash: seq, inflight
 -- KEYS[2] = {pool:<pid>}:att:<aid>  hash: state, sys, fence, lease_exp, ...
 -- KEYS[3] = {pool:<pid>}:leases     zset: attempt_id -> lease_exp_ms
@@ -24,6 +25,19 @@ local aid = ARGV[4]
 local outcome = ARGV[5]
 local reason = ARGV[6]
 
+local function strip_suffix(key, suffix)
+  if type(key) ~= 'string' or #key <= #suffix or string.sub(key, -#suffix) ~= suffix then
+    return nil
+  end
+  return string.sub(key, 1, #key - #suffix)
+end
+local base = strip_suffix(KEYS[1], ':ctr')
+if not base or not base:match('^%{[^{}]+%}$') or not sys_id or sys_id == '' or not aid or aid == ''
+  or KEYS[2] ~= base .. ':att:' .. aid or KEYS[3] ~= base .. ':leases'
+  or KEYS[4] ~= base .. ':sys:' .. sys_id then
+  return redis.error_reply('ERR_BAD_INPUT')
+end
+
 local att = redis.call('HMGET', KEYS[2], 'state', 'sys', 'fence', 'lease_exp')
 local state = att[1]
 local holder = att[2]
diff --git a/internal/redisstore/lua/reap_expired_leases.lua b/internal/redisstore/lua/reap_expired_leases.lua
index 167d95e..1967107 100644
--- a/internal/redisstore/lua/reap_expired_leases.lua
+++ b/internal/redisstore/lua/reap_expired_leases.lua
@@ -3,47 +3,67 @@
 -- Expired 'claimed'/'running' attempts go to 'reconciling' (never blindly back
 -- to 'queued') and get a fresh fence generation so a stale holder renew or
 -- complete fails with ERR_FENCE_MISMATCH.
--- Single slot: attempt keys are derived from the slot base passed in ARGV[2],
--- so they all share the {pool:<pid>} hash tag.
--- KEYS[1] = {pool:<pid>}:ctr     hash: seq, inflight
--- KEYS[2] = {pool:<pid>}:leases  zset: attempt_id -> lease_exp_ms
--- ARGV[1] = now_ms
--- ARGV[2] = slot base '{pool:<pid>}'
--- ARGV[3] = maximum entries to process
+-- The caller reads candidates with ZRANGE KEYS[2] -inf now_ms BYSCORE LIMIT
+-- and declares every attempt key, so per-key ACLs and cluster key declaration
+-- see each key touched here; the script only compares keys, it never builds
+-- one. Each lease is re-checked because a holder may renew or complete
+-- between that read and this script.
+-- Single slot: every key shares the {pool:<pid>} hash tag.
+-- KEYS[1]   = {pool:<pid>}:ctr          hash: seq, inflight
+-- KEYS[2]   = {pool:<pid>}:leases       zset: attempt_id -> lease_exp_ms
+-- KEYS[2+i] = {pool:<pid>}:att:<aid_i>  hash for the attempt in ARGV[1+i]
+-- ARGV[1]   = now_ms
+-- ARGV[1+i] = aid_i                     candidate attempt id
 -- Returns array of reaped attempt ids.
 
 local now_ms = tonumber(ARGV[1])
 if not now_ms or math.abs(now_ms) > 9007199254740991 or now_ms % 1 ~= 0 then
   return redis.error_reply('ERR_BAD_INPUT')
 end
-local base = ARGV[2]
-if not base or not base:match('^%{[^{}]+%}$') or KEYS[1] ~= base .. ':ctr' or KEYS[2] ~= base .. ':leases' then
-  return redis.error_reply('ERR_BAD_INPUT')
+
+local function strip_suffix(key, suffix)
+  if type(key) ~= 'string' or #key <= #suffix or string.sub(key, -#suffix) ~= suffix then
+    return nil
+  end
+  return string.sub(key, 1, #key - #suffix)
 end
 
-local batch = tonumber(ARGV[3])
-if not batch or batch < 1 or batch % 1 ~= 0 or batch > 9007199254740991 then
+local n = #KEYS - 2
+if n < 0 or #ARGV ~= n + 1 then
+  return redis.error_reply('ERR_BAD_INPUT')
+end
+local base = strip_suffix(KEYS[2], ':leases')
+if not base or not base:match('^%{[^{}]+%}$') or KEYS[1] ~= base .. ':ctr' then
   return redis.error_reply('ERR_BAD_INPUT')
 end
-local expired = redis.call('ZRANGEBYSCORE', KEYS[2], '-inf', now_ms, 'LIMIT', 0, batch)
+for i = 1, n do
+  local aid = ARGV[i + 1]
+  if aid == '' or KEYS[i + 2] ~= base .. ':att:' .. aid then
+    return redis.error_reply('ERR_BAD_INPUT')
+  end
+end
+
 local reaped = {}
-for _, aid in ipairs(expired) do
-  local att_key = base .. ':att:' .. aid
-  local state = redis.call('HGET', att_key, 'state')
-  if state == 'claimed' or state == 'running' then
-    redis.call('HINCRBY', KEYS[1], 'seq', 1)
-    local fence = redis.call('HGET', KEYS[1], 'seq')
-    redis.call('HSET', att_key,
-      'state', 'reconciling',
-      'fence', fence,
-      'reconciled_ms', now_ms)
-    redis.call('HDEL', att_key, 'lease_exp')
-    local inflight = tonumber(redis.call('HGET', KEYS[1], 'inflight')) or 0
-    if inflight > 0 then
-      redis.call('HINCRBY', KEYS[1], 'inflight', -1)
+for i = 1, n do
+  local aid = ARGV[i + 1]
+  local lease_exp = tonumber(redis.call('ZSCORE', KEYS[2], aid))
+  if lease_exp and lease_exp <= now_ms then
+    local state = redis.call('HGET', KEYS[i + 2], 'state')
+    if state == 'claimed' or state == 'running' then
+      redis.call('HINCRBY', KEYS[1], 'seq', 1)
+      local fence = redis.call('HGET', KEYS[1], 'seq')
+      redis.call('HSET', KEYS[i + 2],
+        'state', 'reconciling',
+        'fence', fence,
+        'reconciled_ms', now_ms)
+      redis.call('HDEL', KEYS[i + 2], 'lease_exp')
+      local inflight = tonumber(redis.call('HGET', KEYS[1], 'inflight')) or 0
+      if inflight > 0 then
+        redis.call('HINCRBY', KEYS[1], 'inflight', -1)
+      end
+      reaped[#reaped + 1] = aid
     end
-    reaped[#reaped + 1] = aid
+    redis.call('ZREM', KEYS[2], aid)
   end
-  redis.call('ZREM', KEYS[2], aid)
 end
 return reaped
diff --git a/internal/redisstore/lua/renew_lease.lua b/internal/redisstore/lua/renew_lease.lua
index f393b41..41112fd 100644
--- a/internal/redisstore/lua/renew_lease.lua
+++ b/internal/redisstore/lua/renew_lease.lua
@@ -1,6 +1,7 @@
 -- renew_lease.lua — extend a held lease and mark the attempt running.
 --
--- Single slot: every key shares the {pool:<pid>} hash tag.
+-- Single slot: every key shares the {pool:<pid>} hash tag. KEYS must match
+-- sys_id/attempt_id exactly; a mismatch is rejected before any read or write.
 -- KEYS[1] = {pool:<pid>}:sys:<sid>  hash: status
 -- KEYS[2] = {pool:<pid>}:att:<aid>  hash: state, sys, fence, lease_exp, ...
 -- KEYS[3] = {pool:<pid>}:leases     zset: attempt_id -> lease_exp_ms
@@ -22,6 +23,18 @@ end
 local sys_id = ARGV[4]
 local aid = ARGV[5]
 
+local function strip_suffix(key, suffix)
+  if type(key) ~= 'string' or #key <= #suffix or string.sub(key, -#suffix) ~= suffix then
+    return nil
+  end
+  return string.sub(key, 1, #key - #suffix)
+end
+local base = strip_suffix(KEYS[3], ':leases')
+if not base or not base:match('^%{[^{}]+%}$') or not sys_id or sys_id == '' or not aid or aid == ''
+  or KEYS[1] ~= base .. ':sys:' .. sys_id or KEYS[2] ~= base .. ':att:' .. aid then
+  return redis.error_reply('ERR_BAD_INPUT')
+end
+
 local status = redis.call('HGET', KEYS[1], 'status')
 if status ~= 'online' then
   return redis.error_reply('ERR_SYSTEM_NOT_ONLINE')
diff --git a/internal/redisstore/lua_lint_test.go b/internal/redisstore/lua_lint_test.go
index 77b7cf7..0d6e5a4 100644
--- a/internal/redisstore/lua_lint_test.go
+++ b/internal/redisstore/lua_lint_test.go
@@ -1,6 +1,7 @@
 package redisstore
 
 import (
+	"regexp"
 	"strings"
 	"testing"
 )
@@ -25,13 +26,7 @@ func TestLuaSourceInvariants(t *testing.T) {
 		if strings.Contains(s.Src, "redis.replicate_commands") {
 			t.Errorf("%s: effects replication not allowed", s.Name)
 		}
-		var code strings.Builder
-		for _, line := range strings.Split(s.Src, "\n") {
-			if !strings.HasPrefix(strings.TrimSpace(line), "--") {
-				code.WriteString(line + "\n")
-			}
-		}
-		body := code.String()
+		body := luaCode(s.Src)
 		if needsClock[s.Name] && !strings.Contains(body, "tonumber(ARGV[") {
 			t.Errorf("%s: now_ms must arrive via tonumber(ARGV[1])", s.Name)
 		}
@@ -41,6 +36,61 @@ func TestLuaSourceInvariants(t *testing.T) {
 	}
 }
 
+func luaCode(src string) string {
+	var code strings.Builder
+	for _, line := range strings.Split(src, "\n") {
+		if !strings.HasPrefix(strings.TrimSpace(line), "--") {
+			code.WriteString(line + "\n")
+		}
+	}
+	return code.String()
+}
+
+var (
+	redisCallKeyArg = regexp.MustCompile(`redis\.p?call\(\s*(?:'[^']*'|"[^"]*")\s*,\s*([^,)]*)`)
+	declaredKeyRef  = regexp.MustCompile(`^KEYS\[[^\]]+\]$`)
+)
+
+// luaKeyArgViolations returns every redis.call/pcall key argument that is not
+// a plain KEYS[...] reference. A key built in Lua (concatenation, or a local
+// holding one) is invisible to per-key ACLs and cluster key declaration.
+func luaKeyArgViolations(code string) []string {
+	calls := strings.Count(code, "redis.call(") + strings.Count(code, "redis.pcall(")
+	matches := redisCallKeyArg.FindAllStringSubmatch(code, -1)
+	var bad []string
+	if len(matches) != calls {
+		bad = append(bad, "unparsed redis.call shape")
+	}
+	for _, m := range matches {
+		arg := strings.TrimSpace(m[1])
+		if strings.Contains(arg, "..") || !declaredKeyRef.MatchString(arg) {
+			bad = append(bad, arg)
+		}
+	}
+	return bad
+}
+
+func TestLuaKeyArgumentsAreDeclared(t *testing.T) {
+	for _, s := range Scripts {
+		if bad := luaKeyArgViolations(luaCode(s.Src)); len(bad) > 0 {
+			t.Errorf("%s: undeclared key arguments %q", s.Name, bad)
+		}
+	}
+	for _, src := range []string{
+		"redis.call('HGET', base .. ':att:' .. aid, 'state')",
+		"redis.call('ZREM', KEYS[2] .. ':x', aid)",
+		"local k = KEYS[1]\nredis.call('HGET', k, 'state')",
+		"redis.pcall(\"HSET\", ARGV[1], 'f', 1)",
+	} {
+		if len(luaKeyArgViolations(src)) == 0 {
+			t.Errorf("fixture not rejected: %q", src)
+		}
+	}
+	if bad := luaKeyArgViolations("redis.call('HGET', KEYS[i + 2], 'state')"); len(bad) != 0 {
+		t.Errorf("declared key rejected: %q", bad)
+	}
+}
+
 func TestLuaRequiredErrorReplies(t *testing.T) {
 	want := map[string][]string{
 		"claim_attempt":             {"ERR_SYSTEM_NOT_ONLINE", "ERR_NO_ATTEMPT", "ERR_ATTEMPT_NOT_CLAIMABLE"},
diff --git a/internal/redisstore/scripts_test.go b/internal/redisstore/scripts_test.go
index 69229d9..94fa628 100644
--- a/internal/redisstore/scripts_test.go
+++ b/internal/redisstore/scripts_test.go
@@ -4,6 +4,7 @@ import (
 	"context"
 	"errors"
 	"strconv"
+	"strings"
 	"testing"
 	"time"
 
@@ -299,6 +300,133 @@ func TestReapExpiredLeases(t *testing.T) {
 	})
 }
 
+func TestReapDeclaresAttemptKeys(t *testing.T) {
+	env := newEnv(t, nil)
+	ctx := context.Background()
+	env.seedSystem(t, "p1", "s1", "online")
+	for _, id := range []string{"a1", "a2"} {
+		env.seedAttempt(t, "p1", id, "offered", "cd")
+		if _, _, err := env.store.ClaimAttempt(ctx, "p1", "s1", id, time.Second, Pin{}); err != nil {
+			t.Fatal(err)
+		}
+	}
+	env.clock.Advance(2 * time.Second)
+
+	var evalArgs []string
+	env.fake.mu.Lock()
+	env.fake.onCommand = func(args []string) {
+		if strings.EqualFold(args[0], "EVALSHA") && strings.EqualFold(args[1], ReapExpiredLeases.SHA) {
+			evalArgs = append([]string(nil), args[1:]...)
+		}
+	}
+	env.fake.mu.Unlock()
+
+	reaped, err := env.store.ReapExpiredLeases(ctx, "p1", 10, Pin{})
+	if err != nil || len(reaped) != 2 {
+		t.Fatalf("reaped=%v err=%v", reaped, err)
+	}
+	ctr, _ := PoolCtrKey("p1")
+	leases, _ := PoolLeasesKey("p1")
+	att1, _ := PoolAttemptKey("p1", "a1")
+	att2, _ := PoolAttemptKey("p1", "a2")
+	want := []string{ReapExpiredLeases.SHA, "4", ctr, leases, att1, att2,
+		itoa(env.clock.Now().UnixMilli()), "a1", "a2"}
+	env.fake.mu.Lock()
+	defer env.fake.mu.Unlock()
+	if strings.Join(evalArgs, " ") != strings.Join(want, " ") {
+		t.Fatalf("EVALSHA args=%q, want %q", evalArgs, want)
+	}
+}
+
+func TestReapRechecksLeaseInsideScript(t *testing.T) {
+	for _, tc := range []struct {
+		name   string
+		mutate func(z map[string]int64, now int64)
+		member bool
+	}{
+		{"renewed after read", func(z map[string]int64, now int64) { z["a1"] = now + 60_000 }, true},
+		{"completed after read", func(z map[string]int64, _ int64) { delete(z, "a1") }, false},
+	} {
+		t.Run(tc.name, func(t *testing.T) {
+			env := newEnv(t, nil)
+			ctx := context.Background()
+			env.seedSystem(t, "p1", "s1", "online")
+			env.seedAttempt(t, "p1", "a1", "offered", "cd")
+			fence, _, err := env.store.ClaimAttempt(ctx, "p1", "s1", "a1", time.Second, Pin{})
+			if err != nil {
+				t.Fatal(err)
+			}
+			env.clock.Advance(2 * time.Second)
+			leases, _ := PoolLeasesKey("p1")
+			now := env.clock.Now().UnixMilli()
+			env.fake.mu.Lock()
+			env.fake.onCommand = func(args []string) {
+				if strings.EqualFold(args[0], "EVALSHA") && strings.EqualFold(args[1], ReapExpiredLeases.SHA) {
+					tc.mutate(env.fake.zset(leases), now)
+				}
+			}
+			env.fake.mu.Unlock()
+
+			reaped, err := env.store.ReapExpiredLeases(ctx, "p1", 10, Pin{})
+			if err != nil || len(reaped) != 0 {
+				t.Fatalf("reaped=%v err=%v, want none", reaped, err)
+			}
+			if state, _ := env.attemptField(t, "p1", "a1", "state"); state != "claimed" {
+				t.Fatalf("state=%q, want claimed", state)
+			}
+			if got, _ := env.attemptField(t, "p1", "a1", "fence"); got != itoa(fence) {
+				t.Fatalf("fence rotated to %q", got)
+			}
+			env.fake.mu.Lock()
+			_, present := env.fake.zsets[leases]["a1"]
+			env.fake.mu.Unlock()
+			if present != tc.member {
+				t.Fatalf("lease member present=%v, want %v", present, tc.member)
+			}
+		})
+	}
+}
+
+func TestPoolScriptsRejectMismatchedShape(t *testing.T) {
+	env := newEnv(t, nil)
+	ctx := context.Background()
+	env.seedSystem(t, "p1", "s1", "online")
+	env.seedSystem(t, "p1", "s2", "online")
+	env.seedAttempt(t, "p1", "a1", "offered", "cd")
+	env.seedAttempt(t, "p1", "a2", "offered", "cd")
+	ctr, sys, att, leases, err := poolKeys("p1", "s1", "a1")
+	if err != nil {
+		t.Fatal(err)
+	}
+	now := env.clock.Now().UnixMilli()
+	for _, tc := range []struct {
+		name   string
+		script *Script
+		keys   []string
+		args   []any
+	}{
+		{"claim aid", ClaimAttempt, []string{ctr, sys, att, leases}, []any{now, 1000, "s1", "a2"}},
+		{"claim sys", ClaimAttempt, []string{ctr, sys, att, leases}, []any{now, 1000, "s2", "a1"}},
+		{"claim leases key", ClaimAttempt, []string{ctr, sys, att, ctr}, []any{now, 1000, "s1", "a1"}},
+		{"renew aid", RenewLease, []string{sys, att, leases}, []any{now, 1000, 1, "s1", "a2"}},
+		{"renew sys", RenewLease, []string{sys, att, leases}, []any{now, 1000, 1, "s2", "a1"}},
+		{"complete aid", CompleteAttempt, []string{ctr, att, leases, sys}, []any{now, 1, "s1", "a2", "succeeded", ""}},
+		{"complete sys", CompleteAttempt, []string{ctr, att, leases, sys}, []any{now, 1, "s2", "a1", "succeeded", ""}},
+		{"reap aid", ReapExpiredLeases, []string{ctr, leases, att}, []any{now, "a2"}},
+		{"reap arity", ReapExpiredLeases, []string{ctr, leases, att}, []any{now}},
+		{"reap ctr key", ReapExpiredLeases, []string{leases, leases, att}, []any{now, "a1"}},
+	} {
+		if _, err := env.store.pin.Run(ctx, tc.script, tc.keys, tc.args, Pin{}); !errors.Is(err, ErrBadInput) {
+			t.Errorf("%s: err=%v, want ErrBadInput", tc.name, err)
+		}
+	}
+	for _, id := range []string{"a1", "a2"} {
+		if state, _ := env.attemptField(t, "p1", id, "state"); state != "offered" {
+			t.Fatalf("%s state=%q after rejected calls", id, state)
+		}
+	}
+}
+
 func TestBudgetReserveReleaseSettle(t *testing.T) {
 	env := newEnv(t, nil)
 	ctx := context.Background()
diff --git a/internal/redisstore/store.go b/internal/redisstore/store.go
index fee6f07..061223c 100644
--- a/internal/redisstore/store.go
+++ b/internal/redisstore/store.go
@@ -13,6 +13,9 @@ import (
 // Outcome is the terminal state an attempt settles into.
 type Outcome string
 
+// Class A: terminal outcome values for attempt settlement.
+// source: https://github.com/GroepOnline/Smart-load-orchestra/blob/main/SPEC.md
+// checked: 2026-11-24
 const (
 	OutcomeSucceeded Outcome = "succeeded"
 	OutcomeFailed    Outcome = "failed"
@@ -79,7 +82,7 @@ func (s *Store) ClaimAttempt(ctx context.Context, poolID, sysID, attemptID strin
 	if leaseTTL < time.Millisecond {
 		return 0, 0, ErrBadInput
 	}
-	ctr, sys, att, leases, base, err := poolKeys(poolID, sysID, attemptID)
+	ctr, sys, att, leases, err := poolKeys(poolID, sysID, attemptID)
 	if err != nil {
 		return 0, 0, err
 	}
@@ -90,7 +93,6 @@ func (s *Store) ClaimAttempt(ctx context.Context, poolID, sysID, attemptID strin
 	if err != nil {
 		return 0, 0, err
 	}
-	_ = base
 	fence, err := int64At(reply, 0)
 	if err != nil {
 		return 0, 0, err
@@ -108,7 +110,7 @@ func (s *Store) RenewLease(ctx context.Context, poolID, sysID, attemptID string,
 	if leaseTTL < time.Millisecond {
 		return 0, ErrBadInput
 	}
-	_, sys, att, leases, _, err := poolKeys(poolID, sysID, attemptID)
+	_, sys, att, leases, err := poolKeys(poolID, sysID, attemptID)
 	if err != nil {
 		return 0, err
 	}
@@ -124,7 +126,7 @@ func (s *Store) RenewLease(ctx context.Context, poolID, sysID, attemptID string,
 
 // CompleteAttempt settles a held lease into a terminal outcome (fence-checked).
 func (s *Store) CompleteAttempt(ctx context.Context, poolID, sysID, attemptID string, fence int64, outcome Outcome, reason string, pin Pin) error {
-	ctr, sys, att, leases, _, err := poolKeys(poolID, sysID, attemptID)
+	ctr, sys, att, leases, err := poolKeys(poolID, sysID, attemptID)
 	if err != nil {
 		return err
 	}
@@ -136,7 +138,9 @@ func (s *Store) CompleteAttempt(ctx context.Context, poolID, sysID, attemptID st
 }
 
 // ReapExpiredLeases fences off leases expired at the clock's now and returns
-// the reconciled attempt ids.
+// the reconciled attempt ids. It reads up to batch expired members first and
+// declares each attempt key to the script, which re-checks every lease before
+// acting because a holder may renew or complete between the read and the write.
 func (s *Store) ReapExpiredLeases(ctx context.Context, poolID string, batch int, pin Pin) ([]string, error) {
 	if batch < 1 {
 		return nil, ErrBadInput
@@ -149,14 +153,27 @@ func (s *Store) ReapExpiredLeases(ctx context.Context, poolID string, batch int,
 	if err != nil {
 		return nil, err
 	}
-	base, err := PoolBase(poolID)
+	now := s.nowMs()
+	expired, err := s.pin.RangeByScore(ctx, leases, now, batch)
 	if err != nil {
 		return nil, err
 	}
-	reply, err := s.pin.Run(ctx, ReapExpiredLeases,
-		[]string{ctr, leases},
-		[]any{s.nowMs(), base, batch},
-		pin)
+	if len(expired) == 0 {
+		return []string{}, nil
+	}
+	keys := make([]string, 0, len(expired)+2)
+	keys = append(keys, ctr, leases)
+	args := make([]any, 0, len(expired)+1)
+	args = append(args, now)
+	for _, aid := range expired {
+		att, err := PoolAttemptKey(poolID, aid)
+		if err != nil {
+			return nil, fmt.Errorf("redisstore: lease member %q: %w", aid, err)
+		}
+		keys = append(keys, att)
+		args = append(args, aid)
+	}
+	reply, err := s.pin.Run(ctx, ReapExpiredLeases, keys, args, pin)
 	if err != nil {
 		return nil, err
 	}
@@ -269,7 +286,7 @@ func (s *Store) ReapExpiredReservations(ctx context.Context, budgetID string, ba
 	return int64Reply(reply)
 }
 
-func poolKeys(poolID, sysID, attemptID string) (ctr, sys, att, leases, base string, err error) {
+func poolKeys(poolID, sysID, attemptID string) (ctr, sys, att, leases string, err error) {
 	if ctr, err = PoolCtrKey(poolID); err != nil {
 		return
 	}
@@ -279,10 +296,7 @@ func poolKeys(poolID, sysID, attemptID string) (ctr, sys, att, leases, base stri
 	if att, err = PoolAttemptKey(poolID, attemptID); err != nil {
 		return
 	}
-	if leases, err = PoolLeasesKey(poolID); err != nil {
-		return
-	}
-	base, err = PoolBase(poolID)
+	leases, err = PoolLeasesKey(poolID)
 	return
 }
 
diff --git a/internal/redisstore/valkey_test.go b/internal/redisstore/valkey_test.go
index 333df2b..ebb5503 100644
--- a/internal/redisstore/valkey_test.go
+++ b/internal/redisstore/valkey_test.go
@@ -144,6 +144,42 @@ func TestRealValkey(t *testing.T) {
 	if err != nil || len(reaped) != 1 || reaped[0] != "a2" {
 		t.Fatalf("reap %v: %v", reaped, err)
 	}
+
+	// Lease re-check and key/ARGV shape checks in the real Lua text.
+	att3, _ := PoolAttemptKey("rv", "a3")
+	if err := client.HSet(ctx, att3, "state", "offered", "kind", "cd").Err(); err != nil {
+		t.Fatal(err)
+	}
+	if _, _, err := store.ClaimAttempt(ctx, "rv", "s1", "a3", time.Minute, Pin{}); err != nil {
+		t.Fatalf("claim a3: %v", err)
+	}
+	ctr, sys, _, leases, err := poolKeys("rv", "s1", "a3")
+	if err != nil {
+		t.Fatal(err)
+	}
+	now := clock.Now().UnixMilli()
+	live, err := store.pin.Run(ctx, ReapExpiredLeases, []string{ctr, leases, att3}, []any{now, "a3"}, Pin{})
+	if items, ok := live.([]interface{}); err != nil || !ok || len(items) != 0 {
+		t.Fatalf("reap of a live lease=%v err=%v, want none", live, err)
+	}
+	if got := client.HGet(ctx, att3, "state").Val(); got != "claimed" {
+		t.Fatalf("live lease state=%q, want claimed", got)
+	}
+	for name, call := range map[string]struct {
+		script *Script
+		keys   []string
+		args   []any
+	}{
+		"reap":     {ReapExpiredLeases, []string{ctr, leases, att3}, []any{now, "a9"}},
+		"claim":    {ClaimAttempt, []string{ctr, sys, att3, leases}, []any{now, 1000, "s1", "a9"}},
+		"renew":    {RenewLease, []string{sys, att3, leases}, []any{now, 1000, 1, "s9", "a3"}},
+		"complete": {CompleteAttempt, []string{ctr, att3, leases, sys}, []any{now, 1, "s1", "a9", "failed", ""}},
+	} {
+		if _, err := store.pin.Run(ctx, call.script, call.keys, call.args, Pin{}); !errors.Is(err, ErrBadInput) {
+			t.Fatalf("real %s shape mismatch err=%v, want ErrBadInput", name, err)
+		}
+	}
+
 	for _, id := range []string{"r2", "r3"} {
 		if _, _, err := store.BudgetReserve(ctx, "rb", id, 10, time.Second, Pin{}); err != nil {
 			t.Fatal(err)
diff --git a/tests/architecture_test.go b/tests/architecture_test.go
index 95158d3..12c21fd 100644
--- a/tests/architecture_test.go
+++ b/tests/architecture_test.go
@@ -116,7 +116,7 @@ func zeroHardcode(path string, file *ast.File) []string {
 }
 
 func classAPath(path string) bool {
-	for _, pkg := range []string{"runtime", "github", "storage", "webhook"} {
+	for _, pkg := range []string{"runtime", "github", "storage", "redisstore", "webhook"} {
 		if strings.Contains(path, "/internal/"+pkg+"/") {
 			return true
 		}
```
