package authstore

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/lestrrat-go/jwx/v4/jwa"
	"github.com/lestrrat-go/jwx/v4/jwk"
	"github.com/lestrrat-go/jwx/v4/jws"
	"github.com/lestrrat-go/jwx/v4/jwt"
	"github.com/redis/go-redis/v9"
)

type fakeStreamEntry struct {
	id     string
	fields []string
}

type fakeRevocationValkey struct {
	mu             sync.Mutex
	epoch          int64
	streamSeq      int64
	changes        []fakeStreamEntry
	disableStream  bool
	subjects       map[string]string
	resumed        map[string]string
	jtis           map[string]string
	webhooks       map[string]time.Time
	now            func() time.Time
	failRun        error
	failRead       error
	failSet        error
	onXRange       func(call int) error
	onHGetAll      func(key string)
	lastPin        redisstore.Pin
	hgetallCount   int
	xrangeCount    int
	xrevrangeCount int
	bytesSent      int64
	ln             net.Listener
	client         *redis.Client
}

func newFakeRevocationValkey(t *testing.T, now func() time.Time) *fakeRevocationValkey {
	t.Helper()
	if now == nil {
		now = time.Now
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	f := &fakeRevocationValkey{
		subjects: map[string]string{},
		resumed:  map[string]string{},
		jtis:     map[string]string{},
		webhooks: map[string]time.Time{},
		now:      now,
		ln:       ln,
	}
	go f.serve()
	f.client = redis.NewClient(&redis.Options{Addr: ln.Addr().String(), MaxRetries: 0})
	t.Cleanup(func() {
		_ = f.client.Close()
		_ = ln.Close()
	})
	return f
}

func (f *fakeRevocationValkey) serve() {
	for {
		conn, err := f.ln.Accept()
		if err != nil {
			return
		}
		go f.handleConn(conn)
	}
}

func (f *fakeRevocationValkey) handleConn(conn net.Conn) {
	defer func() { _ = conn.Close() }()
	r := bufio.NewReader(conn)
	for {
		cmd, err := readTestRESP(r)
		if err != nil || len(cmd) == 0 {
			return
		}
		f.dispatchRESP(conn, cmd)
	}
}

func (f *fakeRevocationValkey) dispatchRESP(conn net.Conn, cmd []string) {
	switch strings.ToUpper(cmd[0]) {
	case "HELLO", "CLIENT":
		_, _ = conn.Write([]byte("-ERR unknown command\r\n"))
	case "GET":
		f.mu.Lock()
		failErr := f.failRead
		epoch := f.epoch
		f.mu.Unlock()
		if failErr != nil {
			_, _ = conn.Write([]byte("-ERR " + failErr.Error() + "\r\n"))
			return
		}
		if cmd[1] == RevocationEpochKey && epoch > 0 {
			s := strconv.FormatInt(epoch, 10)
			_, _ = fmt.Fprintf(conn, "$%d\r\n%s\r\n", len(s), s)
			return
		}
		_, _ = conn.Write([]byte("$-1\r\n"))
	case "HGETALL":
		f.mu.Lock()
		failErr := f.failRead
		onHGetAll := f.onHGetAll
		f.hgetallCount++
		var src map[string]string
		switch cmd[1] {
		case RevocationSubjectsKey:
			src = f.subjects
		case RevocationResumedKey:
			src = f.resumed
		case RevocationJTIsKey:
			src = f.jtis
		}
		pairs := make([]string, 0, len(src)*2)
		for k, v := range src {
			pairs = append(pairs, k, v)
		}
		f.mu.Unlock()
		if onHGetAll != nil {
			onHGetAll(cmd[1])
		}
		if failErr != nil {
			_, _ = conn.Write([]byte("-ERR " + failErr.Error() + "\r\n"))
			return
		}
		var b strings.Builder
		fmt.Fprintf(&b, "*%d\r\n", len(pairs))
		for _, item := range pairs {
			fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(item), item)
		}
		resp := b.String()
		f.mu.Lock()
		f.bytesSent += int64(len(resp))
		f.mu.Unlock()
		_, _ = conn.Write([]byte(resp))
	case "XREVRANGE":
		f.handleXRevRange(conn, cmd)
	case "XRANGE":
		f.handleXRange(conn, cmd)
	case "SET":
		f.mu.Lock()
		failErr := f.failSet
		now := f.now()
		f.mu.Unlock()
		if failErr != nil {
			_, _ = conn.Write([]byte("-ERR " + failErr.Error() + "\r\n"))
			return
		}
		nx := false
		ttl := 10 * time.Minute
		for i := 3; i < len(cmd); i++ {
			if strings.EqualFold(cmd[i], "NX") {
				nx = true
			}
			if strings.EqualFold(cmd[i], "PX") && i+1 < len(cmd) {
				if ms, err := strconv.ParseInt(cmd[i+1], 10, 64); err == nil && ms > 0 {
					ttl = time.Duration(ms) * time.Millisecond
				}
			}
		}
		f.mu.Lock()
		if exp, exists := f.webhooks[cmd[1]]; nx && exists && now.Before(exp) {
			f.mu.Unlock()
			_, _ = conn.Write([]byte("$-1\r\n"))
			return
		}
		f.webhooks[cmd[1]] = now.Add(ttl)
		f.mu.Unlock()
		_, _ = conn.Write([]byte("+OK\r\n"))
	case "DEL":
		f.mu.Lock()
		deleted := 0
		for _, k := range cmd[1:] {
			if _, ok := f.webhooks[k]; ok {
				delete(f.webhooks, k)
				deleted++
			}
		}
		f.mu.Unlock()
		_, _ = fmt.Fprintf(conn, ":%d\r\n", deleted)
	default:
		_, _ = conn.Write([]byte("+OK\r\n"))
	}
}

func (f *fakeRevocationValkey) Cmdable(_ context.Context, _ string) (redis.Cmdable, error) {
	f.mu.Lock()
	err := f.failRead
	f.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return f.client, nil
}

func (f *fakeRevocationValkey) RangeByScore(_ context.Context, _ string, _ int64, _ int) ([]string, error) {
	return nil, nil
}

func (f *fakeRevocationValkey) ScanSlot(_ context.Context, _, _ string, _ int64) ([]string, error) {
	return nil, nil
}

func (f *fakeRevocationValkey) Run(_ context.Context, script *redisstore.Script, keys []string, args []any, pin redisstore.Pin) (any, error) {
	if err := redisstore.AssertSameSlot(keys); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failRun != nil {
		return nil, f.failRun
	}
	f.lastPin = pin
	switch script.Name {
	case "auth_revocation_revoke_subject":
		return f.runRevokeSubjectLocked(args)
	case "auth_revocation_unrevoke_subject":
		return f.runUnrevokeSubjectLocked(args)
	case "auth_revocation_revoke_jti":
		return f.runRevokeJTILocked(args)
	default:
		return nil, fmt.Errorf("unexpected script %s", script.Name)
	}
}

func (f *fakeRevocationValkey) runRevokeSubjectLocked(args []any) (any, error) {
	now := time.UnixMilli(args[0].(int64)).UTC()
	exp := time.UnixMilli(args[1].(int64)).UTC()
	evSec, evNsec := args[2].(int64), args[3].(int64)
	var ev time.Time
	if evSec != 0 || evNsec != 0 {
		ev = time.Unix(evSec, evNsec).UTC()
	}
	prevSubs := cloneStringMap(f.subjects)
	prevJTIs := cloneStringMap(f.jtis)
	tmp := f.snapshotFakeStateLocked(args[4].(int), now)
	sub := args[5].(string)
	revoked, ok := tmp.revokeSubjectAt(sub, exp.Sub(now), ev)
	if !ok {
		return []any{int64(0), int64(0), f.epoch}, nil
	}
	if !revoked {
		return []any{int64(0), int64(1), f.epoch}, nil
	}
	f.syncFromFakeStateLocked(tmp)
	f.epoch++
	if !f.disableStream {
		entry := tmp.subjects[sub]
		s, n := encodeEventTimestamp(entry.EventAt)
		fields := []string{
			"ep", strconv.FormatInt(f.epoch, 10),
			"op", string(auth.RevocationOpSubjectSet),
			"k", sub,
			"exp", strconv.FormatInt(entry.ExpiresAt.UnixMilli(), 10),
			"es", strconv.FormatInt(s, 10),
			"en", strconv.FormatInt(n, 10),
		}
		if ek, et := diffEvicted(prevSubs, f.subjects, prevJTIs, f.jtis, now); ek != "" {
			fields = append(fields, "ek", ek, "et", et)
		}
		f.appendChangeLocked(fields, intArg(args, 6, auth.DefaultRevocationChangesMaxLen))
	}
	return []any{int64(1), int64(1), f.epoch}, nil
}

func (f *fakeRevocationValkey) runUnrevokeSubjectLocked(args []any) (any, error) {
	now := time.UnixMilli(args[0].(int64)).UTC()
	ttl := time.Duration(args[1].(int64)) * time.Millisecond
	evSec, evNsec := args[2].(int64), args[3].(int64)
	var ev time.Time
	if evSec != 0 || evNsec != 0 {
		ev = time.Unix(evSec, evNsec).UTC()
	}
	prevRes := cloneStringMap(f.resumed)
	tmp := f.snapshotFakeStateLocked(args[4].(int), now)
	sub := args[5].(string)
	cleared, ok := tmp.unrevokeSubjectAt(sub, ttl, ev)
	if !ok {
		return []any{int64(0), int64(0), f.epoch}, nil
	}
	f.syncFromFakeStateLocked(tmp)
	f.epoch++
	if !f.disableStream {
		clStr := "0"
		if cleared {
			clStr = "1"
		}
		fields := []string{
			"ep", strconv.FormatInt(f.epoch, 10),
			"op", string(auth.RevocationOpSubjectDel),
			"k", sub,
			"cl", clStr,
			"es", strconv.FormatInt(evSec, 10),
			"en", strconv.FormatInt(evNsec, 10),
		}
		if resEntry, exists := tmp.resumedAt[sub]; exists {
			rs, rn := encodeEventTimestamp(resEntry.EventAt)
			fields = append(fields,
				"rexp", strconv.FormatInt(resEntry.ExpiresAt.UnixMilli(), 10),
				"res", strconv.FormatInt(rs, 10),
				"ren", strconv.FormatInt(rn, 10),
			)
		}
		for k := range prevRes {
			if _, still := f.resumed[k]; !still && k != sub {
				fields = append(fields, "ek", k, "et", "res")
				break
			}
		}
		f.appendChangeLocked(fields, intArg(args, 6, auth.DefaultRevocationChangesMaxLen))
	}
	clearedInt := int64(0)
	if cleared {
		clearedInt = 1
	}
	return []any{clearedInt, int64(1), f.epoch}, nil
}

func (f *fakeRevocationValkey) runRevokeJTILocked(args []any) (any, error) {
	now := time.UnixMilli(args[0].(int64)).UTC()
	exp := time.UnixMilli(args[1].(int64)).UTC()
	prevJTIs := cloneStringMap(f.jtis)
	tmp := f.snapshotFakeStateLocked(args[2].(int), now)
	jti := args[3].(string)
	if !tmp.revokeJTI(jti, exp.Sub(now)) {
		return []any{int64(0), f.epoch}, nil
	}
	f.syncFromFakeStateLocked(tmp)
	f.epoch++
	if !f.disableStream {
		fields := []string{
			"ep", strconv.FormatInt(f.epoch, 10),
			"op", string(auth.RevocationOpJTISet),
			"k", jti,
			"exp", strconv.FormatInt(tmp.jtis[jti].UnixMilli(), 10),
		}
		for k := range prevJTIs {
			if _, still := f.jtis[k]; !still && k != jti {
				fields = append(fields, "ek", k, "et", "jti")
				break
			}
		}
		f.appendChangeLocked(fields, intArg(args, 4, auth.DefaultRevocationChangesMaxLen))
	}
	return []any{int64(1), f.epoch}, nil
}

type fakeDenylistState struct {
	maxEntries int
	now        time.Time
	subjects   map[string]auth.SubjectRevocationEntry
	resumedAt  map[string]auth.SubjectRevocationEntry
	jtis       map[string]time.Time
}

func (d *fakeDenylistState) prune() {
	for k, e := range d.subjects {
		if !d.now.Before(e.ExpiresAt) {
			delete(d.subjects, k)
		}
	}
	for k, e := range d.resumedAt {
		if !d.now.Before(e.ExpiresAt) {
			delete(d.resumedAt, k)
		}
	}
	for k, exp := range d.jtis {
		if !d.now.Before(exp) {
			delete(d.jtis, k)
		}
	}
}

func (d *fakeDenylistState) revokeSubjectAt(sub string, ttl time.Duration, eventAt time.Time) (bool, bool) {
	if sub == "" || ttl <= 0 {
		return false, false
	}
	d.prune()
	exp := d.now.Add(ttl)
	if resumed, exists := d.resumedAt[sub]; exists && !eventAt.IsZero() && !resumed.EventAt.IsZero() && eventAt.Before(resumed.EventAt) {
		return false, true
	}
	if prev, exists := d.subjects[sub]; exists {
		if exp.After(prev.ExpiresAt) {
			prev.ExpiresAt = exp
		}
		if eventAt.After(prev.EventAt) {
			prev.EventAt = eventAt
		}
		d.subjects[sub] = prev
		delete(d.resumedAt, sub)
		return true, true
	}
	if len(d.subjects)+len(d.jtis) >= d.maxEntries {
		isSub, minKey, minExp, ok := d.earliestExpiry()
		if !ok || !exp.After(minExp) {
			return false, false
		}
		if isSub {
			delete(d.subjects, minKey)
		} else {
			delete(d.jtis, minKey)
		}
	}
	d.subjects[sub] = auth.SubjectRevocationEntry{ExpiresAt: exp, EventAt: eventAt}
	delete(d.resumedAt, sub)
	return true, true
}

func (d *fakeDenylistState) unrevokeSubjectAt(sub string, ttl time.Duration, eventAt time.Time) (bool, bool) {
	if sub == "" {
		return false, false
	}
	d.prune()
	entry, exists := d.subjects[sub]
	if exists && !eventAt.IsZero() && !entry.EventAt.IsZero() && eventAt.Before(entry.EventAt) {
		return false, true
	}
	if !eventAt.IsZero() {
		watermarkExp := entry.ExpiresAt
		if ttl > 0 {
			if cand := d.now.Add(ttl); cand.After(watermarkExp) {
				watermarkExp = cand
			}
		}
		if watermarkExp.After(d.now) && !d.recordResume(sub, watermarkExp, eventAt) {
			return false, false
		}
	}
	if exists {
		delete(d.subjects, sub)
	}
	return exists, true
}

func (d *fakeDenylistState) recordResume(sub string, exp, eventAt time.Time) bool {
	if prev, exists := d.resumedAt[sub]; exists {
		if eventAt.Before(prev.EventAt) {
			return true
		}
		if exp.After(prev.ExpiresAt) {
			prev.ExpiresAt = exp
		}
		if eventAt.After(prev.EventAt) {
			prev.EventAt = eventAt
		}
		d.resumedAt[sub] = prev
		return true
	}
	if len(d.resumedAt) >= d.maxEntries {
		minKey, minExp, ok := earliestSubjectEntry(d.resumedAt)
		if !ok || !exp.After(minExp) {
			return false
		}
		delete(d.resumedAt, minKey)
	}
	d.resumedAt[sub] = auth.SubjectRevocationEntry{ExpiresAt: exp, EventAt: eventAt}
	return true
}

func (d *fakeDenylistState) revokeJTI(jti string, ttl time.Duration) bool {
	if jti == "" || ttl <= 0 {
		return false
	}
	d.prune()
	exp := d.now.Add(ttl)
	if prev, ok := d.jtis[jti]; ok {
		if exp.After(prev) {
			d.jtis[jti] = exp
		}
		return true
	}
	if len(d.subjects)+len(d.jtis) >= d.maxEntries {
		minKey, minExp, ok := earliestTimeMap(d.jtis)
		if !ok || !exp.After(minExp) {
			return false
		}
		delete(d.jtis, minKey)
	}
	d.jtis[jti] = exp
	return true
}

func (d *fakeDenylistState) earliestExpiry() (bool, string, time.Time, bool) {
	subKey, subExp, subOK := earliestSubjectEntry(d.subjects)
	jtiKey, jtiExp, jtiOK := earliestTimeMap(d.jtis)
	if !subOK && !jtiOK {
		return false, "", time.Time{}, false
	}
	if !subOK || (jtiOK && !jtiExp.After(subExp)) {
		return false, jtiKey, jtiExp, true
	}
	return true, subKey, subExp, true
}

func earliestSubjectEntry(m map[string]auth.SubjectRevocationEntry) (string, time.Time, bool) {
	var (
		found bool
		key   string
		minT  time.Time
	)
	for k, e := range m {
		if !found || e.ExpiresAt.Before(minT) {
			found, key, minT = true, k, e.ExpiresAt
		}
	}
	return key, minT, found
}

func earliestTimeMap(m map[string]time.Time) (string, time.Time, bool) {
	var (
		found bool
		key   string
		minT  time.Time
	)
	for k, exp := range m {
		if !found || exp.Before(minT) {
			found, key, minT = true, k, exp
		}
	}
	return key, minT, found
}

func (f *fakeRevocationValkey) snapshotFakeStateLocked(maxEntries int, now time.Time) *fakeDenylistState {
	if maxEntries <= 0 {
		maxEntries = auth.DefaultDenylistMaxEntries
	}
	return &fakeDenylistState{
		maxEntries: maxEntries,
		now:        now,
		subjects:   decodeSubjectMap(f.subjects, now),
		resumedAt:  decodeSubjectMap(f.resumed, now),
		jtis:       decodeJTIMap(f.jtis, now),
	}
}

func (f *fakeRevocationValkey) syncFromFakeStateLocked(d *fakeDenylistState) {
	f.subjects = make(map[string]string, len(d.subjects))
	for sub, entry := range d.subjects {
		sec, nsec := encodeEventTimestamp(entry.EventAt)
		f.subjects[sub] = fmt.Sprintf("%d:%d:%d", entry.ExpiresAt.UnixMilli(), sec, nsec)
	}
	f.resumed = make(map[string]string, len(d.resumedAt))
	for sub, entry := range d.resumedAt {
		sec, nsec := encodeEventTimestamp(entry.EventAt)
		f.resumed[sub] = fmt.Sprintf("%d:%d:%d", entry.ExpiresAt.UnixMilli(), sec, nsec)
	}
	f.jtis = make(map[string]string, len(d.jtis))
	for jti, exp := range d.jtis {
		f.jtis[jti] = strconv.FormatInt(exp.UnixMilli(), 10)
	}
}

func newTestJWTKeyAndVerifier(t *testing.T, denylist *auth.RevocationDenylist, now func() time.Time) (jwk.Key, *auth.Verifier) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	privKey, err := jwk.Import[jwk.Key](priv)
	if err != nil {
		t.Fatal(err)
	}
	_ = privKey.Set(jwk.KeyIDKey, "k1")
	_ = privKey.Set(jwk.AlgorithmKey, jwa.ES256())
	pubKey, err := privKey.PublicKey()
	if err != nil {
		t.Fatal(err)
	}
	set := jwk.NewSet()
	if err := set.AddKey(pubKey); err != nil {
		t.Fatal(err)
	}
	v, err := auth.NewVerifier(
		auth.KeySetSourceFunc(func(context.Context) (jwk.Set, error) { return set, nil }),
		auth.VerifierConfig{
			Issuer:             "https://auth.chefgroep.online",
			Audience:           "https://orchestra.chefgroep.online",
			MaxTokenTTL:        10 * time.Minute,
			KeyRefresh:         5 * time.Minute,
			MinRefreshInterval: time.Second,
			Denylist:           denylist,
			Now:                now,
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	return privKey, v
}

func signTestJWT(t *testing.T, privKey jwk.Key, sub, jti, sid string, now time.Time) string {
	t.Helper()
	b := jwt.NewBuilder().
		Issuer("https://auth.chefgroep.online").
		Audience([]string{"https://orchestra.chefgroep.online"}).
		Subject(sub).
		JwtID(jti).
		IssuedAt(now).
		Expiration(now.Add(5 * time.Minute))
	if sid != "" {
		b = b.Claim("sid", sid)
	}
	tok, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	hdrs := jws.NewHeaders()
	_ = hdrs.Set(jws.KeyIDKey, "k1")
	signed, err := jwt.Sign(tok, jwt.WithKey(jwa.ES256(), privKey, jws.WithProtectedHeaders(hdrs)))
	if err != nil {
		t.Fatal(err)
	}
	return string(signed)
}
