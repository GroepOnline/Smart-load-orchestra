package redisstore

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type streamHelperSyncBuf struct {
	mu  sync.Mutex
	buf strings.Builder
}

func (b *streamHelperSyncBuf) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *streamHelperSyncBuf) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type fakeStreamCmdable struct {
	redis.Cmdable
	createErrs   []error
	createCalls  int
	createStarts []string
	readErrs     []error
	readStreams  []redis.XStream
	readCalls    int
	claimErrs    []error
	claimMsgs    []redis.XMessage
	claimNext    string
	claimCalls   int
	claimStarts  []string
	infoGroups   []redis.XInfoGroup
	infoErr      error
}

func (f *fakeStreamCmdable) XGroupCreateMkStream(ctx context.Context, _, _, start string) *redis.StatusCmd {
	cmd := redis.NewStatusCmd(ctx)
	f.createCalls++
	f.createStarts = append(f.createStarts, start)
	if len(f.createErrs) > 0 {
		err := f.createErrs[0]
		f.createErrs = f.createErrs[1:]
		if err != nil {
			cmd.SetErr(err)
			return cmd
		}
	}
	cmd.SetVal("OK")
	return cmd
}

func (f *fakeStreamCmdable) XReadGroup(ctx context.Context, _ *redis.XReadGroupArgs) *redis.XStreamSliceCmd {
	cmd := redis.NewXStreamSliceCmd(ctx)
	f.readCalls++
	if len(f.readErrs) > 0 {
		err := f.readErrs[0]
		f.readErrs = f.readErrs[1:]
		if err != nil {
			cmd.SetErr(err)
			return cmd
		}
	}
	cmd.SetVal(f.readStreams)
	return cmd
}

func (f *fakeStreamCmdable) XAutoClaim(ctx context.Context, a *redis.XAutoClaimArgs) *redis.XAutoClaimCmd {
	cmd := redis.NewXAutoClaimCmd(ctx)
	f.claimCalls++
	f.claimStarts = append(f.claimStarts, a.Start)
	if len(f.claimErrs) > 0 {
		err := f.claimErrs[0]
		f.claimErrs = f.claimErrs[1:]
		if err != nil {
			cmd.SetErr(err)
			return cmd
		}
	}
	cmd.SetVal(f.claimMsgs, f.claimNext)
	return cmd
}

func (f *fakeStreamCmdable) XInfoGroups(ctx context.Context, stream string) *redis.XInfoGroupsCmd {
	cmd := redis.NewXInfoGroupsCmd(ctx, stream)
	if f.infoErr != nil {
		cmd.SetErr(f.infoErr)
		return cmd
	}
	cmd.SetVal(f.infoGroups)
	return cmd
}

type fakeStreamSlots struct {
	SlotClientProvider
	cmd redis.Cmdable
	err error
}

func (s fakeStreamSlots) Cmdable(context.Context, string) (redis.Cmdable, error) {
	if s.err != nil {
		return nil, s.err
	}
	return s.cmd, nil
}

type fakeOutboxBridger struct {
	events     []domain.Event
	pendingErr error
	bridged    int64
	bridgeErr  error
	bridgeHit  bool
}

func (f *fakeOutboxBridger) Pending(context.Context, int64, string, int) ([]domain.Event, error) {
	if f.pendingErr != nil {
		return nil, f.pendingErr
	}
	return f.events, nil
}

func (f *fakeOutboxBridger) BridgeToStream(context.Context, int, []domain.Event, int64) (int64, error) {
	f.bridgeHit = true
	if f.bridgeErr != nil {
		return 0, f.bridgeErr
	}
	return f.bridged, nil
}

func TestStreamGroupErrorClassifiers(t *testing.T) {
	if !IsBusyGroupError(errors.New("BUSYGROUP Consumer Group name already exists")) {
		t.Fatal("expected BUSYGROUP match")
	}
	if IsBusyGroupError(nil) || IsBusyGroupError(errors.New("other")) {
		t.Fatal("unexpected BUSYGROUP match")
	}
	if !IsNoGroupError(errors.New("NOGROUP No such key")) {
		t.Fatal("expected NOGROUP match")
	}
	if IsNoGroupError(nil) || IsNoGroupError(errors.New("other")) {
		t.Fatal("unexpected NOGROUP match")
	}
}

func TestEnsureStreamGroupAndRecoverMissingGroup(t *testing.T) {
	ctx := context.Background()
	if err := EnsureStreamGroup(ctx, nil, "{ev:0}:stream", "g", "0"); !errors.Is(err, ErrBadInput) {
		t.Fatalf("nil cmdable err=%v, want ErrBadInput", err)
	}
	cmd := &fakeStreamCmdable{
		createErrs: []error{nil, errors.New("BUSYGROUP already exists"), errors.New("READONLY")},
	}
	if err := EnsureStreamGroup(ctx, cmd, "{ev:0}:stream", "g", "$"); err != nil {
		t.Fatalf("EnsureStreamGroup create: %v", err)
	}
	if err := EnsureStreamGroup(ctx, cmd, "{ev:0}:stream", "g", "$"); err != nil {
		t.Fatalf("EnsureStreamGroup BUSYGROUP: %v", err)
	}
	if err := EnsureStreamGroup(ctx, cmd, "{ev:0}:stream", "g", "$"); err == nil {
		t.Fatal("expected READONLY error")
	}

	var logs streamHelperSyncBuf
	errCause := errors.New("NOGROUP missing")
	recCmd := &fakeStreamCmdable{}
	err := RecoverMissingGroup(ctx, recCmd, StreamGroupRecovery{
		Logger:    slog.New(slog.NewTextHandler(&logs, nil)),
		Shard:     2,
		StreamKey: "{ev:2}:stream",
		Group:     "g",
		Op:        "xreadgroup",
		Cause:     errCause,
	})
	if err != nil {
		t.Fatalf("RecoverMissingGroup: %v", err)
	}
	if len(recCmd.createStarts) != 1 || recCmd.createStarts[0] != "0" {
		t.Fatalf("createStarts=%v, want [0]", recCmd.createStarts)
	}
	if !strings.Contains(logs.String(), "redisstore recreating missing stream consumer group") {
		t.Fatalf("missing default recovery log: %s", logs.String())
	}

	errCreate := errors.New("CLUSTERDOWN")
	failCmd := &fakeStreamCmdable{createErrs: []error{errCreate}}
	err = RecoverMissingGroup(ctx, failCmd, StreamGroupRecovery{
		StreamKey: "{ev:2}:stream",
		Group:     "g",
		Op:        "xautoclaim",
		Cause:     errCause,
	})
	if !errors.Is(err, errCreate) || !errors.Is(err, errCause) {
		t.Fatalf("expected joined errCreate + errCause, got %v", err)
	}
}

func TestReadShardGroupPaths(t *testing.T) {
	ctx := context.Background()
	base := ShardGroupReadArgs{
		Shard:     0,
		StreamKey: "{ev:0}:stream",
		Group:     "g",
		Consumer:  "c1",
		BatchSize: 10,
		Block:     time.Millisecond,
	}
	if _, _, err := ReadShardGroup(ctx, nil, base); !errors.Is(err, ErrBadInput) {
		t.Fatalf("nil cmdable err=%v, want ErrBadInput", err)
	}

	t.Run("success", func(t *testing.T) {
		cmd := &fakeStreamCmdable{readStreams: []redis.XStream{{Stream: "{ev:0}:stream", Messages: []redis.XMessage{{ID: "1-0"}}}}}
		streams, recovered, err := ReadShardGroup(ctx, cmd, base)
		if err != nil || recovered || len(streams) != 1 {
			t.Fatalf("got streams=%d recovered=%v err=%v", len(streams), recovered, err)
		}
	})

	t.Run("redis nil", func(t *testing.T) {
		cmd := &fakeStreamCmdable{readErrs: []error{redis.Nil}}
		_, recovered, err := ReadShardGroup(ctx, cmd, base)
		if !errors.Is(err, redis.Nil) || recovered {
			t.Fatalf("got recovered=%v err=%v, want redis.Nil", recovered, err)
		}
	})

	t.Run("nogroup recovers and retries", func(t *testing.T) {
		cmd := &fakeStreamCmdable{
			readErrs:    []error{errors.New("NOGROUP missing")},
			readStreams: []redis.XStream{{Stream: "{ev:0}:stream", Messages: []redis.XMessage{{ID: "2-0"}}}},
		}
		streams, recovered, err := ReadShardGroup(ctx, cmd, base)
		if err != nil || !recovered || len(streams) != 1 || cmd.createCalls != 1 || cmd.readCalls != 2 {
			t.Fatalf("streams=%d recovered=%v err=%v creates=%d reads=%d", len(streams), recovered, err, cmd.createCalls, cmd.readCalls)
		}
	})

	t.Run("nogroup recovers then redis nil", func(t *testing.T) {
		cmd := &fakeStreamCmdable{readErrs: []error{errors.New("NOGROUP missing"), redis.Nil}}
		_, recovered, err := ReadShardGroup(ctx, cmd, base)
		if !errors.Is(err, redis.Nil) || !recovered {
			t.Fatalf("got recovered=%v err=%v, want true + redis.Nil", recovered, err)
		}
	})

	t.Run("nogroup recreate fails", func(t *testing.T) {
		errCreate := errors.New("READONLY")
		errNoGroup := errors.New("NOGROUP missing")
		cmd := &fakeStreamCmdable{readErrs: []error{errNoGroup}, createErrs: []error{errCreate}}
		_, recovered, err := ReadShardGroup(ctx, cmd, base)
		if recovered || !errors.Is(err, errCreate) || !errors.Is(err, errNoGroup) || cmd.readCalls != 1 {
			t.Fatalf("recovered=%v err=%v reads=%d", recovered, err, cmd.readCalls)
		}
	})
}

func TestAutoClaimShardPaths(t *testing.T) {
	ctx := context.Background()
	base := AutoClaimShardArgs{
		Shard:     0,
		StreamKey: "{ev:0}:stream",
		Group:     "g",
		Consumer:  "c1",
		MinIdle:   time.Second,
		BatchSize: 10,
	}
	if _, _, _, err := AutoClaimShard(ctx, nil, base); !errors.Is(err, ErrBadInput) {
		t.Fatalf("nil cmdable err=%v, want ErrBadInput", err)
	}

	cmd := &fakeStreamCmdable{claimMsgs: []redis.XMessage{{ID: "1-0"}}, claimNext: "2-0"}
	msgs, next, recovered, err := AutoClaimShard(ctx, cmd, base)
	if err != nil || recovered || next != "2-0" || len(msgs) != 1 || cmd.claimStarts[0] != "0-0" {
		t.Fatalf("msgs=%d next=%q recovered=%v err=%v starts=%v", len(msgs), next, recovered, err, cmd.claimStarts)
	}

	nilCmd := &fakeStreamCmdable{claimErrs: []error{redis.Nil}}
	if _, _, recovered, err := AutoClaimShard(ctx, nilCmd, base); !errors.Is(err, redis.Nil) || recovered {
		t.Fatalf("got recovered=%v err=%v, want redis.Nil", recovered, err)
	}

	noGroupCmd := &fakeStreamCmdable{claimErrs: []error{errors.New("NOGROUP missing")}}
	msgs, next, recovered, err = AutoClaimShard(ctx, noGroupCmd, base)
	if err != nil || !recovered || next != "0-0" || len(msgs) != 0 {
		t.Fatalf("msgs=%d next=%q recovered=%v err=%v", len(msgs), next, recovered, err)
	}

	errCreate := errors.New("READONLY")
	failCmd := &fakeStreamCmdable{claimErrs: []error{errors.New("NOGROUP missing")}, createErrs: []error{errCreate}}
	if _, _, recovered, err := AutoClaimShard(ctx, failCmd, base); recovered || !errors.Is(err, errCreate) {
		t.Fatalf("recovered=%v err=%v, want false + errCreate", recovered, err)
	}
}

func TestBridgeOutboxShardAndShardStreamLag(t *testing.T) {
	ctx := context.Background()
	if _, err := BridgeOutboxShard(ctx, nil, 0, 10, 100); !errors.Is(err, ErrBadInput) {
		t.Fatalf("nil outbox err=%v, want ErrBadInput", err)
	}
	empty := &fakeOutboxBridger{}
	if n, err := BridgeOutboxShard(ctx, empty, 0, 10, 100); err != nil || n != 0 || empty.bridgeHit {
		t.Fatalf("empty bridge n=%d err=%v hit=%v", n, err, empty.bridgeHit)
	}
	okBridger := &fakeOutboxBridger{events: []domain.Event{{ID: "evt_1"}}, bridged: 1}
	if n, err := BridgeOutboxShard(ctx, okBridger, 0, 10, 100); err != nil || n != 1 {
		t.Fatalf("ok bridge n=%d err=%v", n, err)
	}
	errPending := errors.New("pending boom")
	if _, err := BridgeOutboxShard(ctx, &fakeOutboxBridger{pendingErr: errPending}, 0, 10, 100); !errors.Is(err, errPending) {
		t.Fatalf("pending err=%v", err)
	}
	errBridge := errors.New("bridge boom")
	if _, err := BridgeOutboxShard(ctx, &fakeOutboxBridger{events: []domain.Event{{ID: "evt_1"}}, bridgeErr: errBridge}, 0, 10, 100); !errors.Is(err, errBridge) {
		t.Fatalf("bridge err=%v", err)
	}

	if _, err := ShardStreamLag(ctx, nil, 0, "g"); !errors.Is(err, ErrBadInput) {
		t.Fatalf("nil slots err=%v, want ErrBadInput", err)
	}
	cmd := &fakeStreamCmdable{infoGroups: []redis.XInfoGroup{
		{Name: "other", Pending: 99, Lag: 99},
		{Name: "g", Pending: 3, Lag: 4},
	}}
	if lag, err := ShardStreamLag(ctx, fakeStreamSlots{cmd: cmd}, 0, "g"); err != nil || lag != 7 {
		t.Fatalf("lag=%d err=%v, want 7 nil", lag, err)
	}
	if _, err := ShardStreamLag(ctx, fakeStreamSlots{cmd: cmd}, 0, "missing"); err == nil {
		t.Fatal("expected missing group error")
	}
	errInfo := errors.New("xinfo boom")
	if _, err := ShardStreamLag(ctx, fakeStreamSlots{cmd: &fakeStreamCmdable{infoErr: errInfo}}, 0, "g"); !errors.Is(err, errInfo) {
		t.Fatalf("xinfo err=%v, want errInfo", err)
	}
}

func TestNewDrainContextAndStreamConfigValidation(t *testing.T) {
	parent, cancel := context.WithCancel(context.Background())
	drainCtx, stop := NewDrainContext(parent, 40*time.Millisecond)
	defer stop()

	if drainCtx.Err() != nil {
		t.Fatalf("drainCtx canceled before parent cancel: %v", drainCtx.Err())
	}
	cancel()
	if drainCtx.Err() != nil {
		t.Fatalf("drainCtx canceled immediately on parent cancel: %v", drainCtx.Err())
	}
	select {
	case <-drainCtx.Done():
	case <-time.After(time.Second):
		t.Fatal("drainCtx did not cancel after drain budget")
	}

	for _, valid := range []string{"relay", "chef-event-triggers", "worker_1:a.b", "worker-ü", "group-日本"} {
		if err := ValidateStreamToken("group", valid); err != nil {
			t.Fatalf("ValidateStreamToken(%q) failed: %v", valid, err)
		}
	}
	for _, invalid := range []string{"", " ", " a", "a ", "bad group", "bad\nname", "bad\x7fname", "bad\u0085name", "bad\u00a0name"} {
		if err := ValidateStreamToken("group", invalid); err == nil {
			t.Fatalf("ValidateStreamToken(%q) unexpectedly succeeded", invalid)
		}
	}
	if err := ValidateDurationMillisBounds(1, 1000, MaxDurationMillis); err != nil {
		t.Fatalf("ValidateDurationMillisBounds valid failed: %v", err)
	}
	if err := ValidateDurationMillisBounds(1, MaxDurationMillis+1); err == nil {
		t.Fatal("ValidateDurationMillisBounds accepted overflow")
	}
}
