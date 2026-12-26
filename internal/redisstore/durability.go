package redisstore

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// Pin states how strongly a script write must persist before it is
// acknowledged. Values arrive through data config (Class C); the zero value
// means best-effort, no WAITAOF.
type Pin struct {
	Local    int           // WAITAOF numlocal acknowledgements required
	Replicas int           // WAITAOF replica acknowledgements required
	Timeout  time.Duration // WAITAOF timeout; required when the pin is set
}

// Required reports whether the write must wait for persistence.
func (p Pin) Required() bool { return p.Local > 0 || p.Replicas > 0 }

// Validate reports whether the WAITAOF target and timeout are well-formed.
func (p Pin) Validate() error {
	switch {
	case p.Local < 0 || p.Local > 1 || p.Replicas < 0:
		return fmt.Errorf("%w: invalid WAITAOF targets %d/%d", ErrPinConfig, p.Local, p.Replicas)
	case p.Required() && p.Timeout < time.Millisecond:
		return fmt.Errorf("%w: WAITAOF pin requires a timeout of at least 1ms", ErrPinConfig)
	}
	return nil
}

// DurabilityPin runs a single-slot script and, when the pin requires it,
// waits for local/replica AOF persistence on the same pinned connection.
// Callers must never pipeline the write: WAITAOF must observe the script
// write on its own connection.
type DurabilityPin interface {
	Run(ctx context.Context, script *Script, keys []string, args []any, pin Pin) (any, error)
	// RangeByScore reads up to limit members of the zset at key scored at most
	// maxScore, lowest first, from the same server the pin runs key's scripts on.
	RangeByScore(ctx context.Context, key string, maxScore int64, limit int) ([]string, error)
}

// scriptConn is the connection surface a pinned run needs; *redis.Conn
// satisfies it and keeps EvalSha, ScriptLoad and WaitAOF on one socket.
type scriptConn interface {
	EvalSha(ctx context.Context, sha string, keys []string, args ...interface{}) *redis.Cmd
	Eval(ctx context.Context, script string, keys []string, args ...interface{}) *redis.Cmd
	ScriptLoad(ctx context.Context, script string) *redis.StringCmd
	WaitAOF(ctx context.Context, numLocal, numReplicas int, timeout time.Duration) *redis.IntSliceCmd
}

type askingConn interface {
	scriptConn
	Do(ctx context.Context, args ...interface{}) *redis.Cmd
}

// StandalonePin is the DurabilityPin for a standalone Valkey/Redis.
type StandalonePin struct {
	client *redis.Client
}

// NewStandalonePin pins scripts through a standalone client connection.
func NewStandalonePin(client *redis.Client) *StandalonePin {
	return &StandalonePin{client: client}
}

func validateRunInputs(script *Script, keys []string, pin Pin) error {
	if err := pin.Validate(); err != nil {
		return err
	}
	if len(keys) == 0 {
		return fmt.Errorf("%w: script %s needs a slot key", ErrPinConfig, script.Name)
	}
	return AssertSameSlot(keys)
}

// Run executes the script on a dedicated pooled connection, then WAITAOF on
// that same connection when the pin requires durability.
func (p *StandalonePin) Run(ctx context.Context, script *Script, keys []string, args []any, pin Pin) (any, error) {
	if err := validateRunInputs(script, keys, pin); err != nil {
		return nil, err
	}
	conn := p.client.Conn()
	defer func() { _ = conn.Close() }()
	return runPinned(ctx, conn, script, keys, args, pin)
}

// RangeByScore reads expired zset members on the standalone server.
func (p *StandalonePin) RangeByScore(ctx context.Context, key string, maxScore int64, limit int) ([]string, error) {
	return rangeByScore(ctx, p.client, key, maxScore, limit)
}

// MasterResolver resolves the master client for a key's slot;
// *redis.ClusterClient satisfies it.
type MasterResolver interface {
	MasterForKey(ctx context.Context, key string) (*redis.Client, error)
}

// ClusterPin is the DurabilityPin for a Valkey/Redis Cluster: it routes reads
// through ClusterClient and pins one master connection for write + WAITAOF
// with bounded redirect and failover retries.
type ClusterPin struct {
	cluster        *redis.ClusterClient
	resolver       MasterResolver
	reload         func(context.Context)
	dialAddr       func(addr string) (*redis.Client, func() error, error)
	maxRedirectCap int
	backoff        func(attempt int) time.Duration
}

// NewClusterPin pins scripts through the cluster's master for each key.
func NewClusterPin(cluster *redis.ClusterClient) *ClusterPin {
	if cluster == nil {
		return &ClusterPin{}
	}
	return &ClusterPin{cluster: cluster, resolver: cluster}
}

// Run rejects keys spanning more than one slot, resolves the master for that
// slot and executes the script plus WAITAOF on one pinned master connection
// with bounded pre-execution redirect and failover retries.
func (p *ClusterPin) Run(ctx context.Context, script *Script, keys []string, args []any, pin Pin) (any, error) {
	if err := p.checkConfigured(); err != nil {
		return nil, err
	}
	if err := validateRunInputs(script, keys, pin); err != nil {
		return nil, err
	}
	maxAttempts := p.maxRedirects()
	var askAddr, movedAddr, lastAddr string
	for attempt := 0; attempt <= maxAttempts; attempt++ {
		target, cleanup, targetAddr, asking, err := p.resolveRunTarget(ctx, keys[0], askAddr, movedAddr, lastAddr)
		if err != nil {
			nextMoved, retry, retryErr := p.handleResolveFailure(ctx, keys[0], lastAddr, err, attempt, maxAttempts)
			if !retry {
				return nil, retryErr
			}
			askAddr, movedAddr = "", nextMoved
			continue
		}
		value, phase, runErr := runOnClient(ctx, target, script, keys, args, pin, asking)
		closeCleanup(cleanup)
		if runErr == nil {
			return value, nil
		}
		if phase == phaseWaitAOF {
			return nil, p.handleWaitAOFErr(ctx, runErr)
		}
		nextAsk, nextMoved, retry, waitErr := p.preparePreExecRetry(ctx, keys[0], targetAddr, runErr, attempt, maxAttempts)
		if !retry {
			return nil, waitErr
		}
		lastAddr, askAddr, movedAddr = targetAddr, nextAsk, nextMoved
	}
	return nil, fmt.Errorf("redisstore: cluster retries exhausted for %s", script.Name)
}

func (p *ClusterPin) checkConfigured() error {
	if p == nil || (p.cluster == nil && p.resolver == nil) {
		return fmt.Errorf("%w: nil cluster resolver", ErrPinConfig)
	}
	return nil
}

func closeCleanup(cleanup func() error) {
	if cleanup != nil {
		_ = cleanup()
	}
}

func (p *ClusterPin) handleResolveFailure(ctx context.Context, key, lastAddr string, err error, attempt, maxAttempts int) (string, bool, error) {
	if attempt < maxAttempts && ctx.Err() == nil && p.canReload() {
		if refreshed := p.refreshSlotMaster(ctx, key, lastAddr); refreshed != "" {
			return refreshed, true, nil
		}
		if sleepErr := sleepContext(ctx, p.retryBackoff(attempt)); sleepErr != nil {
			return "", false, sleepErr
		}
		return "", true, nil
	}
	return "", false, fmt.Errorf("redisstore: resolve master for %q: %w", key, err)
}

func (p *ClusterPin) handleWaitAOFErr(ctx context.Context, err error) error {
	if ctx.Err() == nil && isClusterReloadError(err) {
		p.reloadState(ctx)
	}
	return err
}

func (p *ClusterPin) preparePreExecRetry(ctx context.Context, key, targetAddr string, err error, attempt, maxAttempts int) (askAddr, movedAddr string, retry bool, finalErr error) {
	nextAsk, nextMoved, shouldRetry, wait := p.classifyPreExecRetry(ctx, key, targetAddr, err, attempt < maxAttempts)
	if !shouldRetry {
		return "", "", false, translate(err)
	}
	if wait {
		if sleepErr := sleepContext(ctx, p.retryBackoff(attempt)); sleepErr != nil {
			return "", "", false, sleepErr
		}
	}
	return nextAsk, nextMoved, true, nil
}

func (p *ClusterPin) resolveRunTarget(ctx context.Context, key, askAddr, movedAddr, lastAddr string) (*redis.Client, func() error, string, bool, error) {
	if askAddr != "" {
		client, cleanup, err := p.clientForAddr(nil, askAddr)
		return client, cleanup, askAddr, true, err
	}
	master, err := p.resolver.MasterForKey(ctx, key)
	if err != nil {
		if movedAddr != "" {
			client, cleanup, dialErr := p.clientForAddr(nil, movedAddr)
			if dialErr == nil {
				return client, cleanup, movedAddr, false, nil
			}
		}
		return nil, nil, "", false, err
	}
	masterAddr := master.Options().Addr
	// A redirect address is always newer than the possibly cached resolver
	// view: when they disagree, trust the redirect and dial it. The old
	// masterAddr == lastAddr guard could re-dial a stale primary forever
	// while the cluster client kept serving the old topology.
	if movedAddr != "" && movedAddr != masterAddr {
		client, cleanup, dialErr := p.clientForAddr(master, movedAddr)
		if dialErr != nil {
			return nil, nil, "", false, dialErr
		}
		return client, cleanup, movedAddr, false, nil
	}
	return master, nil, masterAddr, false, nil
}

func (p *ClusterPin) classifyPreExecRetry(ctx context.Context, key, targetAddr string, err error, canRetry bool) (askAddr, movedAddr string, retry, wait bool) {
	moved, ask, addr := parseRedirectError(err)
	if moved {
		p.reloadState(ctx)
		return "", addr, canRetry && ctx.Err() == nil, false
	}
	if ask {
		return addr, "", canRetry && ctx.Err() == nil, false
	}
	if isRetryableClusterError(err) {
		if canRetry && ctx.Err() == nil {
			if refreshed := p.refreshSlotMaster(ctx, key, targetAddr); refreshed != "" {
				return "", refreshed, true, false
			}
			return "", "", true, true
		}
		if ctx.Err() == nil {
			p.reloadState(ctx)
		}
		return "", "", false, false
	}
	if ctx.Err() == nil && isClusterReloadError(err) {
		p.reloadState(ctx)
	}
	return "", "", false, false
}

func runOnClient(ctx context.Context, client *redis.Client, script *Script, keys []string, args []any, pin Pin, asking bool) (any, runPhase, error) {
	conn := client.Conn()
	defer func() { _ = conn.Close() }()
	return runPinnedAttempt(ctx, conn, script, keys, args, pin, asking)
}

// RangeByScore reads expired zset members through ClusterClient so redirects
// and failovers are handled automatically.
func (p *ClusterPin) RangeByScore(ctx context.Context, key string, maxScore int64, limit int) ([]string, error) {
	if p == nil || (p.cluster == nil && p.resolver == nil) {
		return nil, fmt.Errorf("%w: nil cluster resolver", ErrPinConfig)
	}
	if p.cluster != nil {
		return rangeByScore(ctx, p.cluster, key, maxScore, limit)
	}
	master, err := p.resolver.MasterForKey(ctx, key)
	if err != nil {
		return nil, fmt.Errorf("redisstore: resolve master for %q: %w", key, err)
	}
	return rangeByScore(ctx, master, key, maxScore, limit)
}

func rangeByScore(ctx context.Context, c redis.Cmdable, key string, maxScore int64, limit int) ([]string, error) {
	if limit < 1 {
		return nil, ErrBadInput
	}
	members, err := c.ZRangeArgs(ctx, redis.ZRangeArgs{
		Key:     key,
		Start:   "-inf",
		Stop:    strconv.FormatInt(maxScore, 10),
		ByScore: true,
		Count:   int64(limit),
	}).Result()
	if err != nil {
		return nil, fmt.Errorf("redisstore: range %q: %w", key, err)
	}
	return members, nil
}

// runPinned executes EVALSHA with a bounded NOSCRIPT reload, then enforces the
// WAITAOF pin on the same connection.
func runPinned(ctx context.Context, conn scriptConn, script *Script, keys []string, args []any, pin Pin) (any, error) {
	value, _, err := runPinnedAttempt(ctx, conn, script, keys, args, pin, false)
	return value, err
}

func runPinnedAttempt(ctx context.Context, conn scriptConn, script *Script, keys []string, args []any, pin Pin, asking bool) (any, runPhase, error) {
	value, err := evalShaReloadAttempt(ctx, conn, script, keys, args, asking)
	if err != nil {
		return nil, phasePreExec, translate(err)
	}
	if pin.Required() {
		acks, err := conn.WaitAOF(ctx, pin.Local, pin.Replicas, pin.Timeout).Result()
		if err != nil {
			return nil, phaseWaitAOF, fmt.Errorf("redisstore: WAITAOF after %s: %w", script.Name, err)
		}
		if len(acks) < 2 || acks[0] < int64(pin.Local) || acks[1] < int64(pin.Replicas) {
			return nil, phaseWaitAOF, fmt.Errorf("%w: WAITAOF acked %v, need local=%d replicas=%d",
				ErrDurabilityNotMet, acks, pin.Local, pin.Replicas)
		}
	}
	return value, phasePreExec, nil
}

// evalShaReload runs EVALSHA; on NOSCRIPT it reloads the script (SCRIPT LOAD
// survives SCRIPT FLUSH) and retries exactly once.
func evalShaReload(ctx context.Context, conn scriptConn, script *Script, keys []string, args []any) (any, error) {
	return evalShaReloadAttempt(ctx, conn, script, keys, args, false)
}

func evalShaReloadAttempt(ctx context.Context, conn scriptConn, script *Script, keys []string, args []any, asking bool) (any, error) {
	if asking {
		if err := sendAsking(ctx, conn); err != nil {
			return nil, err
		}
	}
	res := conn.EvalSha(ctx, script.SHA, keys, args...)
	if err := res.Err(); err != nil {
		if !redis.HasErrorPrefix(err, "NOSCRIPT") {
			return nil, err
		}
		if _, loadErr := conn.ScriptLoad(ctx, script.Src).Result(); loadErr != nil {
			return nil, fmt.Errorf("redisstore: reload %s: %w", script.Name, loadErr)
		}
		if asking {
			if err := sendAsking(ctx, conn); err != nil {
				return nil, err
			}
		}
		res = conn.EvalSha(ctx, script.SHA, keys, args...)
		if err := res.Err(); err != nil {
			return nil, err
		}
	}
	return res.Val(), nil
}

func sendAsking(ctx context.Context, conn scriptConn) error {
	ac, ok := conn.(askingConn)
	if !ok {
		return fmt.Errorf("%w: connection does not support ASKING", ErrPinConfig)
	}
	return ac.Do(ctx, "ASKING").Err()
}
