package redisstore

import (
	"context"
	"fmt"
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

func (p Pin) validate() error {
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
}

// scriptConn is the connection surface a pinned run needs; *redis.Conn
// satisfies it and keeps EvalSha, ScriptLoad and WaitAOF on one socket.
type scriptConn interface {
	EvalSha(ctx context.Context, sha string, keys []string, args ...interface{}) *redis.Cmd
	Eval(ctx context.Context, script string, keys []string, args ...interface{}) *redis.Cmd
	ScriptLoad(ctx context.Context, script string) *redis.StringCmd
	WaitAOF(ctx context.Context, numLocal, numReplicas int, timeout time.Duration) *redis.IntSliceCmd
}

// StandalonePin is the DurabilityPin for a standalone Valkey/Redis.
type StandalonePin struct {
	client *redis.Client
}

// NewStandalonePin pins scripts through a standalone client connection.
func NewStandalonePin(client *redis.Client) *StandalonePin {
	return &StandalonePin{client: client}
}

// Run executes the script on a dedicated pooled connection, then WAITAOF on
// that same connection when the pin requires durability.
func (p *StandalonePin) Run(ctx context.Context, script *Script, keys []string, args []any, pin Pin) (any, error) {
	if err := pin.validate(); err != nil {
		return nil, err
	}
	if len(keys) == 0 {
		return nil, fmt.Errorf("%w: script %s needs a slot key", ErrPinConfig, script.Name)
	}
	conn := p.client.Conn()
	defer func() { _ = conn.Close() }()
	return runPinned(ctx, conn, script, keys, args, pin)
}

// MasterResolver resolves the master client for a key's slot;
// *redis.ClusterClient satisfies it.
type MasterResolver interface {
	MasterForKey(ctx context.Context, key string) (*redis.Client, error)
}

// ClusterPin is the DurabilityPin for a Valkey/Redis Cluster: it resolves the
// master for the key's slot, pins one of its connections, and runs the whole
// write + WAITAOF there.
type ClusterPin struct {
	resolver MasterResolver
}

// NewClusterPin pins scripts through the cluster's master for each key.
func NewClusterPin(cluster *redis.ClusterClient) *ClusterPin {
	return &ClusterPin{resolver: cluster}
}

// Run resolves the master for keys[0]'s slot and executes the script plus
// WAITAOF on one pinned master connection.
func (p *ClusterPin) Run(ctx context.Context, script *Script, keys []string, args []any, pin Pin) (any, error) {
	if err := pin.validate(); err != nil {
		return nil, err
	}
	if len(keys) == 0 {
		return nil, fmt.Errorf("%w: script %s needs a slot key", ErrPinConfig, script.Name)
	}
	master, err := p.resolver.MasterForKey(ctx, keys[0])
	if err != nil {
		return nil, fmt.Errorf("redisstore: resolve master for %q: %w", keys[0], err)
	}
	conn := master.Conn()
	defer func() { _ = conn.Close() }()
	return runPinned(ctx, conn, script, keys, args, pin)
}

// runPinned executes EVALSHA with a bounded NOSCRIPT reload, then enforces the
// WAITAOF pin on the same connection.
func runPinned(ctx context.Context, conn scriptConn, script *Script, keys []string, args []any, pin Pin) (any, error) {
	value, err := evalShaReload(ctx, conn, script, keys, args)
	if err != nil {
		return nil, translate(err)
	}
	if pin.Required() {
		acks, err := conn.WaitAOF(ctx, pin.Local, pin.Replicas, pin.Timeout).Result()
		if err != nil {
			return nil, fmt.Errorf("redisstore: WAITAOF after %s: %w", script.Name, err)
		}
		if len(acks) < 2 || acks[0] < int64(pin.Local) || acks[1] < int64(pin.Replicas) {
			return nil, fmt.Errorf("%w: WAITAOF acked %v, need local=%d replicas=%d",
				ErrDurabilityNotMet, acks, pin.Local, pin.Replicas)
		}
	}
	return value, nil
}

// evalShaReload runs EVALSHA; on NOSCRIPT it reloads the script (SCRIPT LOAD
// survives SCRIPT FLUSH) and retries exactly once.
func evalShaReload(ctx context.Context, conn scriptConn, script *Script, keys []string, args []any) (any, error) {
	res := conn.EvalSha(ctx, script.SHA, keys, args...)
	if err := res.Err(); err != nil {
		if !redis.HasErrorPrefix(err, "NOSCRIPT") {
			return nil, err
		}
		if _, loadErr := conn.ScriptLoad(ctx, script.Src).Result(); loadErr != nil {
			return nil, fmt.Errorf("redisstore: reload %s: %w", script.Name, loadErr)
		}
		res = conn.EvalSha(ctx, script.SHA, keys, args...)
		if err := res.Err(); err != nil {
			return nil, err
		}
	}
	return res.Val(), nil
}
