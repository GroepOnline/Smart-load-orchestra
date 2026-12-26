package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type luaScriptTarget interface {
	ScriptLoad(ctx context.Context, script string) *redis.StringCmd
}

type luaScriptLoader interface {
	ForEachTarget(ctx context.Context, fn func(ctx context.Context, addr string, target luaScriptTarget) error) error
	Close() error
}

type standaloneLuaScriptLoader struct {
	addr   string
	client *redis.Client
}

func (l *standaloneLuaScriptLoader) ForEachTarget(ctx context.Context, fn func(ctx context.Context, addr string, target luaScriptTarget) error) error {
	return fn(ctx, l.addr, l.client)
}

func (l *standaloneLuaScriptLoader) Close() error {
	return l.client.Close()
}

type clusterLuaScriptLoader struct {
	client *redis.ClusterClient
}

func (l *clusterLuaScriptLoader) ForEachTarget(ctx context.Context, fn func(ctx context.Context, addr string, target luaScriptTarget) error) error {
	return l.client.ForEachMaster(ctx, func(ctx context.Context, master *redis.Client) error {
		return fn(ctx, master.Options().Addr, master)
	})
}

func (l *clusterLuaScriptLoader) Close() error {
	return l.client.Close()
}

var openLuaScriptLoader = func(redisURL string, cluster bool) (luaScriptLoader, error) {
	if cluster {
		opts, err := redis.ParseClusterURL(redisURL)
		if err != nil {
			return nil, fmt.Errorf("parse redis cluster url: %w", err)
		}
		return &clusterLuaScriptLoader{client: redis.NewClusterClient(opts)}, nil
	}
	opts, err := redis.ParseURL(redisURL)
	if err != nil {
		return nil, fmt.Errorf("parse redis url: %w", err)
	}
	return &standaloneLuaScriptLoader{addr: opts.Addr, client: redis.NewClient(opts)}, nil
}

func allComposedLuaScripts() []*redisstore.Script {
	all := make([]*redisstore.Script, 0, len(redisstore.Scripts)+len(redisstore.ControlScripts))
	all = append(all, redisstore.Scripts...)
	all = append(all, redisstore.ControlScripts...)
	return all
}

func parseTargetURLs(raw string, cluster bool) []string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil
	}
	if cluster {
		return []string{trimmed}
	}
	var urls []string
	for _, part := range strings.Split(trimmed, ",") {
		if part = strings.TrimSpace(part); part != "" {
			urls = append(urls, part)
		}
	}
	return urls
}

func runLoadLuaScripts(args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("load-lua-scripts", stderr)
	redisURL := fs.String("redis-url", "", "Valkey/Redis URL for SCRIPT LOAD (defaults to VALKEY_URL or REDIS_URL); accepts comma-separated node URLs in standalone mode")
	cluster := fs.Bool("cluster", false, "Connect in Valkey/Redis Cluster mode and SCRIPT LOAD onto every primary shard")
	writeDir := fs.String("write-dir", "", "Write composed <name>.lua files to this directory instead of connecting")
	timeout := fs.Duration("timeout", 30*time.Second, "Timeout for Valkey SCRIPT LOAD operations")
	if rc, ok := parseFlags(fs, args); !ok {
		return rc
	}
	if fs.NArg() != 0 {
		_, _ = fmt.Fprintf(stderr, "load-lua-scripts: unexpected arguments: %v\n", fs.Args())
		return 2
	}
	if *writeDir != "" {
		if err := writeComposedLuaScripts(*writeDir, stdout); err != nil {
			_, _ = fmt.Fprintf(stderr, "load-lua-scripts: %v\n", err)
			return 1
		}
		return 0
	}
	targetURL := strings.TrimSpace(*redisURL)
	if targetURL == "" {
		targetURL = strings.TrimSpace(os.Getenv("VALKEY_URL"))
	}
	if targetURL == "" {
		targetURL = strings.TrimSpace(os.Getenv("REDIS_URL"))
	}
	targetURLs := parseTargetURLs(targetURL, *cluster)
	if len(targetURLs) == 0 {
		_, _ = fmt.Fprintln(stderr, "load-lua-scripts: specify --redis-url (or VALKEY_URL/REDIS_URL) or --write-dir")
		return 2
	}
	if err := loadComposedLuaScripts(targetURLs, *cluster, *timeout, stdout); err != nil {
		_, _ = fmt.Fprintf(stderr, "load-lua-scripts: %v\n", err)
		return 1
	}
	return 0
}

func writeComposedLuaScripts(dir string, stdout io.Writer) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("create output dir %s: %w", dir, err)
	}
	for _, s := range allComposedLuaScripts() {
		dst := filepath.Join(dir, s.Name+".lua")
		if err := os.WriteFile(dst, []byte(s.Src), 0o644); err != nil {
			return fmt.Errorf("write %s: %w", dst, err)
		}
		if _, err := fmt.Fprintf(stdout, "%s  %s\n", s.SHA, s.Name); err != nil {
			return err
		}
	}
	return nil
}

func loadComposedLuaScripts(targetURLs []string, cluster bool, timeout time.Duration, stdout io.Writer) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	scripts := allComposedLuaScripts()
	var outMu sync.Mutex
	for _, redisURL := range targetURLs {
		if err := loadScriptsForEndpoint(ctx, redisURL, cluster, scripts, stdout, &outMu); err != nil {
			return err
		}
	}
	return nil
}

func loadScriptsForEndpoint(ctx context.Context, redisURL string, cluster bool, scripts []*redisstore.Script, stdout io.Writer, outMu *sync.Mutex) error {
	loader, err := openLuaScriptLoader(redisURL, cluster)
	if err != nil {
		return err
	}
	defer func() { _ = loader.Close() }()

	var targets atomic.Int64
	err = loader.ForEachTarget(ctx, func(ctx context.Context, addr string, target luaScriptTarget) error {
		targets.Add(1)
		return loadScriptsOnTarget(ctx, addr, target, scripts, stdout, outMu)
	})
	if err != nil {
		return err
	}
	if targets.Load() == 0 {
		return fmt.Errorf("no Valkey target nodes discovered")
	}
	return nil
}

func loadScriptsOnTarget(ctx context.Context, addr string, target luaScriptTarget, scripts []*redisstore.Script, stdout io.Writer, outMu *sync.Mutex) error {
	for _, s := range scripts {
		sha, err := target.ScriptLoad(ctx, s.Src).Result()
		if err != nil {
			if addr != "" {
				return fmt.Errorf("SCRIPT LOAD %s on %s: %w", s.Name, addr, err)
			}
			return fmt.Errorf("SCRIPT LOAD %s: %w", s.Name, err)
		}
		if sha != s.SHA {
			return fmt.Errorf("SCRIPT LOAD %s: server SHA %s != embedded SHA %s", s.Name, sha, s.SHA)
		}
		outMu.Lock()
		var writeErr error
		if addr != "" {
			_, writeErr = fmt.Fprintf(stdout, "%s  %s  %s\n", addr, sha, s.Name)
		} else {
			_, writeErr = fmt.Fprintf(stdout, "%s  %s\n", sha, s.Name)
		}
		outMu.Unlock()
		if writeErr != nil {
			return writeErr
		}
	}
	return nil
}
