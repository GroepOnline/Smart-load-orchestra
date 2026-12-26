package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type luaScriptLoader interface {
	ScriptLoad(ctx context.Context, script string) *redis.StringCmd
	Close() error
}

var openLuaScriptLoader = func(redisURL string) (luaScriptLoader, error) {
	opts, err := redis.ParseURL(redisURL)
	if err != nil {
		return nil, fmt.Errorf("parse redis url: %w", err)
	}
	return redis.NewClient(opts), nil
}

func allComposedLuaScripts() []*redisstore.Script {
	all := make([]*redisstore.Script, 0, len(redisstore.Scripts)+len(redisstore.ControlScripts))
	all = append(all, redisstore.Scripts...)
	all = append(all, redisstore.ControlScripts...)
	return all
}

func runLoadLuaScripts(args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("load-lua-scripts", stderr)
	redisURL := fs.String("redis-url", "", "Valkey/Redis URL for SCRIPT LOAD (defaults to VALKEY_URL or REDIS_URL)")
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
	if targetURL == "" {
		_, _ = fmt.Fprintln(stderr, "load-lua-scripts: specify --redis-url (or VALKEY_URL/REDIS_URL) or --write-dir")
		return 2
	}
	if err := loadComposedLuaScripts(targetURL, *timeout, stdout); err != nil {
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

func loadComposedLuaScripts(redisURL string, timeout time.Duration, stdout io.Writer) error {
	loader, err := openLuaScriptLoader(redisURL)
	if err != nil {
		return err
	}
	defer func() { _ = loader.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	for _, s := range allComposedLuaScripts() {
		sha, err := loader.ScriptLoad(ctx, s.Src).Result()
		if err != nil {
			return fmt.Errorf("SCRIPT LOAD %s: %w", s.Name, err)
		}
		if sha != s.SHA {
			return fmt.Errorf("SCRIPT LOAD %s: server SHA %s != embedded SHA %s", s.Name, sha, s.SHA)
		}
		if _, err := fmt.Fprintf(stdout, "%s  %s\n", sha, s.Name); err != nil {
			return err
		}
	}
	return nil
}
