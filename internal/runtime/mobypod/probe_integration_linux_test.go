//go:build integration && linux

package mobypod_test

import (
	"archive/tar"
	"bytes"
	"context"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/runtime"
	"github.com/GroepOnline/Smart-load-orchestra/internal/runtime/mobypod"
	"github.com/GroepOnline/Smart-load-orchestra/internal/runtime/mobysidecar"
	"github.com/GroepOnline/Smart-load-orchestra/internal/sidecar"
	"github.com/moby/moby/client"
)

const testScratchToolSrc = `package main

import (
	"flag"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	if len(os.Args) < 2 {
		os.Exit(2)
	}
	switch os.Args[1] {
	case "pause":
		ch := make(chan os.Signal, 1)
		signal.Notify(ch, syscall.SIGINT, syscall.SIGTERM)
		<-ch
	case "listen":
		fs := flag.NewFlagSet("listen", flag.ExitOnError)
		addr := fs.String("addr", "127.0.0.1:18080", "listen addr")
		_ = fs.Parse(os.Args[2:])
		ln, err := net.Listen("tcp", *addr)
		if err != nil {
			os.Exit(1)
		}
		defer ln.Close()
		go func() {
			for {
				c, err := ln.Accept()
				if err != nil {
					return
				}
				_ = c.Close()
			}
		}()
		ch := make(chan os.Signal, 1)
		signal.Notify(ch, syscall.SIGINT, syscall.SIGTERM)
		<-ch
	case "probe":
		fs := flag.NewFlagSet("probe", flag.ExitOnError)
		addr := fs.String("addr", "", "")
		initialDelay := fs.Duration("initial-delay", 0, "")
		interval := fs.Duration("interval", 100*time.Millisecond, "")
		dialTimeout := fs.Duration("dial-timeout", 250*time.Millisecond, "")
		timeout := fs.Duration("timeout", 5*time.Second, "")
		_ = fs.Parse(os.Args[2:])
		deadline := time.Now().Add(*timeout)
		if *initialDelay > 0 {
			time.Sleep(*initialDelay)
		}
		for {
			c, err := net.DialTimeout("tcp", *addr, *dialTimeout)
			if err == nil {
				_ = c.Close()
				os.Exit(0)
			}
			if time.Now().After(deadline) {
				os.Exit(1)
			}
			time.Sleep(*interval)
		}
	case "ok":
		os.Exit(0)
	default:
		os.Exit(2)
	}
}
`

func buildScratchTestImage(ctx context.Context, t *testing.T, cli *client.Client) string {
	t.Helper()
	dir := t.TempDir()
	srcPath := filepath.Join(dir, "main.go")
	binPath := filepath.Join(dir, "tool")
	if err := os.WriteFile(srcPath, []byte(testScratchToolSrc), 0o600); err != nil {
		t.Fatalf("write tool src: %v", err)
	}
	cmd := exec.CommandContext(ctx, "go", "build", "-o", binPath, srcPath)
	cmd.Env = append(os.Environ(), "CGO_ENABLED=0", "GOOS=linux")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build static tool: %v\n%s", err, out)
	}
	binBytes, err := os.ReadFile(binPath)
	if err != nil {
		t.Fatalf("read static tool: %v", err)
	}
	dockerfile := "FROM scratch\nCOPY tool /tool\nENTRYPOINT [\"/tool\"]\nCMD [\"pause\"]\n"
	var tarBuf bytes.Buffer
	tw := tar.NewWriter(&tarBuf)
	for _, entry := range []struct {
		name string
		data []byte
		mode int64
	}{
		{name: "Dockerfile", data: []byte(dockerfile), mode: 0o644},
		{name: "tool", data: binBytes, mode: 0o755},
	} {
		if err := tw.WriteHeader(&tar.Header{Name: entry.name, Mode: entry.mode, Size: int64(len(entry.data))}); err != nil {
			t.Fatalf("tar header %s: %v", entry.name, err)
		}
		if _, err := tw.Write(entry.data); err != nil {
			t.Fatalf("tar write %s: %v", entry.name, err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("tar close: %v", err)
	}

	tag := "chefgroep-probe-it:latest"
	buildResp, err := cli.ImageBuild(ctx, &tarBuf, client.ImageBuildOptions{
		Tags:        []string{tag},
		Remove:      true,
		ForceRemove: true,
	})
	if err != nil {
		t.Fatalf("ImageBuild: %v", err)
	}
	_, _ = io.Copy(io.Discard, buildResp.Body)
	_ = buildResp.Body.Close()
	t.Cleanup(func() {
		rmCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, _ = cli.ImageRemove(rmCtx, tag, client.ImageRemoveOptions{Force: true})
	})
	return tag
}

func TestEphemeralProbeRealMobyDaemonNetworkIsolated(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	cli, err := client.New(client.FromEnv)
	if err != nil {
		t.Skipf("moby client unavailable: %v", err)
	}
	defer func() { _ = cli.Close() }()
	if _, err := cli.Ping(ctx, client.PingOptions{}); err != nil {
		t.Skipf("moby daemon unreachable: %v", err)
	}

	img := buildScratchTestImage(ctx, t, cli)
	seccomp := runtime.DefaultRestrictiveSeccompProfile()

	t.Run("mobypod isolated pause netns passes open port and rejects host-only port", func(t *testing.T) {
		runRealMobyPodProbeTest(ctx, t, cli, img, seccomp)
	})
	t.Run("mobysidecar isolated internal bridge passes open port and rejects host-only port", func(t *testing.T) {
		runRealMobySidecarProbeTest(ctx, t, cli, img, seccomp)
	})
}

func runRealMobyPodProbeTest(ctx context.Context, t *testing.T, cli *client.Client, img, seccomp string) {
	t.Helper()
	pod, err := mobypod.Prepare(ctx, mobypod.PrepareConfig{
		API:                cli,
		PauseImageRaw:      img,
		ProbeImageRaw:      img,
		VerifyImage:        func(_ context.Context, raw string) (string, error) { return raw, nil },
		NetworkIsolated:    true,
		PidsMax:            64,
		NanoCPUsPerMilli:   1_000_000,
		SeccompProfileJSON: seccomp,
		TmpfsOptions:       "rw,noexec,nosuid,size=16m",
		CleanupTimeout:     10 * time.Second,
		KillTimeout:        5 * time.Second,
		BaseLabels:         func() map[string]string { return map[string]string{"chefgroep.attempt_id": "it_pod_1"} },
		PrimaryOptions: func(pauseID string) client.ContainerCreateOptions {
			return mobypod.BuildPrimaryOptions(mobypod.PrimaryOptionsConfig{
				ImageRef:             img,
				Argv:                 []string{"ok"},
				NetworkIsolated:      true,
				PidsMax:              64,
				NanoCPUsPerMilli:     1_000_000,
				SeccompProfileJSON:   seccomp,
				TmpfsOptions:         "rw,noexec,nosuid,size=16m",
				SharedNetContainerID: pauseID,
				Labels:               map[string]string{"chefgroep.attempt_id": "it_pod_1"},
			})
		},
		Services: []mobypod.Service{{
			Name: "scratch-svc",
			Template: domain.ServiceTemplate{
				Image:     img,
				Cmd:       []string{"listen", "--addr", "127.0.0.1:18080"},
				Ports:     []int{18080},
				Readiness: &domain.ServiceReadinessProbe{Port: 18080, IntervalMs: 50, TimeoutMs: 5000},
			},
		}},
		ReadinessProbe: func(pCtx context.Context, req mobypod.ReadinessProbeRequest) error {
			return mobypod.RunPodReadinessProbe(pCtx, cli, 5*time.Second, 10*time.Second, req)
		},
	})
	if err != nil {
		t.Fatalf("mobypod.Prepare: %v", err)
	}
	t.Cleanup(func() { _ = pod.Cleanup() })

	// 1. Open port inside isolated pause netns succeeds.
	var out, errBuf bytes.Buffer
	code, err := pod.Execute(ctx, func(pCtx context.Context, primaryID string) (int, error) {
		return mobypod.ExecuteContainer(pCtx, cli, 5*time.Second, primaryID, &out, &errBuf)
	})
	if err != nil || code != 0 {
		t.Fatalf("mobypod.Execute = (%d, %v), want (0, nil)", code, err)
	}

	// 2. Host listener on 127.0.0.1:<hostPort> must NOT pass when sidecar does not listen on it.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("host listen: %v", err)
	}
	defer func() { _ = ln.Close() }()
	hostPort := ln.Addr().(*net.TCPAddr).Port

	if _, err := cli.ContainerStart(ctx, pod.PauseID, client.ContainerStartOptions{}); err != nil {
		t.Fatalf("start pause: %v", err)
	}
	defer mobypod.KillContainerBounded(cli, 5*time.Second, pod.PauseID)

	negErr := mobypod.RunPodReadinessProbe(ctx, cli, 5*time.Second, 10*time.Second, mobypod.ReadinessProbeRequest{
		PauseID:            pod.PauseID,
		ServiceName:        "scratch-svc",
		Port:               hostPort,
		Interval:           50 * time.Millisecond,
		DialTimeout:        100 * time.Millisecond,
		Timeout:            400 * time.Millisecond,
		ProbeImageRef:      img,
		PidsMax:            64,
		SeccompProfileJSON: seccomp,
		Labels:             map[string]string{"chefgroep.attempt_id": "it_pod_neg"},
	})
	if negErr == nil {
		t.Fatalf("expected failure when only host 127.0.0.1:%d listens, got nil", hostPort)
	}
}

func runRealMobySidecarProbeTest(ctx context.Context, t *testing.T, cli *client.Client, img, seccomp string) {
	t.Helper()
	primaryID, attemptNet, sidecars, err := mobysidecar.Prepare(ctx, cli, mobysidecar.PrepareConfig{
		AttemptID:          "it_sc_1",
		NetIsolated:        true,
		PidsMax:            64,
		SeccompProfileJSON: seccomp,
		TmpfsOptions:       "rw,noexec,nosuid,size=16m",
		CleanupTimeout:     10 * time.Second,
		Labels:             map[string]string{"chefgroep.attempt_id": "it_sc_1"},
		ProbeImageRaw:      img,
		RequireProbeImage:  true,
		Services: []sidecar.ServiceContainer{{
			Name:  "scratch-sc",
			Image: "ghcr.io/groeponline/scratch-sc@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
			Readiness: &sidecar.ServiceReadinessCheck{
				TCPPort:    18082,
				TimeoutSec: 5,
				IntervalMs: 50,
			},
		}},
		VerifyImage: func(_ context.Context, _ string) (string, error) { return img, nil },
		CreatePrimary: func(c context.Context, netCfg *mobysidecar.AttemptNetwork, pids int64) (string, error) {
			opts := mobypod.BuildPrimaryOptions(mobypod.PrimaryOptionsConfig{
				ImageRef:           img,
				Argv:               []string{"ok"},
				NetworkIsolated:    true,
				PidsMax:            pids,
				NanoCPUsPerMilli:   1_000_000,
				SeccompProfileJSON: seccomp,
				TmpfsOptions:       "rw,noexec,nosuid,size=16m",
				Labels:             map[string]string{"chefgroep.attempt_id": "it_sc_1"},
			})
			opts = mobysidecar.ApplyPrimaryNetwork(opts, netCfg, true)
			res, cErr := cli.ContainerCreate(c, opts)
			return res.ID, cErr
		},
	})
	if err != nil {
		t.Fatalf("mobysidecar.Prepare: %v", err)
	}
	t.Cleanup(func() { _ = mobysidecar.Cleanup(cli, 10*time.Second, primaryID, sidecars, attemptNet) })

	// Replace the sidecar container with one listening on 0.0.0.0:18082 on the internal bridge.
	_, _ = cli.ContainerRemove(ctx, sidecars[0].ContainerID, client.ContainerRemoveOptions{Force: true})
	scOpts := mobypod.BuildPrimaryOptions(mobypod.PrimaryOptionsConfig{
		ImageRef:           img,
		Argv:               []string{"listen", "--addr", "0.0.0.0:18082"},
		NetworkIsolated:    true,
		PidsMax:            32,
		NanoCPUsPerMilli:   1_000_000,
		SeccompProfileJSON: seccomp,
		TmpfsOptions:       "rw,noexec,nosuid,size=16m",
		Labels:             map[string]string{"chefgroep.attempt_id": "it_sc_1"},
	})
	scOpts = mobysidecar.ApplyPrimaryNetwork(scOpts, attemptNet, true)
	scRes, err := cli.ContainerCreate(ctx, scOpts)
	if err != nil {
		t.Fatalf("create listening sidecar: %v", err)
	}
	sidecars[0].ContainerID = scRes.ID

	prober := func(pCtx context.Context, req mobysidecar.TCPProbeRequest) error {
		return mobypod.RunBridgeReadinessProbe(pCtx, cli, 5*time.Second, 10*time.Second, mobypod.BridgeProbeRequest{
			NetworkID: req.AttemptNet.ID, NetworkName: req.AttemptNet.Name, SidecarID: req.SidecarID, ServiceName: req.ServiceName,
			TargetAddr: req.TargetAddr, Interval: req.Interval, DialTimeout: req.DialTimeout, Timeout: req.Timeout,
			ProbeImageRef: req.ProbeImageRef, PidsMax: req.PidsMax, SeccompProfileJSON: req.SeccompProfileJSON,
			Labels: req.Labels, RoleLabelKey: mobysidecar.LabelRole, RoleLabelValue: mobysidecar.RoleProbe, ServiceLabelKey: mobysidecar.LabelServiceName,
			CheckSidecar: func(c context.Context) error { return mobysidecar.CheckSidecarRunning(c, cli, req.SidecarID) },
		})
	}
	probeMeta := mobysidecar.ProbeMeta{PidsMax: 64, SeccompProfileJSON: seccomp, Labels: map[string]string{"chefgroep.attempt_id": "it_sc_1"}}
	var out, errBuf bytes.Buffer
	code, err := mobysidecar.Execute(ctx, cli, prober, probeMeta, 5*time.Second, primaryID, sidecars, attemptNet, &out, &errBuf)
	if err != nil || code != 0 {
		t.Fatalf("mobysidecar.Execute = (%d, %v), want (0, nil)", code, err)
	}

	// Negative test: host listener on 127.0.0.1:<hostPort> must NOT pass on the internal bridge.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("host listen: %v", err)
	}
	defer func() { _ = ln.Close() }()
	hostPort := int32(ln.Addr().(*net.TCPAddr).Port)
	sidecars[0].Readiness = &sidecar.ServiceReadinessCheck{TCPPort: hostPort, TimeoutSec: 1, IntervalMs: 50}
	if _, err := cli.ContainerInspect(ctx, sidecars[0].ContainerID, client.ContainerInspectOptions{}); err == nil {
		negCode, negErr := mobysidecar.Execute(ctx, cli, prober, probeMeta, 5*time.Second, primaryID, sidecars, attemptNet, &out, &errBuf)
		if negErr == nil || negCode != 126 {
			t.Fatalf("expected bridge probe failure (126) when only host port %d listens, got (%d, %v)", hostPort, negCode, negErr)
		}
	}
}
