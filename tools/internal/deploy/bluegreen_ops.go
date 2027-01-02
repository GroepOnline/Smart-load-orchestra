package deploy

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"
	"unicode"
)

func (d *BlueGreenDeployer) detectActiveColor(ctx context.Context, target string, profile EnvironmentProfile) (string, error) {
	cmd := fmt.Sprintf("cat %s/%s 2>/dev/null || echo %s", profile.BaseDir, activeColorStateFile, ColorBlue)
	out, err := d.runner().Run(ctx, "ssh", "-o", "BatchMode=yes", target, cmd)
	if err != nil {
		return "", fmt.Errorf("detect active color on %s: %w (%s)", target, err, out)
	}
	color := strings.ToLower(strings.TrimSpace(out))
	if color != ColorBlue && color != ColorGreen {
		return ColorBlue, nil
	}
	return color, nil
}

func (d *BlueGreenDeployer) detectCurrentReleaseDir(ctx context.Context, target string, profile EnvironmentProfile) (string, error) {
	cmd := fmt.Sprintf("readlink %s/current 2>/dev/null || true", profile.BaseDir)
	out, err := d.runner().Run(ctx, "ssh", "-o", "BatchMode=yes", target, cmd)
	if err != nil {
		return "", fmt.Errorf("detect current release symlink on %s: %w (%s)", target, err, out)
	}
	resolved := strings.TrimSpace(out)
	if !isSafeReleaseDir(resolved, profile.BaseDir) {
		return "", nil
	}
	return resolved, nil
}

func isSafeReleaseDir(path, baseDir string) bool {
	if path == "" || !strings.HasPrefix(path, baseDir+"/") {
		return false
	}
	return strings.IndexFunc(path, func(r rune) bool {
		return unicode.IsSpace(r) || unicode.IsControl(r)
	}) < 0
}

func (d *BlueGreenDeployer) syncAndStartStandby(ctx context.Context, target string, profile EnvironmentProfile, standbyColor, localDir, releaseDir string) error {
	project := fmt.Sprintf("orchestra-%s-%s", profile.Name, standbyColor)
	if out, err := d.runner().Run(ctx, "ssh", "-o", "BatchMode=yes", target, fmt.Sprintf("mkdir -p %s %s/secrets", releaseDir, profile.BaseDir)); err != nil {
		return fmt.Errorf("prepare remote release dir: %w (%s)", err, out)
	}
	if out, err := d.runner().Run(ctx, "scp", "-q", "-r", localDir+"/.", target+":"+releaseDir+"/"); err != nil {
		return fmt.Errorf("copy deployment bundle to %s: %w (%s)", target, err, out)
	}
	remoteScript := strings.Join([]string{
		"set -euo pipefail",
		fmt.Sprintf("cd %s", releaseDir),
		"docker compose config --quiet",
		"docker compose pull --quiet",
		fmt.Sprintf("docker compose -p %s up -d --remove-orphans --wait --wait-timeout 120", project),
	}, " && ")
	if out, err := d.runner().Run(ctx, "ssh", "-o", "BatchMode=yes", target, remoteScript); err != nil {
		return fmt.Errorf("start standby %s stack: %w (%s)", standbyColor, err, out)
	}
	return nil
}

func buildUpstreamPointerCmd(profile EnvironmentProfile, color, releaseDir string) string {
	serverPort, relayPort, bridgePort := profile.PortsForColor(color)
	otlpGatewayPort := profile.OTLPGatewayPortForColor(color)
	cmd := fmt.Sprintf(
		"set -euo pipefail && printf 'ACTIVE_COLOR=%s\\nACTIVE_SERVER_PORT=%d\\nACTIVE_RELAY_PORT=%d\\nACTIVE_BRIDGE_PORT=%d\\nACTIVE_OTLP_GATEWAY_PORT=%d\\n' > %s/%s.new && mv %s/%s.new %s/%s && printf '%s\\n' > %s/%s",
		color, serverPort, relayPort, bridgePort, otlpGatewayPort,
		profile.BaseDir, upstreamTargetFile,
		profile.BaseDir, upstreamTargetFile,
		profile.BaseDir, upstreamTargetFile,
		color, profile.BaseDir, activeColorStateFile,
	)
	if releaseDir != "" {
		cmd += fmt.Sprintf(" && ln -sfn %s %s/current", releaseDir, profile.BaseDir)
	}
	return cmd
}

func (d *BlueGreenDeployer) runProxyReload(ctx context.Context, target, reloadCmd string, timeout time.Duration) error {
	trimmed := strings.TrimSpace(reloadCmd)
	if trimmed == "" {
		return errors.New("proxy reload command is required")
	}
	if timeout <= 0 {
		timeout = defaultProxyReloadTimeout
	}
	reloadCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	out, err := d.runner().Run(reloadCtx, "ssh", "-o", "BatchMode=yes", target, trimmed)
	if err != nil {
		return fmt.Errorf("reload ingress proxy: %w (%s)", err, out)
	}
	return nil
}

func (d *BlueGreenDeployer) switchUpstream(
	ctx context.Context,
	cfg RolloutConfig,
	profile EnvironmentProfile,
	previousColor, previousReleaseDir, standbyColor, releaseDir string,
) error {
	remoteCmd := buildUpstreamPointerCmd(profile, standbyColor, releaseDir)
	if out, err := d.runner().Run(ctx, "ssh", "-o", "BatchMode=yes", cfg.SSHTarget, remoteCmd); err != nil {
		return fmt.Errorf("update remote upstream pointer: %w (%s)", err, out)
	}
	if err := d.runProxyReload(ctx, cfg.SSHTarget, cfg.ProxyReloadCommand, cfg.ProxyReloadTimeout); err != nil {
		restoreCmd := buildUpstreamPointerCmd(profile, previousColor, previousReleaseDir)
		_, _ = d.runner().Run(ctx, "ssh", "-o", "BatchMode=yes", cfg.SSHTarget, restoreCmd)
		return err
	}
	return nil
}

func (d *BlueGreenDeployer) rollbackToPrevious(
	ctx context.Context,
	cfg RolloutConfig,
	profile EnvironmentProfile,
	previousColor, previousReleaseDir, failedColor string,
) error {
	remoteCmd := buildUpstreamPointerCmd(profile, previousColor, previousReleaseDir)
	if out, err := d.runner().Run(ctx, "ssh", "-o", "BatchMode=yes", cfg.SSHTarget, remoteCmd); err != nil {
		return fmt.Errorf("restore upstream pointer to %s: %w (%s)", previousColor, err, out)
	}
	if err := d.runProxyReload(ctx, cfg.SSHTarget, cfg.ProxyReloadCommand, cfg.ProxyReloadTimeout); err != nil {
		return fmt.Errorf("reload ingress proxy during rollback to %s: %w", previousColor, err)
	}
	_ = d.stopColorStack(ctx, cfg.SSHTarget, profile, failedColor)
	return nil
}

func (d *BlueGreenDeployer) stopColorStack(ctx context.Context, target string, profile EnvironmentProfile, color string) error {
	project := fmt.Sprintf("orchestra-%s-%s", profile.Name, color)
	_, err := d.runner().Run(ctx, "ssh", "-o", "BatchMode=yes", target, fmt.Sprintf("docker compose -p %s down --remove-orphans || true", project))
	return err
}

func (d *BlueGreenDeployer) probeRunnerHealth(ctx context.Context, cfg RolloutConfig, profile EnvironmentProfile, color string) ProbeResult {
	attempts := cfg.ProbeAttempts
	if attempts <= 0 {
		attempts = defaultProbeAttempts
	}
	interval := cfg.ProbeInterval
	if interval <= 0 {
		interval = defaultProbeInterval
	}
	project := fmt.Sprintf("orchestra-%s-%s", profile.Name, color)
	probeURL := fmt.Sprintf("compose://%s/chef-runner", project)
	remoteCmd := fmt.Sprintf(
		"cid=$(docker compose -p %s ps -q chef-runner) && [ -n \"$cid\" ] && docker inspect --format '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' \"$cid\"",
		project,
	)
	var last ProbeResult
	for i := range attempts {
		out, err := d.runner().Run(ctx, "ssh", "-o", "BatchMode=yes", cfg.SSHTarget, remoteCmd)
		status := strings.ToLower(strings.TrimSpace(out))
		if err == nil && status == "healthy" {
			return ProbeResult{
				Name:       probeNameRunnerHealth,
				URL:        probeURL,
				StatusCode: http.StatusOK,
				Passed:     true,
			}
		}
		errMsg := fmt.Sprintf("chef-runner health status=%q", status)
		if err != nil {
			errMsg = fmt.Sprintf("inspect chef-runner health: %v (%s)", err, status)
		}
		last = ProbeResult{
			Name:       probeNameRunnerHealth,
			URL:        probeURL,
			StatusCode: http.StatusServiceUnavailable,
			Passed:     false,
			Error:      errMsg,
		}
		if i+1 < attempts {
			d.sleep(interval)
		}
	}
	return last
}
