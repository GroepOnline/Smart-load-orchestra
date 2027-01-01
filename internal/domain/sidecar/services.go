package sidecar

import (
	"fmt"
	"maps"
	"slices"
	"strings"
)

const (
	maxJobServices                = 8
	maxServiceEnvVars             = 64
	maxServicePorts               = 16
	maxServiceNameLength          = 63
	maxServiceImageLength         = 512
	maxServicePort                = 65535
	maxServiceReadinessTimeoutSec = 300
	minServiceReadinessIntervalMs = 50
	maxServiceReadinessIntervalMs = 30_000
	maxServiceCPUMillis           = 16_000
	maxServiceMemoryBytes         = 32 << 30
	maxCombinedAttemptCPUMillis   = 64_000
	maxCombinedAttemptMemoryBytes = 128 << 30
)

// ServiceContainer declares an ephemeral OCI sidecar container attached to the
// attempt's isolated per-attempt bridge network under Name as its DNS alias.
type ServiceContainer struct {
	Name      string                 `json:"name"`
	Image     string                 `json:"image"`
	Env       map[string]string      `json:"env,omitempty"`
	Ports     []int32                `json:"ports,omitempty"`
	Readiness *ServiceReadinessCheck `json:"readiness,omitempty"`
	Resources *ServiceResources      `json:"resources,omitempty"`
}

// ServiceReadinessCheck configures bounded readiness polling for a sidecar
// container before the primary workload container starts.
type ServiceReadinessCheck struct {
	TCPPort    int32 `json:"tcp_port,omitempty"`
	TimeoutSec int64 `json:"timeout_sec,omitempty"`
	IntervalMs int64 `json:"interval_ms,omitempty"`
}

// ServiceResources bounds per-sidecar CPU and memory limits.
type ServiceResources struct {
	CPUMillis   int64 `json:"cpu_millis,omitempty"`
	MemoryBytes int64 `json:"memory_bytes,omitempty"`
}

// CloneServiceContainers returns a deep copy of services.
func CloneServiceContainers(services []ServiceContainer) []ServiceContainer {
	if len(services) == 0 {
		return nil
	}
	out := make([]ServiceContainer, len(services))
	for i, svc := range services {
		cloned := ServiceContainer{
			Name:  svc.Name,
			Image: svc.Image,
		}
		if len(svc.Env) > 0 {
			cloned.Env = make(map[string]string, len(svc.Env))
			maps.Copy(cloned.Env, svc.Env)
		}
		if len(svc.Ports) > 0 {
			cloned.Ports = slices.Clone(svc.Ports)
		}
		if svc.Readiness != nil {
			r := *svc.Readiness
			cloned.Readiness = &r
		}
		if svc.Resources != nil {
			res := *svc.Resources
			cloned.Resources = &res
		}
		out[i] = cloned
	}
	return out
}

// ValidateServiceContainers validates sidecar service definitions fail-closed
// against service count, DNS alias, digest pinning, literal environment, port,
// readiness, and combined primary plus sidecar resource ceilings.
func ValidateServiceContainers(services []ServiceContainer, primaryCPUMillis, primaryMemoryBytes int64) error {
	if len(services) == 0 {
		return nil
	}
	if len(services) > maxJobServices {
		return fmt.Errorf("services: must have at most %d services", maxJobServices)
	}
	seenNames := make(map[string]struct{}, len(services))
	totalCPU := primaryCPUMillis
	totalMem := primaryMemoryBytes
	for i, svc := range services {
		itemField := fmt.Sprintf("services[%d]", i)
		if err := validateServiceContainer(itemField, svc, seenNames); err != nil {
			return err
		}
		if svc.Resources != nil {
			if svc.Resources.CPUMillis > maxCombinedAttemptCPUMillis-totalCPU {
				return fmt.Errorf("services: combined cpu_millis exceeds ceiling %d", maxCombinedAttemptCPUMillis)
			}
			totalCPU += svc.Resources.CPUMillis
			if svc.Resources.MemoryBytes > maxCombinedAttemptMemoryBytes-totalMem {
				return fmt.Errorf("services: combined memory_bytes exceeds ceiling %d", maxCombinedAttemptMemoryBytes)
			}
			totalMem += svc.Resources.MemoryBytes
		}
	}
	return nil
}

func validateServiceContainer(field string, svc ServiceContainer, seenNames map[string]struct{}) error {
	if !validServiceDNSLabel(svc.Name) {
		return fmt.Errorf("%s.name: invalid DNS alias %q", field, svc.Name)
	}
	if _, dup := seenNames[svc.Name]; dup {
		return fmt.Errorf("%s.name: duplicate service name %q", field, svc.Name)
	}
	seenNames[svc.Name] = struct{}{}

	if err := validatePinnedServiceImage(field+".image", svc.Image); err != nil {
		return err
	}
	if err := validateServiceEnv(field+".env", svc.Env); err != nil {
		return err
	}
	if err := validateServicePorts(field+".ports", svc.Ports); err != nil {
		return err
	}
	if err := validateServiceReadiness(field+".readiness", svc.Readiness); err != nil {
		return err
	}
	return validateServiceResources(field+".resources", svc.Resources)
}

func validServiceDNSLabel(name string) bool {
	if len(name) == 0 || len(name) > maxServiceNameLength || name == "localhost" {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		isLower := c >= 'a' && c <= 'z'
		isDigit := c >= '0' && c <= '9'
		isHyphen := c == '-'
		if !isLower && !isDigit && !isHyphen {
			return false
		}
		if (i == 0 || i == len(name)-1) && isHyphen {
			return false
		}
	}
	return true
}

func validatePinnedServiceImage(field, image string) error {
	if len(image) == 0 || len(image) > maxServiceImageLength {
		return fmt.Errorf("%s: must be between 1 and %d characters", field, maxServiceImageLength)
	}
	if strings.Contains(image, "${{") {
		return fmt.Errorf("%s: must not contain dynamic workflow expressions", field)
	}
	if strings.TrimSpace(image) != image || strings.ContainsAny(image, " \t\r\n\x00") {
		return fmt.Errorf("%s: must not contain whitespace or control characters", field)
	}
	name, digest, found := strings.Cut(image, "@")
	if !found || strings.TrimSpace(name) == "" || !validSHA256Digest(digest) {
		return fmt.Errorf("%s: must be pinned by immutable @sha256:<64 lowercase hex> digest", field)
	}
	return nil
}

func validSHA256Digest(v string) bool {
	hexPart, ok := strings.CutPrefix(v, "sha256:")
	if !ok || len(hexPart) != 64 {
		return false
	}
	for i := 0; i < len(hexPart); i++ {
		c := hexPart[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func validateServiceEnv(field string, env map[string]string) error {
	if len(env) > maxServiceEnvVars {
		return fmt.Errorf("%s: must have at most %d entries", field, maxServiceEnvVars)
	}
	for k, v := range env {
		if !validServiceEnvKey(k) {
			return fmt.Errorf("%s: invalid environment variable name %q", field, k)
		}
		if strings.ContainsRune(v, '\x00') || strings.Contains(v, "${{") {
			return fmt.Errorf("%s: environment variable %q must be a literal string", field, k)
		}
	}
	return nil
}

func validServiceEnvKey(key string) bool {
	if key == "" || len(key) > 128 {
		return false
	}
	for i := 0; i < len(key); i++ {
		c := key[i]
		if c == '_' || (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (i > 0 && c >= '0' && c <= '9') {
			continue
		}
		return false
	}
	return true
}

func validateServicePorts(field string, ports []int32) error {
	if len(ports) > maxServicePorts {
		return fmt.Errorf("%s: must have at most %d ports", field, maxServicePorts)
	}
	seen := make(map[int32]struct{}, len(ports))
	for i, p := range ports {
		if p < 1 || p > maxServicePort {
			return fmt.Errorf("%s[%d]: must be between 1 and %d", field, i, maxServicePort)
		}
		if _, dup := seen[p]; dup {
			return fmt.Errorf("%s[%d]: duplicate port %d", field, i, p)
		}
		seen[p] = struct{}{}
	}
	return nil
}

func validateServiceReadiness(field string, readiness *ServiceReadinessCheck) error {
	if readiness == nil {
		return nil
	}
	if readiness.TCPPort < 0 || readiness.TCPPort > maxServicePort {
		return fmt.Errorf("%s.tcp_port: must be between 1 and %d", field, maxServicePort)
	}
	if readiness.TimeoutSec < 0 || readiness.TimeoutSec > maxServiceReadinessTimeoutSec {
		return fmt.Errorf("%s.timeout_sec: must be between 1 and %d", field, maxServiceReadinessTimeoutSec)
	}
	if readiness.IntervalMs != 0 && (readiness.IntervalMs < minServiceReadinessIntervalMs || readiness.IntervalMs > maxServiceReadinessIntervalMs) {
		return fmt.Errorf("%s.interval_ms: must be between %d and %d", field, minServiceReadinessIntervalMs, maxServiceReadinessIntervalMs)
	}
	return nil
}

func validateServiceResources(field string, res *ServiceResources) error {
	if res == nil {
		return nil
	}
	if res.CPUMillis < 0 || res.CPUMillis > maxServiceCPUMillis {
		return fmt.Errorf("%s.cpu_millis: must be between 1 and %d", field, maxServiceCPUMillis)
	}
	if res.MemoryBytes < 0 || res.MemoryBytes > maxServiceMemoryBytes {
		return fmt.Errorf("%s.memory_bytes: must be between 1 and %d", field, maxServiceMemoryBytes)
	}
	return nil
}
