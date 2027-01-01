package services

import (
	"fmt"
	"maps"
	"strings"
)

const (
	MaxJobServices                    = 8
	MaxJobServicePorts                = 16
	MaxJobServiceEnvVars              = 64
	MaxJobServiceEnvValueLen          = 4096
	MaxJobServiceNameLen              = 63
	MaxJobServiceCPUMillis      int64 = 4000
	MaxJobServiceMemoryBytes    int64 = 8 << 30
	MaxJobTotalCPUMillis        int64 = 64000
	MaxJobTotalMemoryBytes      int64 = 128 << 30
	MaxJobServiceReadinessSec         = 300
	MaxJobServiceReadinessIntvl       = 60
)

// JobServiceReadiness configures startup readiness checks for a sidecar container.
type JobServiceReadiness struct {
	TCPPort            int32 `json:"tcp_port,omitempty"`
	TimeoutSeconds     int32 `json:"timeout_seconds,omitempty"`
	IntervalSeconds    int32 `json:"interval_seconds,omitempty"`
	UseContainerHealth bool  `json:"use_container_health,omitempty"`
}

// JobServiceResources bounds per-sidecar CPU and memory limits.
type JobServiceResources struct {
	CPUMillis   int64 `json:"cpu_millis,omitempty"`
	MemoryBytes int64 `json:"memory_bytes,omitempty"`
}

// JobService declares one ephemeral sidecar container on the per-attempt bridge network.
type JobService struct {
	Name      string               `json:"name"`
	Image     string               `json:"image"`
	Env       map[string]string    `json:"env,omitempty"`
	Ports     []int32              `json:"ports,omitempty"`
	Readiness *JobServiceReadiness `json:"readiness,omitempty"`
	Resources *JobServiceResources `json:"resources,omitempty"`
}

// Clone returns a deep copy of services.
func Clone(services []JobService) []JobService {
	if len(services) == 0 {
		return nil
	}
	out := make([]JobService, len(services))
	for i, svc := range services {
		copied := svc
		if len(svc.Env) > 0 {
			copied.Env = maps.Clone(svc.Env)
		}
		copied.Ports = append([]int32(nil), svc.Ports...)
		if svc.Readiness != nil {
			r := *svc.Readiness
			copied.Readiness = &r
		}
		if svc.Resources != nil {
			res := *svc.Resources
			copied.Resources = &res
		}
		out[i] = copied
	}
	return out
}

// Validate enforces fail-closed validation on sidecar service declarations.
func Validate(services []JobService) (string, string) {
	if len(services) == 0 {
		return "", ""
	}
	if len(services) > MaxJobServices {
		return "services", fmt.Sprintf("must have at most %d services", MaxJobServices)
	}
	seen := make(map[string]struct{}, len(services))
	for i, svc := range services {
		p := fmt.Sprintf("services[%d]", i)
		if !validDNSAlias(svc.Name) {
			return p + ".name", fmt.Sprintf("invalid DNS service alias %q", svc.Name)
		}
		if _, dup := seen[svc.Name]; dup {
			return p + ".name", fmt.Sprintf("duplicate service name %q", svc.Name)
		}
		seen[svc.Name] = struct{}{}
		if f, msg := validateEntry(p, svc); f != "" {
			return f, msg
		}
	}
	return "", ""
}

// ValidateCombinedResources caps combined primary and sidecar CPU/memory against ceilings.
func ValidateCombinedResources(primaryCPU, primaryMem int64, services []JobService, maxCPU, maxMem int64) (string, string) {
	if len(services) == 0 {
		return "", ""
	}
	totalCPU, totalMem := primaryCPU, primaryMem
	for i, svc := range services {
		if svc.Resources == nil {
			continue
		}
		if svc.Resources.CPUMillis > 0 {
			if maxCPU > 0 && svc.Resources.CPUMillis > maxCPU-totalCPU {
				return fmt.Sprintf("services[%d].resources.cpu_millis", i), fmt.Sprintf("combined CPU exceeds ceiling %d millicores", maxCPU)
			}
			totalCPU += svc.Resources.CPUMillis
		}
		if svc.Resources.MemoryBytes > 0 {
			if maxMem > 0 && svc.Resources.MemoryBytes > maxMem-totalMem {
				return fmt.Sprintf("services[%d].resources.memory_bytes", i), fmt.Sprintf("combined memory exceeds ceiling %d bytes", maxMem)
			}
			totalMem += svc.Resources.MemoryBytes
		}
	}
	if maxCPU > 0 && totalCPU > maxCPU {
		return "services", fmt.Sprintf("combined CPU %d exceeds ceiling %d millicores", totalCPU, maxCPU)
	}
	if maxMem > 0 && totalMem > maxMem {
		return "services", fmt.Sprintf("combined memory %d exceeds ceiling %d bytes", totalMem, maxMem)
	}
	return "", ""
}

// ValidateJob validates job services and combined primary + sidecar resource ceilings.
func ValidateJob(primaryCPU, primaryMem int64, svcs []JobService) (string, string) {
	if f, msg := Validate(svcs); f != "" {
		return f, msg
	}
	return ValidateCombinedResources(primaryCPU, primaryMem, svcs, MaxJobTotalCPUMillis, MaxJobTotalMemoryBytes)
}

func validateEntry(p string, svc JobService) (string, string) {
	if f, m := validateImageRef(p+".image", svc.Image); f != "" {
		return f, m
	}
	if f, m := validateEnv(p+".env", svc.Env); f != "" {
		return f, m
	}
	if f, m := validatePorts(p+".ports", svc.Ports); f != "" {
		return f, m
	}
	if f, m := validateReadiness(p+".readiness", svc.Readiness); f != "" {
		return f, m
	}
	return validateResources(p+".resources", svc.Resources)
}

func validDNSAlias(name string) bool {
	if len(name) == 0 || len(name) > MaxJobServiceNameLen || name == "localhost" {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		if !((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || (c == '-' && i > 0 && i < len(name)-1)) {
			return false
		}
	}
	return true
}

func validateImageRef(field, raw string) (string, string) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed != raw || strings.ContainsAny(trimmed, " \t\r\n\x00") || strings.Contains(trimmed, "${{") {
		return field, "must be a literal @sha256: pinned image reference without whitespace or expressions"
	}
	name, dg, ok := strings.Cut(trimmed, "@")
	if !ok || strings.TrimSpace(name) == "" || !validSHA256Digest(dg) {
		return field, "must be pinned by immutable @sha256:<64 lowercase hex> digest"
	}
	return "", ""
}

func validSHA256Digest(dg string) bool {
	hexPart, ok := strings.CutPrefix(dg, "sha256:")
	if !ok || len(hexPart) != 64 {
		return false
	}
	for i := 0; i < len(hexPart); i++ {
		c := hexPart[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func validateEnv(field string, env map[string]string) (string, string) {
	if len(env) > MaxJobServiceEnvVars {
		return field, fmt.Sprintf("must have at most %d environment variables", MaxJobServiceEnvVars)
	}
	for k, v := range env {
		if !validEnvKey(k) {
			return field, fmt.Sprintf("invalid or forbidden environment variable name %q", k)
		}
		if len(v) > MaxJobServiceEnvValueLen || strings.ContainsRune(v, '\x00') || strings.Contains(v, "${{") {
			return field + "." + k, "value must be a bounded literal string without NUL bytes or expressions"
		}
	}
	return "", ""
}

func validEnvKey(name string) bool {
	if name == "" || len(name) > 128 {
		return false
	}
	upper := strings.ToUpper(name)
	if upper == "PATH" || upper == "CI" || upper == "GIT_TERMINAL_PROMPT" ||
		strings.HasPrefix(upper, "GITHUB_") || strings.HasPrefix(upper, "RUNNER_") || strings.HasPrefix(upper, "CHEF_") {
		return false
	}
	for i, r := range name {
		if !(r == '_' || (r >= 'A' && r <= 'Z') || (r >= 'a' && r <= 'z') || (i > 0 && r >= '0' && r <= '9')) {
			return false
		}
	}
	return true
}

func validatePorts(field string, ports []int32) (string, string) {
	if len(ports) > MaxJobServicePorts {
		return field, fmt.Sprintf("must have at most %d ports", MaxJobServicePorts)
	}
	seen := make(map[int32]struct{}, len(ports))
	for i, p := range ports {
		if p < 1 || p > 65535 {
			return fmt.Sprintf("%s[%d]", field, i), fmt.Sprintf("port %d must be between 1 and 65535", p)
		}
		if _, dup := seen[p]; dup {
			return fmt.Sprintf("%s[%d]", field, i), fmt.Sprintf("duplicate port %d", p)
		}
		seen[p] = struct{}{}
	}
	return "", ""
}

func validateReadiness(field string, r *JobServiceReadiness) (string, string) {
	if r == nil {
		return "", ""
	}
	switch {
	case r.TCPPort < 0 || r.TCPPort > 65535:
		return field + ".tcp_port", "must be between 0 and 65535"
	case r.TimeoutSeconds < 0 || r.TimeoutSeconds > MaxJobServiceReadinessSec:
		return field + ".timeout_seconds", fmt.Sprintf("must be between 0 and %d", MaxJobServiceReadinessSec)
	case r.IntervalSeconds < 0 || r.IntervalSeconds > MaxJobServiceReadinessIntvl:
		return field + ".interval_seconds", fmt.Sprintf("must be between 0 and %d", MaxJobServiceReadinessIntvl)
	case r.TimeoutSeconds > 0 && r.IntervalSeconds > r.TimeoutSeconds:
		return field + ".interval_seconds", "must not exceed timeout_seconds"
	}
	return "", ""
}

func validateResources(field string, res *JobServiceResources) (string, string) {
	if res == nil {
		return "", ""
	}
	if res.CPUMillis < 0 || res.CPUMillis > MaxJobServiceCPUMillis {
		return field + ".cpu_millis", fmt.Sprintf("must be between 0 and %d", MaxJobServiceCPUMillis)
	}
	if res.MemoryBytes < 0 || res.MemoryBytes > MaxJobServiceMemoryBytes {
		return field + ".memory_bytes", fmt.Sprintf("must be between 0 and %d", MaxJobServiceMemoryBytes)
	}
	return "", ""
}
