package domain

import (
	"fmt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain/services"
	"math"
	"net/url"
	"strings"
	"time"
)

func (e *Envelope) validateKind(kind EntityKind) error {
	if err := ValidateEntityID(kind, e.ID); err != nil {
		return invalid(kind, "id", err.Error())
	}
	if e.SchemaVersion != SchemaV1 {
		return invalid(kind, "schema_version", fmt.Sprintf("must be %q", SchemaV1))
	}
	if e.Revision < 1 {
		return invalid(kind, "revision", "must be >= 1")
	}
	if err := checkUTC(e.CreatedAt); err != nil {
		return invalid(kind, "created_at", err.Error())
	}
	if err := checkUTC(e.UpdatedAt); err != nil {
		return invalid(kind, "updated_at", err.Error())
	}
	return nil
}
func checkUTC(t time.Time) error {
	if t.IsZero() {
		return fmt.Errorf("must be a non-zero RFC 3339 timestamp")
	}
	if _, offset := t.Zone(); offset != 0 {
		return fmt.Errorf("must be UTC (Z suffix)")
	}
	return nil
}
func checkNonEmpty(kind EntityKind, field, v string) error {
	if v == "" {
		return invalid(kind, field, "must not be empty")
	}
	return nil
}
func checkPos(kind EntityKind, field string, v int64) error {
	if v < 1 {
		return invalid(kind, field, "must be >= 1")
	}
	return nil
}
func checkNonNeg(kind EntityKind, field string, v int64) error {
	if v < 0 {
		return invalid(kind, field, "must be >= 0")
	}
	return nil
}
func checkNonNegFloat(kind EntityKind, field string, v float64) error {
	if v < 0 || math.IsNaN(v) || math.IsInf(v, 0) {
		return invalid(kind, field, "must be finite and >= 0")
	}
	return nil
}
func checkURI(kind EntityKind, field, raw string) error {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" {
		return invalid(kind, field, "must be an absolute URI")
	}
	return nil
}
func checkRef(kind EntityKind, field, id string, target EntityKind) error {
	if err := ValidateEntityID(target, id); err != nil {
		return invalid(kind, field, err.Error())
	}
	return nil
}
func checkOptRef(kind EntityKind, field string, id *string, target EntityKind) error {
	if id != nil {
		return checkRef(kind, field, *id, target)
	}
	return nil
}
func checkStrings(kind EntityKind, field string, items []string) error {
	if items == nil {
		return invalid(kind, field, "must be present (array, possibly empty)")
	}
	for i, s := range items {
		if s == "" {
			return invalid(kind, fmt.Sprintf("%s[%d]", field, i), "must not be empty")
		}
	}
	return nil
}
func checkIDSlice(kind EntityKind, field string, items []string, target EntityKind) error {
	if items == nil {
		return invalid(kind, field, "must be present (array, possibly empty)")
	}
	for i, s := range items {
		if err := ValidateEntityID(target, s); err != nil {
			return invalid(kind, fmt.Sprintf("%s[%d]", field, i), err.Error())
		}
	}
	return nil
}
func checkEnums[T ~string](kind EntityKind, field string, items []T, ok func(T) bool) error {
	if items == nil {
		return invalid(kind, field, "must be present (array, possibly empty)")
	}
	for i, v := range items {
		if !ok(v) {
			return invalid(kind, fmt.Sprintf("%s[%d]", field, i), fmt.Sprintf("invalid value %q", v))
		}
	}
	return nil
}
func checkResources(kind EntityKind, field string, r Resources) error {
	if err := checkPos(kind, field+".cpu_millis", r.CPUMillis); err != nil {
		return err
	}
	if err := checkPos(kind, field+".memory_bytes", r.MemoryBytes); err != nil {
		return err
	}
	if r.DiskBytes != nil {
		return checkNonNeg(kind, field+".disk_bytes", *r.DiskBytes)
	}
	return nil
}
func checkMap[K comparable, V any](kind EntityKind, field string, m map[K]V) error {
	if m == nil {
		return invalid(kind, field, "must be present (object, possibly empty)")
	}
	return nil
}
func validExclusiveLeaseKey(key string) bool {
	prefix, rest, ok := strings.Cut(key, ":")
	first, second, found := strings.Cut(rest, ":")
	return ok && (prefix == "deploy" || prefix == "worker") && found && first != "" && second != "" && !strings.Contains(second, ":")
}

type JobService = services.JobService
type JobServiceResources = services.JobServiceResources

func CloneJobServices(svcs []JobService) []JobService { return services.Clone(svcs) }
func ValidateJobServices(svcs []JobService) error {
	if f, msg := services.Validate(svcs); f != "" {
		return invalid(KindJob, f, msg)
	}
	return nil
}
func (j *Job) validateServices() error {
	var cpu, mem int64
	if j.ResourcesOverride != nil {
		if err := checkResources(KindJob, "resources_override", *j.ResourcesOverride); err != nil {
			return err
		}
		cpu, mem = j.ResourcesOverride.CPUMillis, j.ResourcesOverride.MemoryBytes
	}
	if f, msg := services.ValidateJob(cpu, mem, j.Services); f != "" {
		return invalid(KindJob, f, msg)
	}
	return nil
}
