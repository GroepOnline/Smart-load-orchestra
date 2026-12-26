package conformance

import (
	"bytes"
	"encoding/json"
	"math"
	"net/http"
)

// ---- request body parsing helpers ----

func jsonObject(raw []byte) (map[string]any, int) {
	var v any
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if !json.Valid(raw) || decoder.Decode(&v) != nil {
		return nil, http.StatusBadRequest
	}
	obj, ok := v.(map[string]any)
	if !ok {
		return nil, http.StatusUnprocessableEntity
	}
	return obj, 0
}

func allowedKeys(obj map[string]any, allowed ...string) bool {
	for k := range obj {
		found := false
		for _, a := range allowed {
			if k == a {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

func reqString(obj map[string]any, key string) (string, bool) {
	v, ok := obj[key].(string)
	return v, ok
}

func reqBool(obj map[string]any, key string) (bool, bool) {
	v, ok := obj[key].(bool)
	return v, ok
}

func reqInt(obj map[string]any, key string) (int64, bool) {
	switch value := obj[key].(type) {
	case json.Number:
		n, err := value.Int64()
		return n, err == nil
	case float64:
		// Responses decoded by the conformance client use float64.
		if math.Trunc(value) == value && value >= -1<<63 && value < 1<<63 {
			return int64(value), true
		}
	}
	return 0, false
}

func validResources(obj map[string]any) bool {
	res, ok := obj["resources"].(map[string]any)
	if !ok || !allowedKeys(res, "cpu_millis", "memory_bytes", "disk_bytes") {
		return false
	}
	cpu, ok1 := reqInt(res, "cpu_millis")
	mem, ok2 := reqInt(res, "memory_bytes")
	if !ok1 || !ok2 || cpu < 1 || mem < 1 {
		return false
	}
	if _, present := res["disk_bytes"]; present {
		d, ok := reqInt(res, "disk_bytes")
		if !ok || d < 0 {
			return false
		}
	}
	return true
}

func validCapabilities(obj map[string]any) bool {
	caps, ok := obj["capabilities"].([]any)
	if !ok {
		return false
	}
	for _, c := range caps {
		s, ok := c.(string)
		if !ok || s == "" {
			return false
		}
	}
	return true
}

func validHeartbeat(obj map[string]any) bool {
	if !allowedKeys(obj, "capacity", "available_slots") {
		return false
	}
	cap, ok := obj["capacity"].(map[string]any)
	if !ok || !allowedKeys(cap, "cpu_millis", "memory_bytes", "disk_bytes") {
		return false
	}
	cpu, ok1 := reqInt(cap, "cpu_millis")
	mem, ok2 := reqInt(cap, "memory_bytes")
	if !ok1 || !ok2 || cpu < 1 || mem < 1 {
		return false
	}
	if _, present := cap["disk_bytes"]; present {
		d, ok := reqInt(cap, "disk_bytes")
		if !ok || d < 0 {
			return false
		}
	}
	slots, ok := reqInt(obj, "available_slots")
	return ok && slots >= 0
}

func validPresign(obj map[string]any) bool {
	if !allowedKeys(obj, "artifact_path", "method") {
		return false
	}
	if _, ok := reqString(obj, "artifact_path"); !ok {
		return false
	}
	method, ok := reqString(obj, "method")
	return ok && (method == "GET" || method == "PUT")
}

func validLogs(obj map[string]any) bool {
	if !allowedKeys(obj, "offset", "messages") {
		return false
	}
	off, ok := reqInt(obj, "offset")
	if !ok || off < 0 {
		return false
	}
	msgs, ok := obj["messages"].([]any)
	if !ok {
		return false
	}
	for _, msg := range msgs {
		if _, ok := msg.(string); !ok {
			return false
		}
	}
	return true
}

func validCompletion(obj map[string]any) bool {
	if !allowedKeys(obj, "exit_code", "completion_id", "measured_usage", "measured_duration_ms", "log_complete") {
		return false
	}
	if _, ok := reqInt(obj, "exit_code"); !ok {
		return false
	}
	if raw, present := obj["measured_usage"]; present {
		measured, ok := reqInt(map[string]any{"measured_usage": raw}, "measured_usage")
		if !ok || measured < 0 || measured > 1<<53-1 {
			return false
		}
	}
	if raw, present := obj["measured_duration_ms"]; present {
		duration, ok := reqInt(map[string]any{"measured_duration_ms": raw}, "measured_duration_ms")
		if !ok || duration < 0 || duration > 1<<53-1 {
			return false
		}
	}
	if raw, present := obj["log_complete"]; present {
		if _, ok := reqBool(map[string]any{"log_complete": raw}, "log_complete"); !ok {
			return false
		}
	}
	id, ok := reqString(obj, "completion_id")
	return ok && id != ""
}

func rejectBody(w http.ResponseWriter, status int) {
	code := CodeUnprocessable
	if status == http.StatusBadRequest {
		code = CodeBadRequest
	}
	writeProblem(w, status, code, "bad request", "body violates the operation contract")
}
