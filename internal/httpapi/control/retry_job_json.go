package control

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"

	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
)

// UnmarshalJSON enforces the RetryJobRequest additionalProperties:false contract
// so unknown fields fail closed with HTTP 400 instead of being silently ignored.
func (r *RetryJobRequest) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return errors.New("retry job request body must be a JSON object")
	}
	type retryJobRequestAlias RetryJobRequest
	decoder := json.NewDecoder(bytes.NewReader(trimmed))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode((*retryJobRequestAlias)(r)); err != nil {
		return err
	}
	var trailing json.RawMessage
	if err := decoder.Decode(&trailing); err != io.EOF {
		if err == nil {
			return errors.New("unexpected trailing JSON content")
		}
		return err
	}
	return nil
}

func retryJobOverridesFromRequest(body *RetryJobRequest) controlsvc.RetryJobOverrides {
	if body == nil {
		return controlsvc.RetryJobOverrides{}
	}
	overrides := controlsvc.RetryJobOverrides{
		PoolID:    body.PoolId,
		ProfileID: body.ProfileId,
		Priority:  body.Priority,
		BudgetID:  body.BudgetId,
	}
	if body.ResourcesOverride != nil {
		overrides.ResourcesOverride = &controlsvc.RetryJobResourcesOverride{
			CPUMillis:   body.ResourcesOverride.CpuMillis,
			MemoryBytes: body.ResourcesOverride.MemoryBytes,
			DiskBytes:   body.ResourcesOverride.DiskBytes,
		}
	}
	if body.DependsOnRemap != nil && len(*body.DependsOnRemap) > 0 {
		remap := make(map[string]string, len(*body.DependsOnRemap))
		for k, v := range *body.DependsOnRemap {
			remap[k] = v
		}
		overrides.DependsOnRemap = remap
	}
	return overrides
}
