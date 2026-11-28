package control

import "encoding/json"

// convertJSON copies a value across the generated/domain boundary through its
// versioned JSON representation. This keeps the boundary explicit without
// sharing mutable structs between the OpenAPI and domain models.
func convertJSON[In any, Out any](in In) (Out, error) {
	var out Out
	raw, err := json.Marshal(in)
	if err != nil {
		return out, err
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return out, err
	}
	return out, nil
}
