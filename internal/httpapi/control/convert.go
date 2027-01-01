package control

import (
	"encoding/json"

	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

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

func transportBadRequest(detail string) error {
	return &controlsvc.ControlError{
		Code:       controlsvc.ErrCodeBadRequest,
		StatusHint: 400,
		Title:      "Bad Request",
		Detail:     detail,
	}
}

func revisionETag(revision int64) *string {
	if revision < 1 {
		return nil
	}
	etag := domain.ETag(revision)
	return &etag
}
