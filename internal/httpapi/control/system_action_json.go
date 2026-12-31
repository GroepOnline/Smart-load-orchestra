package control

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"

	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
)

// UnmarshalJSON enforces the SystemActionRequest additionalProperties:false
// contract so unknown fields fail closed with HTTP 400 instead of being
// silently ignored.
func (r *SystemActionRequest) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return errors.New("system action request body must be a JSON object")
	}
	type systemActionRequestAlias SystemActionRequest
	decoder := json.NewDecoder(bytes.NewReader(trimmed))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode((*systemActionRequestAlias)(r)); err != nil {
		return err
	}
	var trailing json.RawMessage
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		if err == nil {
			return errors.New("unexpected trailing JSON content")
		}
		return err
	}
	return nil
}

func systemActionOptionsFromRequest(body *SystemActionRequest) controlsvc.SystemActionOptions {
	if body == nil {
		return controlsvc.SystemActionOptions{}
	}
	opts := controlsvc.SystemActionOptions{
		DeadlineSeconds: body.DeadlineSeconds,
		Force:           body.Force,
	}
	if body.Reason != nil {
		opts.Reason = *body.Reason
	}
	return opts
}
