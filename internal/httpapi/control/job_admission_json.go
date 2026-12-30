package control

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
)

// UnmarshalJSON enforces the JobAdmission additionalProperties:false contract.
// The generated type otherwise silently drops client-supplied server-owned or
// unknown fields before domain validation can reject them.
func (j *JobAdmission) UnmarshalJSON(data []byte) error {
	type jobAdmissionAlias JobAdmission
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode((*jobAdmissionAlias)(j)); err != nil {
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
