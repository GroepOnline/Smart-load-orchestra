package control

import (
	"bytes"
	"encoding/json"
)

// UnmarshalJSON enforces the JobAdmission additionalProperties:false contract.
// The generated type otherwise silently drops client-supplied server-owned or
// unknown fields before domain validation can reject them.
func (j *JobAdmission) UnmarshalJSON(data []byte) error {
	type jobAdmissionAlias JobAdmission
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	return decoder.Decode((*jobAdmissionAlias)(j))
}
