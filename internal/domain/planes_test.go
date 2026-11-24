package domain

import "testing"

func TestValidatePlanes(t *testing.T) {
	for _, tt := range []struct {
		planes    []Plane
		wantError bool
	}{
		{nil, true},
		{[]Plane{Control, Node, Telemetry}, false},
		{[]Plane{Node, Node}, true},
		{[]Plane{"unknown"}, true},
	} {
		if err := ValidatePlanes(tt.planes); (err != nil) != tt.wantError {
			t.Errorf("ValidatePlanes(%v) = %v; want error %v", tt.planes, err, tt.wantError)
		}
	}
}
