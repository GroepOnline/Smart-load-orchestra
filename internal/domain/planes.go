package domain

import "fmt"

type Plane = string

const (
	Control   Plane = "control"
	Node      Plane = "node"
	Telemetry Plane = "telemetry"
)

func ValidatePlanes(planes []Plane) error {
	if len(planes) == 0 {
		return fmt.Errorf("at least one plane is required")
	}
	seen := make(map[Plane]bool, len(planes))
	for _, plane := range planes {
		switch plane {
		case Control, Node, Telemetry:
		default:
			return fmt.Errorf("unknown plane %q", plane)
		}
		if seen[plane] {
			return fmt.Errorf("duplicate plane %q", plane)
		}
		seen[plane] = true
	}
	return nil
}
