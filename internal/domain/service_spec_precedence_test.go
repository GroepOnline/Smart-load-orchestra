package domain

import (
	"fmt"
	"strings"
	"testing"
)

func TestServiceSpecImageValidationPrecedence(t *testing.T) {
	valid := "example/image@sha256:" + strings.Repeat("a", 64)
	many := map[string]string{}
	for i := range 65 {
		many[fmt.Sprintf("VAR_%d", i)] = "x"
	}
	for _, tc := range []struct {
		name string
		svc  ServiceContainer
		want string
	}{
		{"image before invalid env", ServiceContainer{Image: "mutable:latest", Env: map[string]string{"BAD-KEY": "x"}, Ports: []int32{-1}}, ".image"},
		{"image before entry count", ServiceContainer{Image: "mutable:latest", Env: many}, ".image"},
		{"image before invalid port", ServiceContainer{Image: "mutable:latest", Ports: []int32{-1}}, ".image"},
		{"entry count before invalid port", ServiceContainer{Image: valid, Env: many, Ports: []int32{-1}}, "exceeds maximum"},
		{"env before invalid port", ServiceContainer{Image: valid, Env: map[string]string{"BAD-KEY": "x"}, Ports: []int32{-1}}, ".env"},
		{"ports before readiness", ServiceContainer{Image: valid, Ports: []int32{-1}, Readiness: &ServiceReadinessCheck{TCPPort: -1}}, ".ports"},
		{"readiness before resources", ServiceContainer{Image: valid, Readiness: &ServiceReadinessCheck{TCPPort: -1}, Resources: &ServiceResources{CPUMillis: -1}}, ".readiness"},
		{"resources", ServiceContainer{Image: valid, Resources: &ServiceResources{CPUMillis: -1}}, ".resources"},
		{"valid", ServiceContainer{Image: valid, Env: map[string]string{"OK_1": "x"}, Ports: []int32{1, 65535}}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := validateServiceSpec("services[0]", tc.svc)
			if tc.want == "" {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("validateServiceSpec error=%v, want %s", err, tc.want)
			}
		})
	}
}
