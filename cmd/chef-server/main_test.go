package main

import (
	"os"
	"testing"
)

func TestMainAcceptsConfiguredPlanes(t *testing.T) {
	args := os.Args
	t.Cleanup(func() { os.Args = args })
	os.Args = []string{"chef-server", "--planes=node,telemetry"}
	main()
}

func TestRun(t *testing.T) {
	for _, tt := range []struct {
		args      []string
		wantError bool
	}{
		{nil, false},
		{[]string{"--planes=node"}, false},
		{[]string{"--planes=node,node"}, true},
		{[]string{"--planes="}, true},
		{[]string{"--planes=unknown"}, true},
		{[]string{"--unknown"}, true},
		{[]string{"node"}, true},
	} {
		if err := run(tt.args); (err != nil) != tt.wantError {
			t.Errorf("run(%v) = %v; want error %v", tt.args, err, tt.wantError)
		}
	}
}
