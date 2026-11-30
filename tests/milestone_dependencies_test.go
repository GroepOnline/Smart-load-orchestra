package tests

import (
	"errors"
	"testing"

	"github.com/actions/scaleset"
	"github.com/containerd/cgroups/v3/cgroup2"
)

// Exercise the future adapter dependencies without creating a runner,
// making a GitHub request, or touching the host cgroup filesystem.
func TestMilestoneScaleSetRejectsInvalidScope(t *testing.T) {
	client, err := scaleset.NewClientWithPersonalAccessToken(scaleset.NewClientWithPersonalAccessTokenConfig{
		GitHubConfigURL: "https://github.com/example/repo/unexpected",
	})
	if client != nil || !errors.Is(err, scaleset.ErrInvalidGitHubConfigURL) {
		t.Fatalf("invalid scale-set scope: got client=%v error=%v", client != nil, err)
	}
}

func TestMilestoneCgroupPathValidation(t *testing.T) {
	if err := cgroup2.VerifyGroupPath("/chef-test/workload"); err != nil {
		t.Fatalf("clean absolute cgroup path: %v", err)
	}
	for _, path := range []string{"relative", "/chef-test/../other", "/sys/fs/cgroup/chef-test"} {
		if err := cgroup2.VerifyGroupPath(path); !errors.Is(err, cgroup2.ErrInvalidGroupPath) {
			t.Errorf("unsafe cgroup path %q: got %v", path, err)
		}
	}
}
