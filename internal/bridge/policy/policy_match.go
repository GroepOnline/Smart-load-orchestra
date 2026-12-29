package policy

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"strings"
)

// bucketFor maps a delivery onto a stable [0,100) slice. The input is
// "repo\ndelivery_id" hashed with SHA-256 so the result is identical on
// every platform and independent of iteration order.
func BucketFor(repo, deliveryID string) int {
	sum := sha256.Sum256([]byte(repo + "\n" + deliveryID))
	return int(binary.BigEndian.Uint64(sum[:8]) % 100)
}

func (s *CanarySelector) MatchesRepo(repo string) bool {
	if len(s.Repos) == 0 {
		return true
	}
	for _, candidate := range s.Repos {
		if strings.EqualFold(candidate, repo) {
			return true
		}
	}
	return false
}

func (s *CanarySelector) MatchesLabels(labels []string) bool {
	if len(s.Labels) == 0 {
		return true
	}
	if s.LabelMode == "any" {
		for _, want := range s.Labels {
			for _, have := range labels {
				if strings.EqualFold(want, have) {
					return true
				}
			}
		}
		return false
	}
	for _, want := range s.Labels {
		found := false
		for _, have := range labels {
			if strings.EqualFold(want, have) {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

func matchesExactName(candidates []string, actual string) bool {
	if len(candidates) == 0 {
		return true
	}
	if actual == "" {
		return false
	}
	for _, candidate := range candidates {
		if candidate == actual {
			return true
		}
	}
	return false
}

func (s *CanarySelector) matchesJobIdentity(job WebhookJob) bool {
	return matchesExactName(s.Workflows, job.Workflow) && matchesExactName(s.Jobs, job.JobName)
}

func (s *CanarySelector) missingJobIdentity(job WebhookJob) bool {
	return (len(s.Workflows) > 0 && job.Workflow == "") || (len(s.Jobs) > 0 && job.JobName == "")
}

func ValidBridgeGitSHA(v string) bool {
	if len(v) != 40 || v != strings.ToLower(v) {
		return false
	}
	_, err := hex.DecodeString(v)
	return err == nil
}

// rolloutIdentity is the stable cohort-bucketing identity. Real workflow_job
// input buckets by run/job/attempt, so webhook redelivery cannot move the same
// GitHub job in or out of the canary slice. Legacy dry-run fixtures without
// run identity fall back to their explicit delivery id.
func RolloutIdentity(job WebhookJob) string {
	if StableRunIdentity(job) {
		return fmt.Sprintf("workflow-job:%d:%d:%d", job.RunID, job.WorkflowJobID, job.RunAttempt)
	}
	return job.DeliveryID
}

func (p *CanaryPolicy) MatchSelector(job WebhookJob) *CanarySelector {
	for i := range p.Selectors {
		s := &p.Selectors[i]
		if s.MatchesRepo(job.Repo) && s.MatchesLabels(job.Labels) && s.matchesJobIdentity(job) {
			return s
		}
	}
	return nil
}

func (p *CanaryPolicy) missingJobIdentity(job WebhookJob) bool {
	for i := range p.Selectors {
		s := &p.Selectors[i]
		if s.MatchesRepo(job.Repo) && s.MatchesLabels(job.Labels) && s.missingJobIdentity(job) {
			return true
		}
	}
	return false
}

// decide evaluates one delivery. Selected reports whether the delivery is
// inside the rollout slice: every matched delivery under live, matched
// deliveries whose bucket is below canary_percent under canary, and — as a
// preview of the canary slice — the same bucket rule under shadow. The
// routing decision is side-effect-free; each command gates its own side effect.
func (p *CanaryPolicy) Decide(job WebhookJob) RouteDecision {
	d := RouteDecision{
		Mode:   string(p.DispatchMode),
		Bucket: BucketFor(job.Repo, RolloutIdentity(job)),
	}
	sel := p.MatchSelector(job)
	if sel == nil {
		if p.missingJobIdentity(job) {
			d.Reason = "job_identity_missing"
		} else {
			d.Reason = "no_selector_match"
		}
		return d
	}
	d.Selector = sel.Name
	if p.DispatchMode != ModeShadow {
		if job.HeadSHA == "" || job.CurrentHeadSHA == "" {
			d.Reason = "head_metadata_missing"
			return d
		}
		if !ValidBridgeGitSHA(job.HeadSHA) || !ValidBridgeGitSHA(job.CurrentHeadSHA) {
			d.Reason = "head_metadata_invalid"
			return d
		}
		if job.HeadSHA != job.CurrentHeadSHA {
			d.Reason = "stale_commit"
			return d
		}
	}
	inSlice := d.Bucket < p.CanaryPercent
	switch p.DispatchMode {
	case ModeLive:
		d.Selected = true
		d.Reason = "live_mode"
	case ModeCanary:
		d.Selected = inSlice
		if inSlice {
			d.Reason = "canary_bucket_selected"
		} else {
			d.Reason = "canary_bucket_skipped"
		}
	default:
		d.Selected = inSlice
		if inSlice {
			d.Reason = "shadow_observe_selected"
		} else {
			d.Reason = "shadow_observe_skipped"
		}
	}
	return d
}
