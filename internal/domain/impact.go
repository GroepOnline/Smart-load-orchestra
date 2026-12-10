package domain

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"sort"
	"strings"
	"time"
)

const impactIdentityVersion = "1.0"

type impactIdentityCanonical struct {
	IdentityVersion   string             `json:"identity_version"`
	WorkloadID        string             `json:"workload_id"`
	WorkloadVersion   string             `json:"workload_version"`
	Repo              string             `json:"repo"`
	SourceID          string             `json:"source_id"`
	HeadSHA           string             `json:"head_sha"`
	TreeSHA           string             `json:"tree_sha"`
	Command           string             `json:"command"`
	LockfileDigest    string             `json:"lockfile_digest"`
	Platform          string             `json:"platform"`
	TrustTier         string             `json:"trust_tier"`
	PolicyDigest      string             `json:"policy_digest"`
	ScanFreshnessSec  int64              `json:"scan_freshness_sec"`
	DependencyClosure []ImpactDependency `json:"dependency_closure"`
	UnknownChanges    bool               `json:"unknown_changes"`
}

// ImpactIdentitySHA256 is the canonical queued-work identity for impact-aware
// jobs. ScannedAt is intentionally excluded: it is evidence freshness, not an
// input that changes what the workload is.
func (j Job) ImpactIdentitySHA256() string {
	if j.Impact == nil {
		return ""
	}
	closure := append([]ImpactDependency(nil), j.Impact.DependencyClosure...)
	sort.Slice(closure, func(i, k int) bool {
		if closure[i].Name == closure[k].Name {
			return closure[i].Digest < closure[k].Digest
		}
		return closure[i].Name < closure[k].Name
	})
	canonical := impactIdentityCanonical{
		IdentityVersion:   impactIdentityVersion,
		WorkloadID:        j.Impact.WorkloadID,
		WorkloadVersion:   j.Impact.WorkloadVersion,
		Repo:              j.Impact.Repo,
		SourceID:          j.SourceID,
		HeadSHA:           j.Impact.HeadSHA,
		TreeSHA:           j.Impact.TreeSHA,
		Command:           j.Impact.Command,
		LockfileDigest:    j.Impact.LockfileDigest,
		Platform:          j.Impact.Platform,
		TrustTier:         j.TrustTier,
		PolicyDigest:      j.Impact.PolicyDigest,
		ScanFreshnessSec:  j.Impact.ScanFreshnessSec,
		DependencyClosure: closure,
		UnknownChanges:    j.Impact.UnknownChanges,
	}
	raw, err := json.Marshal(canonical)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(raw)
	return "sha256:" + hex.EncodeToString(sum[:])
}

// ScanFreshAt reports whether the scan evidence may authorize reuse at now.
// Note: ScanFreshnessSec and ScannedAt are producer-asserted values, not
// control-plane verified facts. The control plane enforces only the pair
// against each other (age < scan_freshness_sec); it deliberately does not
// bound the magnitude, because freshness policy is Class-C data owned by
// the admission policy, not by this type. Callers must treat a huge
// scan_freshness_sec as trusted-producer input, not as verified freshness.
func (i JobImpact) ScanFreshAt(now time.Time) bool {
	age := now.Unix() - i.ScannedAt.Unix()
	return age >= 0 && age < i.ScanFreshnessSec
}

func validSHA256Digest(v string) bool {
	if !strings.HasPrefix(v, "sha256:") || len(v) != len("sha256:")+64 {
		return false
	}
	_, err := hex.DecodeString(strings.TrimPrefix(v, "sha256:"))
	return err == nil && v == strings.ToLower(v)
}

func validGitSHA(v string) bool {
	if len(v) != 40 {
		return false
	}
	_, err := hex.DecodeString(v)
	return err == nil && v == strings.ToLower(v)
}
