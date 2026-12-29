package control

import (
	"errors"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// ApprovalPolicy configures which guarded mutations require an approved
// Approval record before execution.
type ApprovalPolicy struct {
	Required map[domain.ApprovalAction]bool
	// DeployKeyPrefixes are the lease-key prefixes guarded by the deploy-prod
	// approval action. They are Class-C service-constructor policy data, wired from
	// the chef-server control-plane config.
	DeployKeyPrefixes []string
	// ReviewerScopes are the verified token scopes allowed to approve or
	// reject a pending Approval. They are Class-C policy data: an empty set
	// fails closed instead of letting every authenticated writer self-approve.
	ReviewerScopes []string
	// ConsumeMaxRetries bounds additional approval-consumption CAS rescans. Zero means
	// no retries; production policy sets the exact bound explicitly.
	ConsumeMaxRetries int
}

// Requires reports whether action requires prior approval under the policy.
func (p ApprovalPolicy) Requires(action domain.ApprovalAction) bool {
	return len(p.Required) > 0 && p.Required[action]
}

// GuardsDeployKey reports whether key falls under the configured deploy
// approval boundary.
func (p ApprovalPolicy) GuardsDeployKey(key string) bool {
	if !p.Requires(domain.ApprovalDeployProd) {
		return false
	}
	for _, prefix := range p.DeployKeyPrefixes {
		if strings.HasPrefix(key, prefix) {
			return true
		}
	}
	return false
}

// AllowsReviewer reports whether granted scopes contain at least one
// configured approval-reviewer scope.
func (p ApprovalPolicy) AllowsReviewer(granted []string) bool {
	for _, want := range p.ReviewerScopes {
		for _, got := range granted {
			if got == want {
				return true
			}
		}
	}
	return false
}

// validate enforces the approval-policy invariants independently so that
// Config.validate stays within the cyclomatic-complexity budget.
func (p ApprovalPolicy) validate() error {
	if len(p.ReviewerScopes) == 0 {
		return errors.New("control: ApprovalPolicy.ReviewerScopes must not be empty")
	}
	for _, scope := range p.ReviewerScopes {
		if scope == "" {
			return errors.New("control: ApprovalPolicy.ReviewerScopes must not contain empty scopes")
		}
	}
	if p.ConsumeMaxRetries < 0 {
		return errors.New("control: ApprovalPolicy.ConsumeMaxRetries must not be negative")
	}
	return p.validateDeployKeyPrefixes()
}

func (p ApprovalPolicy) validateDeployKeyPrefixes() error {
	required := p.Requires(domain.ApprovalDeployProd)
	if !required && len(p.DeployKeyPrefixes) > 0 {
		return errors.New("control: ApprovalPolicy.DeployKeyPrefixes require the deploy approval action to be enabled")
	}
	if required && len(p.DeployKeyPrefixes) == 0 {
		return errors.New("control: ApprovalPolicy.DeployKeyPrefixes must not be empty when deploy approval is required")
	}
	canonical := string(domain.ApprovalDeployProd) + ":"
	canonicalConfigured := false
	for _, prefix := range p.DeployKeyPrefixes {
		if prefix == "" {
			return errors.New("control: ApprovalPolicy.DeployKeyPrefixes must not contain empty prefixes")
		}
		if prefix == canonical {
			canonicalConfigured = true
		}
	}
	if required && !canonicalConfigured {
		return errors.New("control: ApprovalPolicy.DeployKeyPrefixes must include the canonical deploy approval prefix")
	}
	return nil
}
