package release

import (
	"encoding/json"

	"github.com/GroepOnline/Smart-load-orchestra/internal/sigstoreverify"
	"github.com/sigstore/sigstore-go/pkg/root"
)

const (
	inTotoStatementV1Type     = "https://in-toto.io/Statement/v1"
	inTotoPayloadType         = "application/vnd.in-toto+json"
	githubActionsOIDCIssuer   = "https://token.actions.githubusercontent.com"
	defaultReleaseWorkflowRel = ".github/workflows/release.yml"
)

var (
	oidFulcioWorkflowRepoV1      = sigstoreverify.OIDFulcioWorkflowRepoV1
	oidFulcioIssuerV2            = sigstoreverify.OIDFulcioIssuerV2
	oidFulcioBuildSignerURIV2    = sigstoreverify.OIDFulcioBuildSignerURIV2
	oidFulcioBuildSignerDigestV2 = sigstoreverify.OIDFulcioBuildSignerDigestV2
	oidFulcioSourceRepoURIV2     = sigstoreverify.OIDFulcioSourceRepoURIV2
	oidFulcioSourceRepoDigestV2  = sigstoreverify.OIDFulcioSourceRepoDigestV2
	oidFulcioSourceRepoRefV2     = sigstoreverify.OIDFulcioSourceRepoRefV2
	oidFulcioRunInvocationURIV2  = sigstoreverify.OIDFulcioRunInvocationURIV2
)

type inTotoSubject struct {
	Name   string            `json:"name"`
	Digest map[string]string `json:"digest"`
}

type slsaResourceDescriptor struct {
	URI    string            `json:"uri"`
	Digest map[string]string `json:"digest"`
}

type slsaProvenancePredicate struct {
	BuildDefinition struct {
		ResolvedDependencies []slsaResourceDescriptor `json:"resolvedDependencies"`
	} `json:"buildDefinition"`
	RunDetails struct {
		Metadata struct {
			InvocationID string `json:"invocationId"`
		} `json:"metadata"`
	} `json:"runDetails"`
}

type inTotoStatement struct {
	Type          string                  `json:"_type"`
	PredicateType string                  `json:"predicateType"`
	Subject       []inTotoSubject         `json:"subject"`
	Predicate     slsaProvenancePredicate `json:"predicate"`
}

func verifyAttestationBundleWithInvocation(
	rawBundle json.RawMessage,
	expectedRepo string,
	expectedSignerWorkflow string,
	expectedDigest string,
	expectedSourceSHA string,
	expectedSourceRef string,
	requireInvocationIdentity bool,
	trustedMaterial root.TrustedMaterial,
) (VerifiedBuildInvocation, error) {
	verified, err := sigstoreverify.VerifyOfflineBundle(rawBundle, sigstoreverify.BundleOptions{
		ExpectedDigest:         expectedDigest,
		ExpectedIssuer:         githubActionsOIDCIssuer,
		ExpectedRepo:           expectedRepo,
		ExpectedSignerWorkflow: expectedSignerWorkflow,
		ExpectedSourceSHA:      expectedSourceSHA,
		ExpectedSourceRef:      expectedSourceRef,
		TrustedMaterial:        trustedMaterial,
	})
	if err != nil {
		return VerifiedBuildInvocation{}, err
	}
	return verifySLSAStatementWithInvocation(
		verified.Payload, expectedRepo, expectedDigest, expectedSourceSHA,
		verified.InvocationURI, requireInvocationIdentity,
	)
}
