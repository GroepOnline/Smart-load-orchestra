package control

import (
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	authgo "github.com/GroepOnline/chefgroep-auth/packages/auth-go"
)

func TestAuditEventDataPreservesDelegatedActorChain(t *testing.T) {
	act := &authgo.ActorClaim{
		Sub:      "service:spoor",
		ClientID: "spoor",
		Act: &authgo.ActorClaim{
			Sub:      "service:chef-hub",
			ClientID: "chef-hub",
		},
	}
	opts := MutateOptions{
		Reviewer: "user:alice",
		Actor:    act,
	}

	regData := registrationTransitionEventData(domain.DecisionApprove, domain.Registration{ID: "reg-1", Status: domain.RegistrationApproved, Revision: 2}, nil, opts)
	if got, ok := regData["act"].(*authgo.ActorClaim); !ok || got != act {
		t.Fatalf("registration audit data missing act chain: got %#v", regData["act"])
	}

	sysData := systemTransitionEventData(domain.SystemApprove, domain.System{ID: "sys-1", Status: domain.SystemStatus("active"), Revision: 2}, opts, 1)
	if got, ok := sysData["act"].(*authgo.ActorClaim); !ok || got != act {
		t.Fatalf("system audit data missing act chain: got %#v", sysData["act"])
	}
}
