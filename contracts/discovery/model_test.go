package discovery

import (
	"testing"

	"github.com/google/uuid"
)

func TestCandidateProofRequiresCompleteCanonicalEnvelope(t *testing.T) {
	revision := Revision{OwnerID: uuid.NewString(), RecoveryEpoch: uuid.NewString(), Generation: 1, Revision: 7}
	valid := Candidates{Revision: revision, Complete: true, IDs: []string{uuid.NewString()}}
	for _, item := range []Candidates{valid, {Revision: revision, Complete: true, IDs: []string{}}} {
		if !item.ValidFor(revision) {
			t.Fatal("complete canonical proof rejected", item)
		}
	}
	cases := []func(*Candidates){
		func(c *Candidates) { c.Complete = false },
		func(c *Candidates) { c.IDs = nil },
		func(c *Candidates) { c.IDs = []string{"invalid"} },
		func(c *Candidates) { c.IDs = append(c.IDs, c.IDs[0]) },
		func(c *Candidates) { c.IDs = make([]string, CandidateLimit+1) },
		func(c *Candidates) { c.Generation++ },
		func(c *Candidates) { c.Revision.Revision++ },
		func(c *Candidates) { c.RecoveryEpoch = uuid.NewString() },
		func(c *Candidates) { c.OwnerID = uuid.NewString() },
		func(c *Candidates) { c.Tombstoned = true },
	}
	for _, change := range cases {
		copy := valid
		copy.IDs = append([]string{}, valid.IDs...)
		change(&copy)
		if copy.ValidFor(revision) {
			t.Fatal("malformed or stale proof accepted", copy)
		}
	}
	for _, bad := range []Revision{{}, {OwnerID: revision.OwnerID, RecoveryEpoch: revision.RecoveryEpoch, Generation: 1}} {
		if (Candidates{Revision: bad, Complete: true, IDs: []string{}}).ValidFor(bad) {
			t.Fatal("invalid authority revision accepted", bad)
		}
	}
}
