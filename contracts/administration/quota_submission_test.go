package administration

import (
	"bytes"
	"testing"

	"github.com/google/uuid"
)

func TestQuotaSubmissionSeparatesDurableAcceptanceFromCompletion(t *testing.T) {
	ref := CommandReference{ID: uuid.NewString(), ActorID: uuid.NewString(), BindingHash: bytes.Repeat([]byte{7}, 32)}
	previous, limit := int64(0), int64(1<<50)
	receipt := Receipt{CommandID: ref.ID, BindingHash: bytes.Clone(ref.BindingHash), PreviousLimitBytes: &previous, LimitBytes: &limit}
	accepted := AcceptedQuota(ref)
	completed := CompletedQuota(ref, receipt)
	if !accepted.ValidFor(ref) || !completed.ValidFor(ref) {
		t.Fatal("valid handoff rejected")
	}
	cases := map[string]QuotaSubmission{
		"pending with receipt":     {CommandID: ref.ID, ActorID: ref.ActorID, BindingHash: ref.BindingHash, State: "ACCEPTED", Receipt: &receipt},
		"complete without receipt": {CommandID: ref.ID, ActorID: ref.ActorID, BindingHash: ref.BindingHash, State: "COMPLETE"},
		"unknown progress":         {CommandID: ref.ID, ActorID: ref.ActorID, BindingHash: ref.BindingHash, State: "RUNNING"},
	}
	for name, result := range cases {
		t.Run(name, func(t *testing.T) {
			if result.ValidFor(ref) {
				t.Fatal("ambiguous outcome accepted")
			}
		})
	}
	for _, mutate := range []func(*CommandReference){
		func(v *CommandReference) { v.ActorID = uuid.NewString() },
		func(v *CommandReference) { v.ID = uuid.NewString() },
		func(v *CommandReference) { v.BindingHash = bytes.Repeat([]byte{8}, 32) },
		func(v *CommandReference) { v.ID = uuid.Nil.String() },
		func(v *CommandReference) { v.ActorID = "invalid" },
		func(v *CommandReference) { v.BindingHash = nil },
	} {
		other := ref
		mutate(&other)
		if accepted.ValidFor(other) || completed.ValidFor(other) {
			t.Fatal("handoff escaped its immutable reference")
		}
	}
	previous, limit = 9, 9
	if *completed.Receipt.PreviousLimitBytes != 0 || *completed.Receipt.LimitBytes != 1<<50 {
		t.Fatal("caller mutated terminal amounts")
	}
	receipt.BindingHash[0] = 9
	ref.BindingHash[1] = 9
	if completed.Receipt.BindingHash[0] != 7 || completed.BindingHash[1] != 7 || accepted.BindingHash[1] != 7 {
		t.Fatal("caller mutated retained binding")
	}
}

func TestQuotaReceiptRequiresOneTerminalOutcome(t *testing.T) {
	zero, max, negative, overflow := int64(0), int64(1<<50), int64(-1), int64(1<<50+1)
	base := Receipt{CommandID: uuid.NewString(), BindingHash: bytes.Repeat([]byte{1}, 32)}
	for _, code := range []string{"version_conflict", "resource_not_found", "state_conflict"} {
		out := base
		out.ErrorCode = code
		if !out.Valid() {
			t.Fatal("valid rejection lost", code)
		}
		out.LimitBytes = &zero
		if out.Valid() {
			t.Fatal("rejection carried success data", code)
		}
	}
	cases := []struct {
		previous, limit *int64
		code            string
		valid           bool
	}{
		{&zero, &max, "", true}, {&max, &zero, "", true},
		{nil, nil, "", false}, {&zero, nil, "", false}, {nil, &zero, "", false},
		{&negative, &zero, "", false}, {&zero, &negative, "", false}, {&overflow, &zero, "", false}, {&zero, &overflow, "", false},
		{nil, nil, "dependency_unavailable", false}, {&zero, &zero, "version_conflict", false},
	}
	for _, tc := range cases {
		out := base
		out.PreviousLimitBytes = tc.previous
		out.LimitBytes = tc.limit
		out.ErrorCode = tc.code
		if out.Valid() != tc.valid {
			t.Fatalf("invalid terminal result: %+v", tc)
		}
	}
}
