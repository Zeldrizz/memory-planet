package postgres

import (
	"context"
	"crypto/sha256"
	"testing"
	"time"

	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/fault"
)

func TestRelationInputScopes(t *testing.T) {
	actor := "00000000-0000-0000-0000-000000000001"
	peer := "adfc0d35-6c8a-40b3-a994-ce91a4ad7e93"
	id := "a1c7d153-b9aa-4637-88b6-7800a03ca154"
	for _, tc := range []struct {
		input relationInput
		scope string
	}{
		{relationInput{Action: "REQUEST", Peer: peer}, "POST /api/v1/friend-requests"},
		{relationInput{Action: "ACCEPT", Resource: id, Version: 1}, "POST /api/v1/friend-requests/" + id + "/accept"},
		{relationInput{Action: "CANCEL", Resource: id, Version: 2}, "DELETE /api/v1/friend-requests/" + id},
		{relationInput{Action: "BLOCK", Peer: peer}, "PUT /api/v1/me/blocks/" + peer},
		{relationInput{Action: "UNBLOCK", Peer: peer}, "DELETE /api/v1/me/blocks/" + peer},
		{relationInput{Action: "UNFRIEND", Peer: peer}, "DELETE /api/v1/friends/" + peer},
	} {
		if err := tc.input.validate(tc.scope, false); err != nil {
			t.Fatal(tc.input, err)
		}
		if err := tc.input.validate("POST /api/v1/memories", false); fault.Code(err) != "invalid_request" {
			t.Fatal("wrong route accepted")
		}
		resolved := tc.input
		resolved.Peer = peer
		if err := resolved.validate(tc.scope, true); err != nil {
			t.Fatal("resolved input", err)
		}
	}
	for _, in := range []relationInput{{Action: "DELETE_TABLE", Peer: peer}, {Action: "REQUEST", Peer: "bad"}, {Action: "ACCEPT", Resource: id}, {Action: "BLOCK", Peer: peer, Version: 1}} {
		if in.validate("POST /api/v1/friend-requests", false) == nil {
			t.Fatal("invalid variant accepted")
		}
	}
	r := &RoutedRelations{}
	c := memory.Command{Actor: actor, Scope: "PUT /api/v1/me/blocks/" + actor, Key: "key", Hash: make([]byte, 32)}
	if _, err := r.RestrictPerson(context.Background(), access.Snapshot{Actor: actor}, c, actor, "block"); fault.Code(err) != "operation_not_allowed" {
		t.Fatal("self restriction reached SQL", err)
	}
}

func TestRelationBindingIncludesTargetAndReservedResult(t *testing.T) {
	base := relationCommand{actor: "00000000-0000-0000-0000-000000000001", resource: "a1c7d153-b9aa-4637-88b6-7800a03ca154",
		scope: "POST /api/v1/friend-requests", epoch: "adfc0d35-6c8a-40b3-a994-ce91a4ad7e93", keyHash: []byte("key"), requestHash: []byte("request"), input: relationInput{Action: "REQUEST", Peer: "adfc0d35-6c8a-40b3-a994-ce91a4ad7e93"}}
	expected := relationBinding(base)
	if expected == sha256.Sum256(nil) {
		t.Fatal("empty binding")
	}
	for _, change := range []func(*relationCommand){
		func(w *relationCommand) { w.actor = "changed" }, func(w *relationCommand) { w.input.Peer = "changed" },
		func(w *relationCommand) { w.resource = "changed" }, func(w *relationCommand) { w.scope = "changed" },
		func(w *relationCommand) { w.keyHash = []byte("different") }, func(w *relationCommand) { w.requestHash = []byte("different") }, func(w *relationCommand) { w.epoch = "changed" },
		func(w *relationCommand) { w.created = time.Now().UTC() },
	} {
		other := base
		change(&other)
		if relationBinding(other) == expected {
			t.Fatal("binding omitted command property")
		}
	}
}
