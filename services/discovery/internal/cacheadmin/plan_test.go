package cacheadmin

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func fixturePlan() Plan {
	p := Plan{Version: 1}
	for zone := range 3 {
		z := Zone{Name: fmt.Sprintf("zone-%d", zone)}
		for shard := range 3 {
			a := fmt.Sprintf("127.0.0.1:%d", 20000+zone*3+shard)
			z.Nodes = append(z.Nodes, Endpoint{Address: a, PeerAddress: a})
		}
		p.Zones = append(p.Zones, z)
	}
	return p
}

func joinedStates(t *testing.T) []State {
	t.Helper()
	nodes, err := fixturePlan().Nodes()
	if err != nil {
		t.Fatal(err)
	}
	states := make([]State, len(nodes))
	for i, node := range nodes {
		states[i] = State{Node: node, ID: fmt.Sprintf("%040x", i+1), Members: map[string]bool{}}
	}
	for i := range states {
		for _, other := range states {
			states[i].Members[other.ID] = true
		}
	}
	return states
}

func readyStates(t *testing.T) []State {
	t.Helper()
	states := joinedStates(t)
	for i := range states {
		shard := states[i].Node.Shard
		primary := (shard%3)*3 + shard
		states[i].ClusterOK, states[i].Linked = true, true
		if i == primary {
			states[i].Slots = []SlotRange{partition(shard, 3)}
		} else {
			states[i].Master = states[primary].ID
		}
	}
	return states
}

func TestPlanDistributesEverySlotAndPrimaryAcrossZones(t *testing.T) {
	for _, count := range []int{3, 4, 9, 16, 128} {
		previous := -1
		zones := [3]int{}
		for shard := range count {
			r := partition(shard, count)
			if r.First != previous+1 || r.Last < r.First {
				t.Fatal("slot partition has a gap or empty range")
			}
			previous = r.Last
			zones[shard%3]++
		}
		if previous != slotCount-1 {
			t.Fatal("not all native slots assigned")
		}
		for _, a := range zones {
			for _, b := range zones {
				if a-b > 1 {
					t.Fatal("unbalanced primaries")
				}
			}
		}
	}
}

func TestReadPlanRejectsUnsafeInput(t *testing.T) {
	valid, _ := json.Marshal(fixturePlan())
	for name, body := range map[string]string{
		"valid": string(valid), "unknown": strings.Replace(string(valid), `"version":1`, `"version":1,"ignored":true`, 1),
		"trailing": string(valid) + ` {}`, "oversized": string(valid) + strings.Repeat(" ", 1<<20),
		"invalid port":   strings.ReplaceAll(string(valid), "20000", "99999"),
		"credentials":    strings.ReplaceAll(string(valid), "127.0.0.1:20000", "user:password@host:20000"),
		"duplicate zone": strings.ReplaceAll(string(valid), "zone-2", "zone-1"),
		"wrong version":  strings.Replace(string(valid), `"version":1`, `"version":2`, 1),
	} {
		t.Run(name, func(t *testing.T) {
			p := filepath.Join(t.TempDir(), "plan.json")
			if err := os.WriteFile(p, []byte(body), 0600); err != nil {
				t.Fatal(err)
			}
			_, err := ReadPlan(p)
			if (err == nil) != (name == "valid") {
				t.Fatal("unexpected validation result", err)
			}
		})
	}
}

func TestReadyTopologyIsAnIdempotentNoOp(t *testing.T) {
	if action, err := Next(readyStates(t)); err != nil || action.Kind != "" {
		t.Fatal(action, err)
	}
}

func TestBootstrapResumesPartialAllocationWithoutMovingExistingSlots(t *testing.T) {
	states := joinedStates(t)
	states[0].Slots = []SlotRange{{0, 100}}
	a, err := Next(states)
	if err != nil || a.Kind != "slots" || a.Target != 0 || a.Slots != (SlotRange{101, 5460}) {
		t.Fatal(a, err)
	}
	for shard := range 3 {
		primary := (shard%3)*3 + shard
		states[primary].Slots = []SlotRange{partition(shard, 3)}
	}
	a, err = Next(states)
	if err != nil || a.Kind != "replicate" || a.Master != states[(states[a.Target].Node.Shard%3)*3+states[a.Target].Node.Shard].ID {
		t.Fatal(a, err)
	}
}

func TestForeignMembersRejectAllMutationsBeforeJoining(t *testing.T) {
	states := joinedStates(t)
	delete(states[0].Members, states[1].ID)
	states[8].Members[strings.Repeat("f", 40)] = true
	if _, err := Next(states); err == nil {
		t.Fatal("joined before inspecting a foreign member in another node")
	}
}

func TestUnsafeIdentityAndDataNeverTriggerDestructiveRepair(t *testing.T) {
	for name, change := range map[string]func([]State){
		"duplicate identity":     func(s []State) { s[8].ID = s[0].ID },
		"foreign slots":          func(s []State) { s[0].Slots = []SlotRange{{0, slotCount - 1}} },
		"foreign replica master": func(s []State) { s[3].Master = s[4].ID },
		"unknown master":         func(s []State) { s[3].Master = strings.Repeat("f", 40) },
		"data holding node":      func(s []State) { s[0].Slots = nil; s[0].Keys = 1 },
		"unordered observations": func(s []State) { s[0].Node.Shard = 2 },
	} {
		t.Run(name, func(t *testing.T) {
			s := readyStates(t)
			change(s)
			if _, err := Next(s); err == nil {
				t.Fatal("unsafe topology accepted")
			}
		})
	}
}

func TestHealthyRecoveredClusterRestoresBalancedPrimariesOnlyAfterReplication(t *testing.T) {
	states := readyStates(t)
	states[3].Slots, states[0].Slots = states[0].Slots, nil
	states[3].Master = ""
	states[0].Master, states[6].Master = states[3].ID, states[3].ID
	states[0].Linked = false
	if a, err := Next(states); err != nil || a.Kind != "wait" {
		t.Fatal("promoted before synchronization", a, err)
	}
	states[0].Linked = true
	if a, err := Next(states); err != nil || a.Kind != "failover" || a.Target != 0 {
		t.Fatal(a, err)
	}
}

func TestGossipDisagreementWaitsWithoutChangingSlotOwnership(t *testing.T) {
	states := readyStates(t)
	states[3].Master = ""
	states[3].Slots = append([]SlotRange(nil), states[0].Slots...)
	if a, err := Next(states); err != nil || a.Kind != "wait" {
		t.Fatal(a, err)
	}
}

func TestClusterNodesParsingRejectsAmbiguousAndMigratingReplies(t *testing.T) {
	id, other := strings.Repeat("1", 40), strings.Repeat("2", 40)
	line := id + " 127.0.0.1:6379@16379,redis myself,master - 0 0 1 connected 0-5460\n"
	if s, err := parseNodes(line, id); err != nil || len(s.Slots) != 1 || s.Slots[0] != (SlotRange{0, 5460}) {
		t.Fatal(s, err)
	}
	for _, raw := range []string{line + line, strings.Replace(line, "0-5460", "-1", 1), strings.Replace(line, "0-5460", "[4->-"+other+"]", 1), strings.Replace(line, "0-5460", "0-16384", 1), strings.Replace(line, "myself,master", "master", 1)} {
		if _, err := parseNodes(raw, id); err == nil {
			t.Fatal("invalid Redis membership reply accepted")
		}
	}
}

func TestUpgradeDefersOnlyVerifiedPristineNodes(t *testing.T) {
	states := joinedStates(t)
	for i := range states {
		states[i].Members = map[string]bool{states[i].ID: true}
	}
	if !pristine(states) {
		t.Fatal("fresh topology not recognized")
	}
	states[8] = State{}
	if !pristine(states) {
		t.Fatal("first-zone installation cannot proceed before other zones exist")
	}
	states[0].Slots = []SlotRange{{0, 100}}
	if pristine(states) {
		t.Fatal("partial bootstrap was incorrectly skipped")
	}
	states[0].Slots = nil
	states[0].Members[states[1].ID] = true
	if pristine(states) {
		t.Fatal("previously joined topology was incorrectly skipped")
	}
	if pristine(nil) || pristine(make([]State, 9)) {
		t.Fatal("unreachable topology was accepted as pristine")
	}
}

func TestUnassignedDataIsRejectedBeforeAnyMeet(t *testing.T) {
	states := joinedStates(t)
	delete(states[0].Members, states[1].ID)
	states[8].Keys = 1
	if _, err := Next(states); err == nil {
		t.Fatal("joined a data-holding unassigned primary")
	}
}
