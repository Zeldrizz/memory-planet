// Package cacheadmin initializes the native cache topology without deleting
// slots, resetting node identities, or silently accepting foreign members.
package cacheadmin

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"regexp"
	"strconv"
	"strings"
)

const slotCount = 16384

type Endpoint struct {
	Address     string `json:"address"`
	PeerAddress string `json:"peer_address"`
}

type Zone struct {
	Name  string     `json:"name"`
	Nodes []Endpoint `json:"nodes"`
}

type Plan struct {
	Version int    `json:"version"`
	Zones   []Zone `json:"zones"`
}

type Node struct {
	Endpoint
	Zone, Shard int
}

func ReadPlan(path string) (Plan, error) {
	file, err := os.Open(path)
	if err != nil {
		return Plan{}, errors.New("read Redis topology plan")
	}
	defer file.Close()
	raw, err := io.ReadAll(io.LimitReader(file, (1<<20)+1))
	if err != nil || len(raw) > 1<<20 {
		return Plan{}, errors.New("Redis topology plan exceeds read budget")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	var p Plan
	if err = decoder.Decode(&p); err != nil {
		return Plan{}, errors.New("invalid Redis topology JSON")
	}
	if decoder.Decode(new(any)) != io.EOF {
		return Plan{}, errors.New("trailing Redis topology data")
	}
	_, err = p.Nodes()
	return p, err
}

func validEndpoint(address string) bool {
	host, port, err := net.SplitHostPort(address)
	n, parse := strconv.Atoi(port)
	return err == nil && parse == nil && n > 0 && n <= 55535 && host != "" &&
		!strings.ContainsAny(host, " /@?#\r\n\t")
}

func (p Plan) Nodes() ([]Node, error) {
	if p.Version != 1 || len(p.Zones) != 3 {
		return nil, errors.New("Redis cluster requires version 1 and three explicit zones")
	}
	shards := len(p.Zones[0].Nodes)
	if shards < 3 || shards > slotCount {
		return nil, errors.New("Redis cluster shard count outside native slot range")
	}
	names, addresses, peers := map[string]bool{}, map[string]bool{}, map[string]bool{}
	nodes := make([]Node, 0, len(p.Zones)*shards)
	zoneName := regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)
	for z, zone := range p.Zones {
		if !zoneName.MatchString(zone.Name) || names[zone.Name] || len(zone.Nodes) != shards {
			return nil, errors.New("Redis zones must be distinct and contain equal shard counts")
		}
		names[zone.Name] = true
		for i, endpoint := range zone.Nodes {
			if !validEndpoint(endpoint.Address) || !validEndpoint(endpoint.PeerAddress) || addresses[endpoint.Address] || peers[endpoint.PeerAddress] {
				return nil, errors.New("invalid or duplicate Redis endpoint")
			}
			_, clientPort, _ := net.SplitHostPort(endpoint.Address)
			_, peerPort, _ := net.SplitHostPort(endpoint.PeerAddress)
			if clientPort != peerPort {
				return nil, errors.New("Redis client and peer TLS ports must agree")
			}
			addresses[endpoint.Address], peers[endpoint.PeerAddress] = true, true
			nodes = append(nodes, Node{Endpoint: endpoint, Zone: z, Shard: i})
		}
	}
	return nodes, nil
}

type SlotRange struct{ First, Last int }

func partition(shard, count int) SlotRange {
	return SlotRange{shard * slotCount / count, (shard+1)*slotCount/count - 1}
}

type State struct {
	Node              Node
	ID                string
	Members           map[string]bool
	Master            string
	Slots             []SlotRange
	Keys              int64
	ClusterOK, Linked bool
}

type Action struct {
	Kind         string
	Target, Peer int
	Master       string
	Slots        SlotRange
}

// Next computes one monotonic change from freshly observed state. An empty
// kind means the topology is ready; wait never authorizes a mutation.
func Next(states []State) (Action, error) {
	if len(states) < 9 || len(states)%3 != 0 {
		return Action{}, errors.New("incomplete Redis observations")
	}
	shards := len(states) / 3
	ids := make(map[string]int, len(states))
	for i, state := range states {
		if state.Node.Zone < 0 || state.Node.Zone >= 3 || state.Node.Shard < 0 || state.Node.Shard >= shards || i != state.Node.Zone*shards+state.Node.Shard {
			return Action{}, errors.New("Redis observations do not follow the declared topology")
		}
		if !nodeID.MatchString(state.ID) {
			return Action{}, errors.New("invalid Redis node identity")
		}
		if _, duplicate := ids[state.ID]; duplicate {
			return Action{}, errors.New("duplicate Redis node identity")
		}
		ids[state.ID] = i
	}
	for _, state := range states {
		for member := range state.Members {
			if _, expected := ids[member]; !expected {
				return Action{}, errors.New("foreign Redis member; refusing topology changes")
			}
		}
	}

	owners := make([]int, slotCount)
	for slot := range owners {
		owners[slot] = -1
	}
	primary := make([]int, shards)
	for i := range primary {
		primary[i] = -1
	}
	for i, state := range states {
		if state.Master != "" {
			master, known := ids[state.Master]
			if !known || states[master].Node.Shard != state.Node.Shard {
				return Action{}, errors.New("replica attached outside its declared Redis shard")
			}
			if len(state.Slots) > 0 {
				return Action{Kind: "wait"}, nil
			}
		}
		for _, slots := range state.Slots {
			allowed := partition(state.Node.Shard, shards)
			if slots.First < allowed.First || slots.Last > allowed.Last || slots.First > slots.Last {
				return Action{}, errors.New("Redis slot ownership differs from plan; explicit resharding required")
			}
			if primary[state.Node.Shard] >= 0 && primary[state.Node.Shard] != i {
				return Action{Kind: "wait"}, nil
			}
			primary[state.Node.Shard] = i
			for slot := slots.First; slot <= slots.Last; slot++ {
				if owners[slot] >= 0 && owners[slot] != i {
					return Action{Kind: "wait"}, nil
				}
				owners[slot] = i
			}
		}
	}
	for _, state := range states {
		if state.Master == "" && len(state.Slots) == 0 && state.Keys > 0 {
			return Action{}, errors.New("data-holding unassigned Redis primary requires explicit recovery")
		}
	}
	for i, state := range states {
		for _, peer := range states {
			if !state.Members[peer.ID] {
				return Action{Kind: "meet", Target: i, Peer: ids[peer.ID]}, nil
			}
		}
	}
	for shard := range shards {
		owner := primary[shard]
		if owner < 0 {
			owner = (shard%3)*shards + shard
		}
		if states[owner].Master != "" {
			return Action{}, errors.New("unassigned Redis shard has no empty primary")
		}
		rangeOfShard := partition(shard, shards)
		for slot := rangeOfShard.First; slot <= rangeOfShard.Last; slot++ {
			if owners[slot] >= 0 {
				continue
			}
			if states[owner].Keys != 0 && primary[shard] < 0 {
				return Action{}, errors.New("refusing to assign slots to a data-holding Redis node")
			}
			end := slot
			for end < rangeOfShard.Last && owners[end+1] < 0 {
				end++
			}
			return Action{Kind: "slots", Target: owner, Slots: SlotRange{slot, end}}, nil
		}
	}
	for i, state := range states {
		owner := primary[state.Node.Shard]
		if i == owner {
			continue
		}
		if state.Master != states[owner].ID {
			if state.Master == "" && state.Keys > 0 {
				return Action{}, errors.New("refusing to replace a data-holding Redis primary with a replica")
			}
			return Action{Kind: "replicate", Target: i, Master: states[owner].ID}, nil
		}
	}
	for _, state := range states {
		if !state.ClusterOK || (state.Master != "" && !state.Linked) {
			return Action{Kind: "wait"}, nil
		}
	}
	for shard, current := range primary {
		preferred := (shard%3)*shards + shard
		if current != preferred {
			return Action{Kind: "failover", Target: preferred}, nil
		}
	}
	return Action{}, nil
}

var nodeID = regexp.MustCompile(`^[a-f0-9]{40}$`)

func parseNodes(raw, own string) (State, error) {
	state := State{ID: own, Members: map[string]bool{}}
	found := false
	for _, line := range strings.Split(strings.TrimSpace(raw), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 8 || !nodeID.MatchString(fields[0]) {
			return State{}, errors.New("invalid Redis membership reply")
		}
		flags := "," + fields[2] + ","
		if strings.Contains(flags, ",handshake,") {
			continue
		}
		if state.Members[fields[0]] {
			return State{}, errors.New("duplicate Redis membership entry")
		}
		state.Members[fields[0]] = true
		if fields[0] != own {
			continue
		}
		if found || !strings.Contains(flags, ",myself,") {
			return State{}, errors.New("invalid Redis self identity")
		}
		found = true
		if strings.Contains(flags, ",slave,") {
			if !nodeID.MatchString(fields[3]) {
				return State{}, errors.New("invalid Redis replication identity")
			}
			state.Master = fields[3]
		} else if !strings.Contains(flags, ",master,") || fields[3] != "-" {
			return State{}, errors.New("unknown Redis node role")
		}
		for _, word := range fields[8:] {
			parts := strings.Split(word, "-")
			first, firstErr := strconv.Atoi(parts[0])
			var lastErr error
			last := first
			if len(parts) == 2 {
				last, lastErr = strconv.Atoi(parts[1])
			}
			if firstErr != nil || lastErr != nil || len(parts) > 2 || first < 0 || last < first || last >= slotCount {
				return State{}, errors.New("invalid or migrating Redis slot range")
			}
			state.Slots = append(state.Slots, SlotRange{first, last})
		}
	}
	if !found {
		return State{}, errors.New("Redis self identity absent")
	}
	return state, nil
}
