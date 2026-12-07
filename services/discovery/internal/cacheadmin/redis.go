package cacheadmin

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/errgroup"
	"memoryplanet/platform/identitytls"
)

type operator struct {
	nodes   []Node
	clients []*redis.Client
}

func Configure(ctx context.Context, plan Plan, password string, files identitytls.Files) error {
	return configure(ctx, plan, password, files, false)
}

// ConfigureUpgrade defers a pristine initial installation to its final bootstrap
// release. Any observed membership, slots, replication, or data requires full
// reconciliation before Terraform may update the next zone.
func ConfigureUpgrade(ctx context.Context, plan Plan, password string, files identitytls.Files) error {
	return configure(ctx, plan, password, files, true)
}

func configure(ctx context.Context, plan Plan, password string, files identitytls.Files, upgrade bool) error {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Minute)
	defer cancel()
	nodes, err := plan.Nodes()
	if err != nil {
		return err
	}
	if len(password) < 32 || len(password) > 256 || strings.ContainsAny(password, "\x00\r\n") {
		return errors.New("invalid Redis operator credentials")
	}
	transport, err := identitytls.Client(files, "redis")
	if err != nil {
		return err
	}
	op := operator{nodes: nodes}
	defer op.close()
	for _, node := range nodes {
		op.clients = append(op.clients, redis.NewClient(&redis.Options{
			Addr: node.Address, Username: "operator", Password: password, TLSConfig: transport,
			Protocol: 2, MaxRetries: -1, DialerRetries: 1, DisableIdentity: true,
			DialTimeout: time.Second, ReadTimeout: time.Second, WriteTimeout: time.Second,
			PoolTimeout: time.Second, ContextTimeoutEnabled: true, PoolSize: 1, MaxActiveConns: 1,
		}))
	}
	if upgrade {
		states, err := op.observe(ctx)
		if err != nil && states == nil {
			return err
		}
		if pristine(states) {
			return nil
		}
	}
	for {
		states, err := op.observe(ctx)
		if err != nil {
			if states == nil {
				return err
			}
			if err = pause(ctx); err != nil {
				return err
			}
			continue
		}
		action, err := Next(states)
		if err != nil {
			return err
		}
		if action.Kind == "" {
			return nil
		}
		if action.Kind == "wait" {
			if err = pause(ctx); err != nil {
				return err
			}
			continue
		}
		if err = op.apply(ctx, action); err != nil {
			return fmt.Errorf("Redis topology operation %s failed; preserve node identities and retry from observed state", action.Kind)
		}
		// Do not replay an accepted failover or slot allocation while gossip is
		// catching up. Observe its effect before planning the next mutation.
		for {
			states, err = op.observe(ctx)
			if err != nil && states == nil {
				return err
			}
			if err == nil {
				if _, invalid := Next(states); invalid != nil {
					return invalid
				}
				if completed(action, states) {
					break
				}
			}
			if err = pause(ctx); err != nil {
				return err
			}
		}
	}
}

func Run(ctx context.Context) error        { return run(ctx, false) }
func RunUpgrade(ctx context.Context) error { return run(ctx, true) }

func run(ctx context.Context, upgrade bool) error {
	plan, err := ReadPlan(os.Getenv("MP_REDIS_PLAN_FILE"))
	if err != nil {
		return err
	}
	password, err := os.ReadFile(os.Getenv("MP_REDIS_OPERATOR_PASSWORD_FILE"))
	if err != nil {
		return errors.New("read Redis operator credentials")
	}
	return configure(ctx, plan, strings.TrimSpace(string(password)), identitytls.Files{
		Certificate: os.Getenv("MP_TLS_CERT_FILE"), Key: os.Getenv("MP_TLS_KEY_FILE"), CA: os.Getenv("MP_TLS_CA_FILE"),
	}, upgrade)
}

func (op *operator) close() {
	for _, client := range op.clients {
		_ = client.Close()
	}
}

func pause(ctx context.Context) error {
	timer := time.NewTimer(200 * time.Millisecond)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return fmt.Errorf("Redis topology did not converge: %w", ctx.Err())
	case <-timer.C:
		return nil
	}
}

var errUnreachable = errors.New("Redis endpoint is not yet reachable")

func (op *operator) observe(ctx context.Context) ([]State, error) {
	states := make([]State, len(op.nodes))
	failures := make([]error, len(op.nodes))
	var group errgroup.Group
	group.SetLimit(8)
	for i, node := range op.nodes {
		group.Go(func() error {
			states[i], failures[i] = observeNode(ctx, node, op.clients[i])
			return nil
		})
	}
	_ = group.Wait()
	var missing error
	for _, err := range failures {
		if err == nil {
			continue
		}
		if !errors.Is(err, errUnreachable) {
			return nil, err
		}
		missing = err
	}
	return states, missing
}

func observeNode(ctx context.Context, node Node, client *redis.Client) (State, error) {
	id, err := client.ClusterMyID(ctx).Result()
	if err != nil {
		var network *net.OpError
		if errors.As(err, &network) && network.Op == "dial" {
			return State{}, errUnreachable
		}
		return State{}, errors.New("Redis node authentication or connection failed")
	}
	raw, err := client.ClusterNodes(ctx).Result()
	if err != nil {
		return State{}, errors.New("Redis membership unavailable")
	}
	state, err := parseNodes(raw, id)
	if err != nil {
		return State{}, err
	}
	state.Node = node
	if state.Keys, err = client.DBSize(ctx).Result(); err != nil {
		return State{}, errors.New("Redis key inventory unavailable")
	}
	info, err := client.Info(ctx, "replication").Result()
	if err != nil {
		return State{}, errors.New("Redis replication state unavailable")
	}
	state.Linked = field(info, "master_link_status") == "up"
	info, err = client.ClusterInfo(ctx).Result()
	if err != nil {
		return State{}, errors.New("Redis cluster state unavailable")
	}
	state.ClusterOK = field(info, "cluster_state") == "ok" && field(info, "cluster_slots_ok") == strconv.Itoa(slotCount)
	return state, nil
}

func pristine(states []State) bool {
	identities := map[string]bool{}
	seen := false
	for _, s := range states {
		if s.ID == "" {
			continue
		}
		if identities[s.ID] {
			return false
		}
		identities[s.ID] = true
		seen = true
		if s.Master != "" || len(s.Slots) > 0 || s.Keys != 0 || len(s.Members) != 1 || !s.Members[s.ID] {
			return false
		}
	}
	return seen
}

func field(info, key string) string {
	for _, line := range strings.Split(info, "\n") {
		name, value, ok := strings.Cut(strings.TrimSpace(line), ":")
		if ok && name == key {
			return value
		}
	}
	return ""
}

func (op *operator) apply(ctx context.Context, a Action) error {
	client := op.clients[a.Target]
	switch a.Kind {
	case "meet":
		host, port, _ := net.SplitHostPort(op.nodes[a.Peer].PeerAddress)
		n, _ := strconv.Atoi(port)
		return client.Do(ctx, "CLUSTER", "MEET", host, port, n+10000).Err()
	case "slots":
		// The SDK range helper expands to ADDSLOTS; use the bounded native
		// range command that is explicitly granted to this operator.
		return client.Do(ctx, "CLUSTER", "ADDSLOTSRANGE", a.Slots.First, a.Slots.Last).Err()
	case "replicate":
		return client.ClusterReplicate(ctx, a.Master).Err()
	case "failover":
		return client.ClusterFailover(ctx).Err()
	default:
		return errors.New("unsupported Redis topology operation")
	}
}

func completed(a Action, states []State) bool {
	s := states[a.Target]
	switch a.Kind {
	case "meet":
		return s.Members[states[a.Peer].ID]
	case "replicate":
		return s.Master == a.Master
	case "failover":
		return s.Master == "" && len(s.Slots) > 0
	case "slots":
		for slot := a.Slots.First; slot <= a.Slots.Last; slot++ {
			found := false
			for _, r := range s.Slots {
				if r.First <= slot && slot <= r.Last {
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
	return false
}
