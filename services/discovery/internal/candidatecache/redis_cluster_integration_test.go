//go:build integration

package candidatecache

import (
	"context"
	"encoding/json"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/redis/go-redis/v9"
	wire "memoryplanet/contracts/discovery"
	"memoryplanet/discovery/internal/cacheadmin"
	"memoryplanet/platform/identitytls"
)

type clusterFixtureNode struct {
	Container string `json:"container"`
	Address   string `json:"address"`
}

type clusterFixture struct {
	Token        string               `json:"token"`
	Shards       int                  `json:"shards"`
	FailureScope string               `json:"failure_scope"`
	Nodes        []clusterFixtureNode `json:"nodes"`
}

func loadClusterFixture(t *testing.T) clusterFixture {
	t.Helper()
	name := os.Getenv("MP_TEST_REDIS_CLUSTER_FIXTURE")
	if name == "" {
		t.Skip("run tools/integration/redis_cluster.py for the isolated native cluster")
	}
	state := os.Getenv("MP_FIXTURE_DIR")
	if filepath.Clean(name) != filepath.Join(state, "cluster.json") || !strings.HasPrefix(filepath.Base(state), "mp-cache-cluster-") {
		t.Fatal("cluster check requires its own temporary fixture directory")
	}
	raw, err := os.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	var f clusterFixture
	if err = json.Unmarshal(raw, &f); err != nil || f.Shards < 3 || len(f.Nodes) != 3*f.Shards || (f.FailureScope != "node" && f.FailureScope != "zone") || !regexp.MustCompile(`^[0-9a-f]{12}$`).MatchString(f.Token) {
		t.Fatal("invalid isolated cluster manifest")
	}
	seen := make(map[string]bool)
	for i, n := range f.Nodes {
		if n.Container != "mp-cache-cluster-"+f.Token+"-"+strconv.Itoa(i) || seen[n.Address] {
			t.Fatal("unexpected cluster node or duplicate endpoint")
		}
		loopbackClusterAddress(t, n.Address)
		seen[n.Address] = true
	}
	return f
}

func loopbackClusterAddress(t *testing.T, address string) string {
	t.Helper()
	host, port, err := net.SplitHostPort(address)
	n, parse := strconv.Atoi(port)
	if err != nil || parse != nil || (host != "127.0.0.1" && host != "localhost") || n < 1024 || n > 55000 {
		t.Fatal("cluster fixture endpoint must be an unprivileged loopback port")
	}
	return net.JoinHostPort("127.0.0.1", port)
}

func eventuallyCluster(t *testing.T, duration time.Duration, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(duration)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("native Redis Cluster condition did not converge")
}

func fixtureDocker(t *testing.T, f clusterFixture, node clusterFixtureNode, operation ...string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	label, err := exec.CommandContext(ctx, "docker", "inspect", "--format", `{{index .Config.Labels "memoryplanet.test.redis-cluster"}}`, node.Container).Output()
	if err != nil || strings.TrimSpace(string(label)) != f.Token {
		t.Fatal("refusing fault injection outside the labelled Redis fixture")
	}
	args := append(append([]string(nil), operation...), node.Container)
	if _, err = exec.CommandContext(ctx, "docker", args...).Output(); err != nil {
		t.Fatal("isolated Redis fault injection failed", err)
	}
}

func TestRedisNativeClusterFailover(t *testing.T) {
	f := loadClusterFixture(t)
	state := os.Getenv("MP_FIXTURE_DIR")
	files := identitytls.Files{
		Certificate: filepath.Join(state, "pki/discovery/cert.pem"),
		Key:         filepath.Join(state, "pki/discovery/key.pem"), CA: filepath.Join(state, "pki/discovery/ca.pem"),
	}
	addresses := make([]string, 0, len(f.Nodes))
	for zone := range 3 {
		addresses = append(addresses, f.Nodes[zone*f.Shards].Address)
	}
	cfg, err := ParseConfig("cluster", strings.Join(addresses, ","), filepath.Join(state, "credentials/discovery-password"), filepath.Join(state, "cache-signing-key"))
	if err != nil {
		t.Fatal(err)
	}
	r, secret, err := Open(cfg, files)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close() })
	options := r.client.(*redis.ClusterClient).Options()
	if options.MaxRedirects != 0 || options.MaxRetries != -1 || options.DialerRetries != 1 {
		t.Fatal("cluster recovery must not enable implicit command or dial retries")
	}
	transport, err := identitytls.Client(files, "redis")
	if err != nil {
		t.Fatal(err)
	}
	password, err := os.ReadFile(filepath.Join(state, "credentials/operator-password"))
	if err != nil {
		t.Fatal(err)
	}
	fixturePassword, err := os.ReadFile(filepath.Join(state, "credentials/fixture-operator-password"))
	if err != nil {
		t.Fatal(err)
	}
	admins := make(map[string]*redis.Client)
	for _, node := range f.Nodes {
		client := redis.NewClient(&redis.Options{
			Addr: node.Address, Username: "fixture-operator", Password: string(fixturePassword),
			TLSConfig: transport, Protocol: 2, MaxRetries: -1, DialerRetries: 1,
			DialTimeout: time.Second, ReadTimeout: time.Second, WriteTimeout: time.Second,
			PoolSize: 1, MaxActiveConns: 1, DisableIdentity: true,
		})
		admins[node.Address] = client
		t.Cleanup(func() { _ = client.Close() })
	}
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()
	plan, err := cacheadmin.ReadPlan(filepath.Join(state, "plan.json"))
	if err != nil {
		t.Fatal(err)
	}
	operatorFiles := identitytls.Files{
		Certificate: filepath.Join(state, "pki/operator/cert.pem"),
		Key:         filepath.Join(state, "pki/operator/key.pem"),
		CA:          filepath.Join(state, "pki/operator/ca.pem"),
	}
	if err := cacheadmin.ConfigureUpgrade(ctx, plan, string(password), operatorFiles); err != nil {
		t.Fatal("pristine installation upgrade gate failed", err)
	}
	info, err := admins[f.Nodes[0].Address].ClusterInfo(ctx).Result()
	if err != nil || !strings.Contains(info, "cluster_slots_assigned:0") {
		t.Fatal("upgrade gate performed an early cluster bootstrap", err)
	}
	if err := admins[f.Nodes[0].Address].ClusterAddSlotsRange(ctx, 0, 100).Err(); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := cacheadmin.Configure(ctx, plan, string(password), operatorFiles); err != nil {
			t.Fatal("production cache initialization failed", err)
		}
	}
	t.Log("The production initializer resumed a partial slot assignment and a repeated run made no destructive changes")
	q := query()
	value := result(q)
	var sourceCalls atomic.Int64
	s, err := New(sourceFunc(func(context.Context, wire.CandidateQuery) (wire.Candidates, error) {
		sourceCalls.Add(1)
		return value, nil
	}), r, secret, nil)
	if err != nil {
		t.Fatal(err)
	}
	read := func() {
		t.Helper()
		out, err := s.Candidates(ctx, q)
		if err != nil || len(out.IDs) != 1 || out.IDs[0] != value.IDs[0] {
			t.Fatal("cache topology change affected the authoritative result", err)
		}
	}
	eventuallyCluster(t, 12*time.Second, func() bool {
		read()
		return testutil.ToFloat64(s.metrics.reads.WithLabelValues("hit")) >= 3
	})
	key, _ := cacheKey(q)
	first := admins[f.Nodes[0].Address]
	slot, err := first.ClusterKeySlot(ctx, key).Result()
	if err != nil {
		t.Fatal(err)
	}
	findShard := func(client *redis.Client) (redis.ClusterSlot, bool) {
		slots, err := client.ClusterSlots(ctx).Result()
		if err != nil {
			return redis.ClusterSlot{}, false
		}
		for _, shard := range slots {
			if int64(shard.Start) <= slot && slot <= int64(shard.End) && len(shard.Nodes) >= 1 {
				return shard, true
			}
		}
		return redis.ClusterSlot{}, false
	}
	var before redis.ClusterSlot
	eventuallyCluster(t, 12*time.Second, func() bool {
		var found bool
		before, found = findShard(first)
		return found && len(before.Nodes) == 3
	})
	masterAddress := loopbackClusterAddress(t, before.Nodes[0].Addr)
	master := admins[masterAddress]
	if master == nil {
		t.Fatal("cluster advertised an endpoint outside this fixture")
	}
	raw, err := master.Get(ctx, key).Result()
	if err != nil {
		t.Fatal(err)
	}
	// Verify the real production cache write reached both followers before the
	// primary is killed. READONLY and GET must use the same pinned connection.
	for _, follower := range before.Nodes[1:] {
		client := admins[loopbackClusterAddress(t, follower.Addr)]
		if client == nil {
			t.Fatal("unknown Redis follower")
		}
		connection := client.Conn()
		eventuallyCluster(t, 5*time.Second, func() bool {
			if connection.ReadOnly(ctx).Err() != nil {
				return false
			}
			got, err := connection.Get(ctx, key).Result()
			return err == nil && got == raw
		})
		_ = connection.Close()
	}
	failedIndex := -1
	for i, node := range f.Nodes {
		if node.Address == masterAddress {
			failedIndex = i
			break
		}
	}
	if failedIndex < 0 {
		t.Fatal("cannot select a fixture primary")
	}
	var failedNodes []clusterFixtureNode
	var survivor *redis.Client
	for i, node := range f.Nodes {
		selected := i == failedIndex || (f.FailureScope == "zone" && i/f.Shards == failedIndex/f.Shards)
		if selected {
			failedNodes = append(failedNodes, node)
		} else if survivor == nil {
			survivor = admins[node.Address]
		}
	}
	if survivor == nil {
		t.Fatal("no surviving fixture seed")
	}
	baseline := sourceCalls.Load()
	for _, node := range failedNodes {
		fixtureDocker(t, f, node, "kill", "--signal=KILL")
	}
	eventuallyCluster(t, 2*time.Second, func() bool { read(); return sourceCalls.Load() > baseline })
	var after redis.ClusterSlot
	eventuallyCluster(t, 15*time.Second, func() bool {
		read()
		var found bool
		after, found = findShard(survivor)
		info, err := survivor.ClusterInfo(ctx).Result()
		return found && after.Nodes[0].ID != before.Nodes[0].ID && err == nil &&
			strings.Contains(info, "cluster_state:ok") && strings.Contains(info, "cluster_slots_ok:16384")
	})
	elected := admins[loopbackClusterAddress(t, after.Nodes[0].Addr)]
	if elected == nil {
		t.Fatal("elected primary is outside the fixture")
	}
	eventuallyCluster(t, 5*time.Second, func() bool {
		replicated, err := elected.Get(ctx, key).Result()
		return err == nil && replicated == raw
	})
	hits := testutil.ToFloat64(s.metrics.reads.WithLabelValues("hit"))
	eventuallyCluster(t, 15*time.Second, func() bool {
		read()
		return testutil.ToFloat64(s.metrics.reads.WithLabelValues("hit")) > hits
	})
	// The same application client must route a fresh key after promotion, not
	// merely serve an old cached value from its own process.
	for attempts := 0; ; attempts++ {
		if attempts >= 1000 {
			t.Fatal("could not select a fresh key in the promoted shard")
		}
		q.Bounds.West += 0.00001
		fresh, _ := cacheKey(q)
		freshSlot, err := elected.ClusterKeySlot(ctx, fresh).Result()
		if err != nil {
			t.Fatal(err)
		}
		if int64(after.Start) <= freshSlot && freshSlot <= int64(after.End) {
			break
		}
	}
	value = result(q)
	hits = testutil.ToFloat64(s.metrics.reads.WithLabelValues("hit"))
	eventuallyCluster(t, 10*time.Second, func() bool {
		read()
		return testutil.ToFloat64(s.metrics.reads.WithLabelValues("hit")) > hits
	})
	for _, node := range failedNodes {
		fixtureDocker(t, f, node, "start")
	}
	eventuallyCluster(t, 15*time.Second, func() bool {
		info, err := master.Info(ctx, "replication").Result()
		return err == nil && strings.Contains(info, "role:slave") && strings.Contains(info, "master_link_status:up")
	})
	if err := cacheadmin.Configure(ctx, plan, string(password), operatorFiles); err != nil {
		t.Fatal("restoring balanced primary placement failed", err)
	}
	if err := cacheadmin.Configure(ctx, plan, string(password), operatorFiles); err != nil {
		t.Fatal("repeated recovered configuration failed", err)
	}
	read()
	t.Logf("%d primary shards with two replicated copies each; a logical %s failure stopped %d nodes, source fallback stayed available, the same cache client resumed hits and writes, and recovered nodes returned to the declared topology", f.Shards, f.FailureScope, len(failedNodes))
}
