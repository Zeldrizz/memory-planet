// Package shards routes owner-scoped transactions to authoritative primaries.
package shards

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"

	"github.com/google/uuid"
)

const BucketCount = 4096

// ConnectionMode describes the trusted runtime endpoint, not data placement.
// Direct connections require SCRAM channel binding. TransactionPool is explicit
// because PgBouncer terminates TLS and does not implement SCRAM-SHA-256-PLUS.
type ConnectionMode string

const (
	DirectConnection ConnectionMode = "direct"
	TransactionPool  ConnectionMode = "transaction_pool"
)

type Endpoint struct {
	ID             string         `json:"id"`
	DSNFile        string         `json:"dsn_file"`
	ConnectionMode ConnectionMode `json:"connection_mode,omitempty"`
}

type Placement struct {
	First      int    `json:"first"`
	Last       int    `json:"last"`
	ShardID    string `json:"shard_id"`
	Generation int64  `json:"generation"`
}

type Spec struct {
	Format        int         `json:"format"`
	MapVersion    int64       `json:"map_version"`
	Service       string      `json:"service"`
	RecoveryEpoch string      `json:"recovery_epoch"`
	ControlShard  string      `json:"control_shard,omitempty"`
	Shards        []Endpoint  `json:"shards"`
	Placements    []Placement `json:"placements"`
}

type Route struct {
	Bucket     int
	ShardID    string
	Generation int64
}

type Group struct {
	ShardID string
	Owners  []string
}

type Catalog struct {
	service     string
	epoch       string
	version     int64
	control     string
	controlHash [32]byte
	endpoints   []Endpoint
	routes      [BucketCount]Route
}

var shardName = regexp.MustCompile(`^[a-z][a-z0-9-]{0,62}$`)
var secretFilename = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,127}$`)

func OwnerBucket(owner string) (int, error) {
	id, err := uuid.Parse(owner)
	if err != nil || id == uuid.Nil || id.String() != owner {
		return 0, errors.New("canonical nonzero owner UUID required")
	}
	digest := sha256.Sum256(id[:])
	return int(digest[0])<<4 | int(digest[1])>>4, nil
}

func Load(path string) (*Catalog, string, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, "", errors.New("shard catalogue unavailable")
	}
	defer file.Close()
	catalog, err := Parse(file)
	if err != nil {
		return nil, "", err
	}
	return catalog, filepath.Dir(path), nil
}

func Parse(input io.Reader) (*Catalog, error) {
	raw, err := io.ReadAll(io.LimitReader(input, (1<<20)+1))
	if err != nil || len(raw) > 1<<20 {
		return nil, errors.New("shard catalogue exceeds its input limit")
	}
	var spec Spec
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&spec) != nil || decoder.Decode(new(any)) != io.EOF {
		return nil, errors.New("invalid shard catalogue JSON")
	}
	return NewCatalog(spec)
}

func NewCatalog(spec Spec) (*Catalog, error) {
	if spec.Format != 1 || spec.MapVersion < 1 || len(spec.Shards) < 1 || len(spec.Shards) > BucketCount || len(spec.Placements) < 1 || len(spec.Placements) > BucketCount {
		return nil, errors.New("invalid shard catalogue format or size")
	}
	validService := false
	for _, service := range []string{"identity", "memories", "media", "discovery", "archives"} {
		validService = validService || service == spec.Service
	}
	epoch, err := uuid.Parse(spec.RecoveryEpoch)
	if !validService || err != nil || epoch == uuid.Nil || epoch.String() != spec.RecoveryEpoch {
		return nil, errors.New("invalid shard service or recovery epoch")
	}
	c := &Catalog{service: spec.Service, epoch: spec.RecoveryEpoch, version: spec.MapVersion, control: spec.ControlShard, endpoints: append([]Endpoint(nil), spec.Shards...)}
	known, files, used := map[string]bool{}, map[string]bool{}, map[string]bool{}
	for _, e := range c.endpoints {
		if !shardName.MatchString(e.ID) || !secretFilename.MatchString(e.DSNFile) || known[e.ID] || files[e.DSNFile] {
			return nil, errors.New("invalid or duplicate shard endpoint")
		}
		if e.ConnectionMode != "" && e.ConnectionMode != DirectConnection && e.ConnectionMode != TransactionPool {
			return nil, errors.New("unsupported shard runtime connection mode")
		}
		known[e.ID], files[e.DSNFile] = true, true
	}
	if spec.ControlShard != "" && !known[spec.ControlShard] {
		return nil, errors.New("control placement must name an existing shard")
	}
	placements := append([]Placement(nil), spec.Placements...)
	sort.Slice(placements, func(i, j int) bool { return placements[i].First < placements[j].First })
	next := 0
	for _, p := range placements {
		if p.First != next || p.Last < p.First || p.Last >= BucketCount || p.Generation < 1 || !known[p.ShardID] {
			return nil, errors.New("bucket placement must cover the complete map exactly once")
		}
		for bucket := p.First; bucket <= p.Last; bucket++ {
			c.routes[bucket] = Route{Bucket: bucket, ShardID: p.ShardID, Generation: p.Generation}
		}
		next = p.Last + 1
		used[p.ShardID] = true
	}
	if next != BucketCount || len(used) != len(known) {
		return nil, errors.New("unassigned bucket or unused shard endpoint")
	}
	sort.Slice(c.endpoints, func(i, j int) bool { return c.endpoints[i].ID < c.endpoints[j].ID })
	c.controlHash = c.controlCommitment()
	return c, nil
}

func (c *Catalog) Owner(owner string) (Route, error) {
	bucket, err := OwnerBucket(owner)
	if err != nil {
		return Route{}, err
	}
	return c.routes[bucket], nil
}

func (c *Catalog) Bucket(bucket int) (Route, error) {
	if bucket < 0 || bucket >= BucketCount {
		return Route{}, errors.New("bucket outside routing space")
	}
	return c.routes[bucket], nil
}

func (c *Catalog) Groups(owners []string) ([]Group, error) {
	groups, seen := map[string][]string{}, map[string]bool{}
	for _, owner := range owners {
		route, err := c.Owner(owner)
		if err != nil {
			return nil, err
		}
		if !seen[owner] {
			groups[route.ShardID] = append(groups[route.ShardID], owner)
			seen[owner] = true
		}
	}
	result := make([]Group, 0, len(groups))
	for _, endpoint := range c.endpoints {
		if owners := groups[endpoint.ID]; len(owners) > 0 {
			result = append(result, Group{ShardID: endpoint.ID, Owners: owners})
		}
	}
	return result, nil
}

func (c *Catalog) Service() string       { return c.service }
func (c *Catalog) Epoch() string         { return c.epoch }
func (c *Catalog) Version() int64        { return c.version }
func (c *Catalog) Endpoints() []Endpoint { return append([]Endpoint(nil), c.endpoints...) }

// ControlShard is explicit. No live-node selection can substitute a new global
// ledger when the configured control primary is unavailable.
func (c *Catalog) ControlShard() string { return c.control }

// ControlCommitment binds control placement and every owner route. Credential
// filenames are excluded, so rotating a secret does not change data authority.
func (c *Catalog) ControlCommitment() [32]byte { return c.controlHash }

func (c *Catalog) controlCommitment() [32]byte {
	raw, _ := json.Marshal(struct {
		Purpose string
		Service string
		Epoch   string
		Version int64
		Control string
		Routes  [BucketCount]Route
	}{"memoryplanet/control-placement/v1", c.service, c.epoch, c.version, c.control, c.routes})
	return sha256.Sum256(raw)
}
