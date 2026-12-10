package recovery

import (
	"errors"
	"regexp"
	"strings"

	"github.com/google/uuid"
)

const ActivationBuckets = 4096

// ActivationLayout selects the physical participants for one signed recovery
// set. Proofs and routing cover the complete set of primaries.
type ActivationLayout struct {
	ManifestSHA256 string                     `json:"manifest_sha256"`
	SourceEpoch    string                     `json:"source_epoch"`
	Successor      ReplicationTarget          `json:"successor_replica"`
	MediaControl   MediaControlLayout         `json:"media_control"`
	Primaries      map[string]ActivationShard `json:"primaries"`
}

type MediaControlLayout struct {
	Shard      string `json:"shard"`
	MapVersion int64  `json:"map_version"`
}

type ActivationShard struct {
	Owner            string           `json:"owner"`
	Shard            string           `json:"shard"`
	SourceDatabaseID string           `json:"source_database_id"`
	Buckets          []BucketSpan     `json:"buckets"`
	Proofs           ActivationProofs `json:"proofs"`
}

type BucketSpan struct {
	First      int   `json:"first"`
	Last       int   `json:"last"`
	Generation int64 `json:"generation"`
}

type ActivationProofs struct {
	Archives    ArchiveGraph    `json:"archives,omitzero"`
	Accounts    AccountProof    `json:"accounts"`
	Attachments AttachmentGraph `json:"attachments,omitzero"`
	Economy     EconomyProof    `json:"economy,omitzero"`
	Projection  ProjectionProof `json:"projection,omitzero"`
}

var shardName = regexp.MustCompile(`^[a-z][a-z0-9-]{0,62}$`)

func physicalCheckpoint(key string) (string, bool) {
	owner, shard, split := strings.Cut(key, "/")
	return owner, split && activationOwner(owner) && shardName.MatchString(shard)
}

func activationOwner(owner string) bool {
	switch owner {
	case "identity", "memories", "media", "discovery", "archives":
		return true
	default:
		return false
	}
}

func (s ActivationShard) Key() string { return s.Owner + "/" + s.Shard }

// DestinationID distinguishes physical primaries even when they use identical
// SQL database names on different PostgreSQL servers.
func (s ActivationShard) DestinationID(restoreID string) string {
	name := "primary:" + s.Key() + ":" + s.SourceDatabaseID
	return uuid.NewSHA1(uuid.MustParse(restoreID), []byte(name)).String()
}

func (s ActivationShard) validProofs(stamp Stamp) bool {
	p := s.Proofs
	if p.Accounts.Stamp != stamp || !p.Accounts.Valid() {
		return false
	}
	archives := p.Archives.Stamp == stamp && p.Archives.Valid()
	economy := p.Economy.Stamp == stamp && p.Economy.Valid()
	attachments := p.Attachments.Stamp == stamp && p.Attachments.Valid()
	projection := p.Projection.Stamp == stamp && p.Projection.Valid()
	switch s.Owner {
	case "identity":
		return true
	case "discovery":
		return projection
	case "archives":
		return archives
	case "media":
		return archives && economy && attachments
	case "memories":
		return archives && economy && attachments && projection
	default:
		return false
	}
}

func (l ActivationLayout) validate(stamp Stamp, events BrokerPlan) error {
	if !canonicalUUID(l.SourceEpoch) || l.SourceEpoch == stamp.Epoch ||
		len(l.ManifestSHA256) != 64 || strings.Trim(l.ManifestSHA256, "0123456789abcdef") != "" ||
		!events.Sharded || len(events.Checkpoints) != len(l.Primaries) {
		return errors.New("incomplete activation layout")
	}
	if _, found := l.Primaries["media/"+l.MediaControl.Shard]; !found || l.MediaControl.MapVersion < 1 {
		return errors.New("Media control placement is missing")
	}
	routes := make(map[string]*[ActivationBuckets]bool, 5)
	totals := make(map[string]int, 5)
	lineage := make(map[string]bool, len(l.Primaries))
	for key, primary := range l.Primaries {
		if _, ok := physicalCheckpoint(key); !ok || key != primary.Key() ||
			!canonicalUUID(primary.SourceDatabaseID) || lineage[primary.SourceDatabaseID] ||
			!primary.validProofs(stamp) || len(primary.Buckets) == 0 {
			return errors.New("invalid or duplicate activation primary")
		}
		if _, ok := events.Checkpoints[key]; !ok {
			return errors.New("event checkpoint missing for an activation primary")
		}
		lineage[primary.SourceDatabaseID] = true
		owners := routes[primary.Owner]
		if owners == nil {
			owners = new([ActivationBuckets]bool)
			routes[primary.Owner] = owners
		}
		last := -1
		for _, span := range primary.Buckets {
			if span.First <= last || span.Last < span.First || span.Last >= ActivationBuckets || span.Generation < 1 {
				return errors.New("invalid activation routing span")
			}
			for bucket := span.First; bucket <= span.Last; bucket++ {
				if owners[bucket] {
					return errors.New("activation routing spans overlap")
				}
				owners[bucket] = true
			}
			totals[primary.Owner] += span.Last - span.First + 1
			last = span.Last
		}
	}
	if len(totals) != 5 {
		return errors.New("activation owner missing")
	}
	for _, buckets := range totals {
		if buckets != ActivationBuckets {
			return errors.New("activation routing map is incomplete")
		}
	}
	return nil
}

// ForPrimary gives existing owner verifiers the expected hashes for their
// local records. The activation digest is always computed on the full plan.
func (p ActivationPlan) ForPrimary(primary ActivationShard) ActivationPlan {
	p.Archives = primary.Proofs.Archives
	p.Accounts = primary.Proofs.Accounts
	p.Attachments = primary.Proofs.Attachments
	p.Economy = primary.Proofs.Economy
	p.Projection = primary.Proofs.Projection
	return p
}
