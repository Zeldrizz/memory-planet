// Package recoveryset binds independently collected backup evidence to one
// immutable recovery set. Validation authenticates metadata, not a cloud fence
// or restored bytes; those operations have their own verifiers and receipts.
package recoveryset

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
)

const Version = 1
const VerifiedPointVersion = 2
const MaxBytes = 4 << 20
const MaximumLoss = 15 * time.Minute

var ErrManifest = errors.New("invalid recovery set")
var digestPattern = regexp.MustCompile(`^[a-f0-9]{64}$`)
var shardPattern = regexp.MustCompile(`^[a-z][a-z0-9-]{0,62}$`)
var lsnPattern = regexp.MustCompile(`^[0-9A-F]{1,8}/[0-9A-F]{1,8}$`)
var keyPattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._/-]{0,127}$`)
var bucketPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$`)

// Topology is the independently retained inventory, not copied from the
// manifest being verified. A missing shard or decryption key is an error.
type Topology struct {
	Version     int      `json:"version"`
	SourceEpoch string   `json:"source_epoch"`
	Shards      []Shard  `json:"shards"`
	KeyIDs      []string `json:"key_ids"`
}

type Shard struct {
	Service    string `json:"service"`
	ID         string `json:"id"`
	DatabaseID string `json:"database_id"`
}

// Object names an immutable, operator-collected evidence file in the independent
// backup bucket. The digest covers bytes, never an S3 multipart ETag.
type Object struct {
	Key    string `json:"key"`
	SHA256 string `json:"sha256"`
	Bytes  uint64 `json:"bytes"`
}

type Database struct {
	Shard             Shard     `json:"shard"`
	SystemID          string    `json:"system_id"`
	ServerName        string    `json:"server_name"`
	DestinationPrefix string    `json:"destination_prefix"`
	BackupID          string    `json:"backup_id"`
	BackupInfo        Object    `json:"backup_info"`
	BackupStoppedAt   time.Time `json:"backup_stopped_at"`
	RestorePoint      string    `json:"restore_point"`
	TargetLSN         string    `json:"target_lsn"`
	Timeline          uint32    `json:"timeline"`
	WALThroughLSN     string    `json:"wal_through_lsn"`
	WALThroughAt      time.Time `json:"wal_through_at"`
	CutProof          *Object   `json:"cut_proof,omitempty"`
}

// MediaSection is the independently authenticated inventory of a single primary.
type MediaSection struct {
	Shard Shard       `json:"shard"`
	File  Object      `json:"file"`
	Total MediaTotals `json:"total"`
}

type Objects struct {
	ReplicaID     string         `json:"replica_id"`
	SourceBucket  string         `json:"source_bucket"`
	ReplicaBucket string         `json:"replica_bucket"`
	Inventory     Object         `json:"inventory"`
	Sections      []MediaSection `json:"sections,omitempty"`
	Count         uint64         `json:"count"`
	TotalBytes    uint64         `json:"total_bytes"`
	VerifiedAt    time.Time      `json:"verified_at"`
}

type Keys struct {
	Archive    Object    `json:"archive"`
	Format     string    `json:"format"`
	IDs        []string  `json:"ids"`
	VerifiedAt time.Time `json:"verified_at"`
}

type Journal struct {
	LedgerID     string    `json:"ledger_id"`
	Epoch        uint64    `json:"epoch"`
	Cut          Object    `json:"cut"`
	Manifest     Object    `json:"manifest"`
	Count        uint64    `json:"count"`
	ReplayDigest string    `json:"replay_digest,omitempty"`
	Regions      []string  `json:"regions"`
	VerifiedAt   time.Time `json:"verified_at"`
}

type Fence struct {
	// This evidence must record infrastructure fencing independently of DNS and
	// the old Kubernetes API. A signature is not a substitute for that operation.
	Infrastructure Object    `json:"infrastructure"`
	WitnessCut     Object    `json:"witness_cut"`
	CompletedAt    time.Time `json:"completed_at"`
}

type Manifest struct {
	Version      int        `json:"version"`
	ID           string     `json:"id"`
	SourceEpoch  string     `json:"source_epoch"`
	TargetEpoch  string     `json:"target_epoch"`
	SourceRegion string     `json:"source_region"`
	TargetRegion string     `json:"target_region"`
	BackupBucket string     `json:"backup_bucket"`
	CutAt        time.Time  `json:"cut_at"`
	BarrierEpoch int64      `json:"barrier_epoch,omitempty"`
	SealedAt     time.Time  `json:"sealed_at"`
	Databases    []Database `json:"databases"`
	Objects      Objects    `json:"objects"`
	Keys         Keys       `json:"keys"`
	Journal      Journal    `json:"journal"`
	Fence        Fence      `json:"fence"`
}

func validUUID(value string) bool {
	id, err := uuid.Parse(value)
	return err == nil && id != uuid.Nil && id.String() == value
}

func shardKey(s Shard) string { return s.Service + "/" + s.ID }

func (s Shard) valid() bool {
	switch s.Service {
	case "identity", "memories", "media", "discovery", "archives":
	default:
		return false
	}
	return shardPattern.MatchString(s.ID) && validUUID(s.DatabaseID)
}

func validKeys(ids []string) bool {
	if len(ids) == 0 || len(ids) > 1024 || !slices.IsSorted(ids) {
		return false
	}
	for i, id := range ids {
		if !keyPattern.MatchString(id) || strings.Contains(id, "..") || i > 0 && ids[i-1] == id {
			return false
		}
	}
	return true
}

func (t Topology) Validate() error {
	if t.Version != Version || !validUUID(t.SourceEpoch) || len(t.Shards) < 5 || len(t.Shards) > 4096 || !validKeys(t.KeyIDs) {
		return ErrManifest
	}
	services, ids := map[string]bool{}, map[string]bool{}
	for i, s := range t.Shards {
		if !s.valid() || i > 0 && shardKey(t.Shards[i-1]) >= shardKey(s) || ids[s.DatabaseID] {
			return ErrManifest
		}
		services[s.Service], ids[s.DatabaseID] = true, true
	}
	if len(services) != 5 {
		return ErrManifest
	}
	return nil
}

func validBucket(s string) bool {
	return bucketPattern.MatchString(s) && !strings.Contains(s, "..") && !strings.Contains(s, ".-") && !strings.Contains(s, "-.")
}

func (o Object) valid(prefix string) bool {
	if o.Bytes == 0 || !digestPattern.MatchString(o.SHA256) || len(o.Key) > 1024 || !strings.HasPrefix(o.Key, prefix) {
		return false
	}
	for _, part := range strings.Split(o.Key, "/") {
		if part == "" || part == "." || part == ".." {
			return false
		}
		for _, r := range part {
			if r < 33 || r > 126 || r == '\\' || r == '%' {
				return false
			}
		}
	}
	return true
}

func utc(t time.Time) bool {
	_, offset := t.Zone()
	return !t.IsZero() && offset == 0 && t.Nanosecond() == 0
}
func (m Manifest) evidenceTime(t time.Time) bool {
	return utc(t) && !t.Before(m.CutAt) && !t.After(m.SealedAt)
}

func lsn(s string) (uint64, bool) {
	if !lsnPattern.MatchString(s) {
		return 0, false
	}
	parts := strings.Split(s, "/")
	high, e1 := strconv.ParseUint(parts[0], 16, 32)
	low, e2 := strconv.ParseUint(parts[1], 16, 32)
	return high<<32 | low, e1 == nil && e2 == nil
}

// Validate checks a complete inventory and a bounded incident-to-cut loss. It
// never opens an application, grants SQL access or manufactures fence evidence.
func (m Manifest) Validate(t Topology, incident time.Time) error {
	if t.Validate() != nil || (m.Version != Version && m.Version != VerifiedPointVersion) || !validUUID(m.ID) || !validUUID(m.TargetEpoch) ||
		m.SourceEpoch != t.SourceEpoch || m.TargetEpoch == m.SourceEpoch ||
		m.SourceRegion != "ru-6" || m.TargetRegion != "ru-1" || !validBucket(m.BackupBucket) ||
		!utc(m.CutAt) || !utc(m.SealedAt) || m.SealedAt.Before(m.CutAt) || incident.IsZero() ||
		incident.Before(m.CutAt) || incident.Sub(m.CutAt) > MaximumLoss || len(m.Databases) != len(t.Shards) {
		return ErrManifest
	}
	if m.Version == Version && m.BarrierEpoch != 0 || m.Version == VerifiedPointVersion && m.BarrierEpoch < 1 {
		return ErrManifest
	}
	prefix := "recovery/" + m.ID + "/"
	if !m.Fence.Infrastructure.valid(prefix+"fence/") || !m.Fence.WitnessCut.valid(prefix+"journal/") || !m.evidenceTime(m.Fence.CompletedAt) {
		return ErrManifest
	}
	destinations := map[string]bool{}
	for i, d := range m.Databases {
		if destinations[d.DestinationPrefix] || d.Shard != t.Shards[i] || !shardPattern.MatchString(d.ServerName) || d.DestinationPrefix != "postgres/"+d.ServerName ||
			!d.BackupInfo.valid(prefix+"postgres/"+shardKey(d.Shard)+"/") || !utc(d.BackupStoppedAt) || d.BackupStoppedAt.After(m.CutAt) ||
			d.RestorePoint != pointName(m.ID) || d.Timeline == 0 || !m.evidenceTime(d.WALThroughAt) {
			return fmt.Errorf("%w: database %d", ErrManifest, i)
		}
		if m.Version == VerifiedPointVersion {
			if d.CutProof == nil || !d.CutProof.valid(prefix+"postgres/"+shardKey(d.Shard)+"/") ||
				d.CutProof.Key != prefix+"postgres/"+shardKey(d.Shard)+"/point.json" {
				return fmt.Errorf("%w: database %d lacks a recorded cut", ErrManifest, i)
			}
		} else if d.CutProof != nil {
			return ErrManifest
		}
		destinations[d.DestinationPrefix] = true
		backupTime, err := time.Parse("20060102T150405", d.BackupID)
		if err != nil || backupTime.After(d.BackupStoppedAt) {
			return ErrManifest
		}
		systemID, err := strconv.ParseUint(d.SystemID, 10, 64)
		if err != nil || systemID == 0 || strconv.FormatUint(systemID, 10) != d.SystemID {
			return ErrManifest
		}
		target, ok := lsn(d.TargetLSN)
		through, complete := lsn(d.WALThroughLSN)
		if !ok || !complete || target == 0 || through < target {
			return ErrManifest
		}
	}
	if !validUUID(m.Objects.ReplicaID) || !validBucket(m.Objects.SourceBucket) || !validBucket(m.Objects.ReplicaBucket) ||
		m.Objects.SourceBucket == m.Objects.ReplicaBucket || m.Objects.ReplicaBucket == m.BackupBucket || m.Objects.SourceBucket == m.BackupBucket ||
		!m.validMediaEvidence(prefix+"objects/") || !m.evidenceTime(m.Objects.VerifiedAt) ||
		(m.Objects.Count == 0) != (m.Objects.TotalBytes == 0) {
		return ErrManifest
	}
	if m.Keys.Format != "age-v1" || !m.Keys.Archive.valid(prefix+"keys/") || !slices.Equal(m.Keys.IDs, t.KeyIDs) || !m.evidenceTime(m.Keys.VerifiedAt) {
		return ErrManifest
	}
	if !validUUID(m.Journal.LedgerID) || m.Journal.Epoch == 0 || !m.Journal.Cut.valid(prefix+"journal/") ||
		m.Journal.Cut != m.Fence.WitnessCut || !m.Journal.Manifest.valid(prefix+"journal/") || m.Journal.Cut.Key == m.Journal.Manifest.Key ||
		!slices.Equal(m.Journal.Regions, []string{"ru-1", "ru-6"}) || !m.evidenceTime(m.Journal.VerifiedAt) {
		return ErrManifest
	}
	if m.Version == VerifiedPointVersion && !digestPattern.MatchString(m.Journal.ReplayDigest) {
		return fmt.Errorf("%w: journal replay digest required", ErrManifest)
	}
	return nil
}

type Signed struct {
	Manifest  Manifest `json:"manifest"`
	KeyID     string   `json:"key_id"`
	Signature []byte   `json:"signature"`
}

func payload(m Manifest, keyID string) ([]byte, error) {
	if !keyPattern.MatchString(keyID) {
		return nil, ErrManifest
	}
	raw, err := json.Marshal(struct {
		Domain   string   `json:"domain"`
		KeyID    string   `json:"key_id"`
		Manifest Manifest `json:"manifest"`
	}{"memoryplanet.site-recovery.v1", keyID, m})
	if err != nil || len(raw) > MaxBytes {
		return nil, ErrManifest
	}
	return raw, nil
}

func Seal(m Manifest, t Topology, incident time.Time, keyID string, key ed25519.PrivateKey) (Signed, error) {
	if len(key) != ed25519.PrivateKeySize || m.Validate(t, incident) != nil {
		return Signed{}, ErrManifest
	}
	raw, err := payload(m, keyID)
	if err != nil {
		return Signed{}, err
	}
	return Signed{Manifest: m, KeyID: keyID, Signature: ed25519.Sign(key, raw)}, nil
}

func (s Signed) Verify(t Topology, incident time.Time, keys map[string]ed25519.PublicKey) (string, error) {
	key := keys[s.KeyID]
	if len(key) != ed25519.PublicKeySize || len(s.Signature) != ed25519.SignatureSize {
		return "", ErrManifest
	}
	raw, err := payload(s.Manifest, s.KeyID)
	if err != nil || !ed25519.Verify(key, raw, s.Signature) || s.Manifest.Validate(t, incident) != nil {
		return "", ErrManifest
	}
	hash := sha256.Sum256(raw)
	return hex.EncodeToString(hash[:]), nil
}
