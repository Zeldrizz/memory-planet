package recoveryset

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"io"
	"time"
)

// Verified exposes a manifest only after checking its signer, independent
// topology and the selected incident. Evidence is authenticated as it is used.
type Verified struct {
	manifest Manifest
	digest   string
}

type VerifyInput struct {
	ManifestPath string    `json:"manifest_path"`
	TopologyPath string    `json:"topology_path"`
	PublicKey    string    `json:"public_key_path"`
	KeyID        string    `json:"key_id"`
	IncidentAt   time.Time `json:"incident_at"`
}

func OpenVerified(in VerifyInput) (Verified, error) {
	var topology Topology
	if err := DecodePrivate(in.TopologyPath, &topology); err != nil {
		return Verified{}, err
	}
	var signed Signed
	if err := DecodePrivate(in.ManifestPath, &signed); err != nil {
		return Verified{}, err
	}
	key, err := readPublicKey(in.PublicKey)
	if err != nil {
		return Verified{}, err
	}
	return VerifySigned(signed, topology, in.IncidentAt, in.KeyID, key)
}

func VerifySigned(signed Signed, topology Topology, incident time.Time, keyID string, key ed25519.PublicKey) (Verified, error) {
	digest, err := signed.Verify(topology, incident, map[string]ed25519.PublicKey{keyID: key})
	if err != nil {
		return Verified{}, err
	}
	// The input may be reused by its caller. Copy the collections holding
	// authority before sharing a verified handle.
	m := signed.Manifest
	m.Databases = append([]Database(nil), m.Databases...)
	for i := range m.Databases {
		if proof := m.Databases[i].CutProof; proof != nil {
			value := *proof
			m.Databases[i].CutProof = &value
		}
	}
	m.Objects.Sections = append([]MediaSection(nil), m.Objects.Sections...)
	return Verified{manifest: m, digest: digest}, nil
}

func DecodePrivate(path string, value any) error {
	raw, err := ReadPrivate(path)
	if err != nil {
		return err
	}
	return Decode(bytes.NewReader(raw), value)
}

func readPublicKey(path string) (ed25519.PublicKey, error) {
	raw, err := ReadPrivate(path)
	if err != nil {
		return nil, err
	}
	block, rest := pem.Decode(raw)
	if block == nil || block.Type != "PUBLIC KEY" || len(bytes.TrimSpace(rest)) != 0 || len(block.Headers) != 0 {
		return nil, errors.New("one Ed25519 PKIX public key required")
	}
	value, err := x509.ParsePKIXPublicKey(block.Bytes)
	key, ok := value.(ed25519.PublicKey)
	if err != nil || !ok {
		return nil, errors.New("Ed25519 PKIX public key required")
	}
	return key, nil
}

type MediaBinding struct {
	SetID, SourceEpoch, TargetEpoch        string
	SourceBucket, ReplicaBucket, ReplicaID string
	Digest                                 string
	BarrierEpoch                           int64
}

// MediaBinding returns the SQL and storage scope authenticated by the signer.
func (v Verified) MediaBinding() MediaBinding {
	m := v.manifest
	return MediaBinding{SetID: m.ID, SourceEpoch: m.SourceEpoch, TargetEpoch: m.TargetEpoch,
		SourceBucket: m.Objects.SourceBucket, ReplicaBucket: m.Objects.ReplicaBucket,
		ReplicaID: m.Objects.ReplicaID, Digest: v.digest, BarrierEpoch: m.BarrierEpoch}
}

// WalkMedia authenticates the exact file for the named primary. The caller
// must roll back its work if verification fails after visiting any records.
func (v Verified) WalkMedia(ctx context.Context, directory string, shard Shard, visit func(MediaObject) error) error {
	for _, section := range v.manifest.Objects.Sections {
		if section.Shard != shard {
			continue
		}
		root, err := openEvidenceRoot(directory)
		if err != nil {
			return err
		}
		defer root.Close()
		return verifyObject(ctx, root, section.File, func(input io.Reader) error {
			return v.manifest.walkInventory(ctx, input, []Shard{shard}, section.Total, visit)
		})
	}
	return errors.New("signed inventory lacks this Media primary")
}
