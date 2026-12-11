package recoveryset

import (
	"context"
	"errors"

	wire "memoryplanet/contracts/recovery"
)

type ActivationEvidence struct {
	VerifyInput
	EvidenceDir string `json:"evidence_dir"`
}

// AuthorizeActivation checks that the operator plan uses the entire physical
// inventory in the signed set. It also checks the retained fence attestations.
// Their physical collection and cloud control-plane verification precede signing.
func (v Verified) AuthorizeActivation(ctx context.Context, p wire.ActivationPlan, directory string) error {
	if err := v.checkActivationScope(p); err != nil {
		return err
	}
	return v.verifyFenceEvidence(ctx, directory)
}

func (v Verified) verifyFenceEvidence(ctx context.Context, directory string) error {
	m := v.manifest
	root, err := openEvidenceRoot(directory)
	if err != nil {
		return err
	}
	defer root.Close()
	for _, object := range []Object{m.Fence.Infrastructure, m.Fence.WitnessCut} {
		if err = verifyObject(ctx, root, object, nil); err != nil {
			return err
		}
	}
	return nil
}

func (v Verified) checkActivationScope(p wire.ActivationPlan) error {
	m, layout := v.manifest, p.Layout
	if m.Version != VerifiedPointVersion || layout == nil || v.digest == "" ||
		layout.ManifestSHA256 != v.digest || layout.SourceEpoch != m.SourceEpoch ||
		p.Stamp.Epoch != m.TargetEpoch || p.Stamp.SnapshotID != m.ID || p.Stamp.SnapshotEpoch != m.BarrierEpoch ||
		p.Storage.SourceBucket != m.Objects.SourceBucket || p.Storage.TargetBucket != m.Objects.ReplicaBucket ||
		p.Storage.ReplicaID != m.Objects.ReplicaID || len(layout.Primaries) != len(m.Databases) {
		return errors.New("activation plan differs from the signed recovery set")
	}
	if m.Journal.ReplayDigest == "" || p.Stamp.JournalDigest != m.Journal.ReplayDigest {
		return errors.New("applied journal digest differs from the signed recovery set")
	}
	for _, database := range m.Databases {
		expected := database.Shard
		primary, ok := layout.Primaries[shardKey(expected)]
		if !ok || primary.Owner != expected.Service || primary.Shard != expected.ID ||
			primary.SourceDatabaseID != expected.DatabaseID {
			return errors.New("activation inventory differs from the signed physical primaries")
		}
	}
	return nil
}
