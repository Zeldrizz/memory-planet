package recoveryset

import (
	"context"
	"errors"

	wire "memoryplanet/contracts/recovery"
)

// AuthorizeBroker binds the complete physical checkpoint plan and target
// broker address to the same signed set used for SQL activation.
func (v Verified) AuthorizeBroker(ctx context.Context, plan wire.BrokerPlan, directory string) (string, error) {
	m := v.manifest
	if v.digest == "" || m.Version != VerifiedPointVersion || !plan.Sharded ||
		plan.Stamp.SnapshotID != m.ID || plan.Stamp.SnapshotEpoch != m.BarrierEpoch ||
		plan.Stamp.Epoch != m.TargetEpoch || m.Journal.ReplayDigest == "" ||
		plan.Stamp.JournalDigest != m.Journal.ReplayDigest || len(plan.Checkpoints) != len(m.Databases) {
		return "", errors.New("broker plan differs from the signed recovery set")
	}
	if _, err := plan.Digest(); err != nil {
		return "", err
	}
	for _, primary := range m.Databases {
		if _, ok := plan.Checkpoints[shardKey(primary.Shard)]; !ok {
			return "", errors.New("broker plan omits a signed primary")
		}
	}
	if err := v.verifyFenceEvidence(ctx, directory); err != nil {
		return "", err
	}
	namespace := RecoveryClusterValues{SetID: m.ID}.Namespace()
	return "tls://nats." + namespace + ".svc.cluster.local:4222", nil
}
