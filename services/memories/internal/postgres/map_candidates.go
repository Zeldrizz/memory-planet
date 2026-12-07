package postgres

import (
	"context"

	wire "memoryplanet/contracts/discovery"
	"memoryplanet/memories/internal/mapread"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/securetoken"
)

// Called inside WithRequest only. The revision lock remains held until the map
// query commits, so a concurrently committed edit cannot be hidden by old IDs.
func (s *Store) SpatialRevision(ctx context.Context, owner string) (wire.Revision, error) {
	out := wire.Revision{OwnerID: owner, RecoveryEpoch: s.Epoch}
	err := s.Pool.QueryRow(ctx, `SELECT s.generation,r.spatial_revision,s.tombstoned
 FROM app.owner_revisions r JOIN app.subjects s ON s.id=r.owner_id
 WHERE r.owner_id=$1 AND s.state='ACTIVE' AND NOT s.tombstoned
 AND app.live_subject(s.id)
 FOR SHARE OF r,s`, owner).Scan(&out.Generation, &out.Revision, &out.Tombstoned)
	return out, Translate(err)
}

func (s *Store) MapCandidates(
	ctx context.Context,
	actor string,
	f memory.Filter,
	b memory.Bounds,
	zoom float64,
	keys securetoken.Keyring,
	proof *wire.Candidates,
) ([]memory.MapItem, error) {
	var ids []string
	if proof != nil && proof.Complete && proof.OwnerID == mapread.SingleOwner(actor, f) &&
		len(proof.IDs) <= wire.CandidateLimit {
		current, err := s.SpatialRevision(ctx, proof.OwnerID)
		if err != nil && fault.Code(err) != "resource_not_found" {
			return nil, err
		}
		if err == nil && current == proof.Revision {
			ids = append([]string{}, proof.IDs...)
		}
	}
	return s.mapMemories(ctx, actor, f, b, zoom, keys, ids)
}
