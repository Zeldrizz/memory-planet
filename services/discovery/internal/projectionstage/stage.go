// Package projectionstage builds Discovery's derived rows from a frozen
// Memories snapshot. It never uses an old cache as the source of truth.
package projectionstage

import (
	"context"
	"errors"

	"github.com/google/uuid"

	"memoryplanet/platform/shards"
	"memoryplanet/platform/shardstage"
)

// Copy preserves exact owner generations and spatial revisions. A stable build
// ID from the selected cut lets the operator compare a retry row for row.
func Copy(ctx context.Context, sourceDSN, sourceSet string, catalog *shards.Catalog, directory string) (map[string]uint64, error) {
	set, err := uuid.Parse(sourceSet)
	if err != nil || set == uuid.Nil || set.String() != sourceSet || catalog == nil || catalog.Service() != "discovery" {
		return nil, errors.New("frozen Memories set and Discovery catalogue required")
	}
	return shardstage.Copy(ctx, sourceDSN, sourceSet, catalog, directory, shardstage.Plan{
		Service: "discovery", SourceService: "memories", Projections: []shardstage.Projection{
			{
				Table: shardstage.Table{Schema: "app", Name: "owner_segments", Key: []string{"owner_id"},
					Columns: []string{"owner_id", "generation", "desired_revision", "revision", "tombstoned", "current_build", "dirty"}},
				Source: `SELECT ` + shardstage.Destination("s.id") + `, jsonb_build_object(
					'owner_id',s.id,'generation',s.generation,'desired_revision',coalesce(r.spatial_revision,1),
					'revision',CASE WHEN s.state='ACTIVE' AND NOT s.tombstoned THEN coalesce(r.spatial_revision,1) ELSE 0 END,
					'tombstoned',s.tombstoned,
					'current_build',CASE WHEN s.state='ACTIVE' AND NOT s.tombstoned THEN $2::uuid END,
					'dirty',false)
					FROM app.subjects s LEFT JOIN app.owner_revisions r ON r.owner_id=s.id`,
				Parameters: []any{sourceSet},
			},
			{
				Table: shardstage.Table{Schema: "app", Name: "candidate_points",
					Key: []string{"owner_id", "build_id", "memory_id"}, Columns: []string{"owner_id", "build_id", "memory_id", "location"}},
				Source: `SELECT ` + shardstage.Destination("m.owner_id") + `, jsonb_build_object(
					'owner_id',m.owner_id,'build_id',$2::uuid,'memory_id',m.id,'location',m.approved_location)
					FROM app.memories m JOIN app.subjects s ON s.id=m.owner_id
					WHERE m.state='PUBLISHED' AND s.state='ACTIVE' AND NOT s.tombstoned`,
				Parameters: []any{sourceSet},
			},
		},
	})
}
