package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/privacy"
	"memoryplanet/platform/privacysink"
)

// Discovery's projection is never access authority. Any restriction invalidates
// its owner segment; rebuild from Memories is required before full readiness.
func ReplayRestriction(ctx context.Context, tx pgx.Tx, event privacysink.Verified, _ wire.Restriction) error {
	i := event.Intent
	if i.Action == "ACCOUNT_DELETE" {
		_, err := tx.Exec(
			ctx,
			`INSERT INTO app.owner_segments(owner_id,generation,desired_revision,tombstoned,dirty)
   VALUES($1,greatest($2::bigint,1),1,true,false) ON CONFLICT(owner_id) DO UPDATE SET
   generation=greatest(app.owner_segments.generation,$2),tombstoned=true,dirty=false,
   current_build=NULL,build_id=NULL,build_revision=0,build_after=NULL,lease_id=NULL,lease_until=NULL`,
			i.OwnerID,
			i.Generation,
		)
		return err
	}
	_, err := tx.Exec(ctx, `UPDATE app.owner_segments SET dirty=true,current_build=NULL,build_id=NULL,
  build_revision=0,build_after=NULL,lease_id=NULL,lease_until=NULL WHERE owner_id=$1 AND NOT tombstoned`, i.OwnerID)
	return err
}
