package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/privacy"
	"memoryplanet/platform/privacysink"
)

// Archives cannot serve an old export containing data revoked after its backup.
// Conservatively expire that owner's restored workflows for any restriction.
func ReplayRestriction(ctx context.Context, tx pgx.Tx, event privacysink.Verified, _ wire.Restriction) error {
	i := event.Intent
	if i.Action == "ACCOUNT_DELETE" {
		if _, err := tx.Exec(ctx, `INSERT INTO app.owners(id,generation,identity_version,tombstoned)
   VALUES($1,greatest($2::bigint,1),1,true) ON CONFLICT(id) DO UPDATE SET tombstoned=true,
   generation=greatest(app.owners.generation,$2)`, i.OwnerID, i.Generation); err != nil {
			return err
		}
	}
	_, err := tx.Exec(ctx, `UPDATE app.workflows SET closed=true,state='CANCELLED',
  generation=generation+CASE WHEN closed THEN 0 ELSE 1 END,phase='CLEANUP',
  reports_retained=false,cleanup_complete=false,output=NULL,library=NULL,
  lease_token=NULL,lease_until=NULL,available_at=now(),updated_at=now()
  WHERE owner_id=$1 AND (NOT closed OR reports_retained OR output IS NOT NULL)`, i.OwnerID)
	return err
}
