package placementcheck

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"memoryplanet/identity/internal/identity"
	"memoryplanet/identity/internal/registration"
	"memoryplanet/platform/shards"
)

type registrationRow struct {
	owner, email, handle, state string
	createdAt                   time.Time
}

func stageRegistration(ctx context.Context, source pgx.Tx, catalog *shards.Catalog, set uuid.UUID,
	primaries map[string]stagingPrimary, counts map[string]uint64,
) error {
	lookup := stagingWriter(principalLocator, primaries)
	receipt := stagingWriter(ownerReceipt, primaries)
	participants := stagingWriter(registrationParticipant, primaries)
	workflows := stagingWriter(registrationWorkflow, primaries)
	rows, err := source.Query(ctx, `SELECT id::text,coalesce(email_normalized,''),coalesce(handle,''),state,created_at FROM app.users`)
	if err != nil {
		return errors.New("registration source unavailable")
	}
	defer rows.Close()
	for rows.Next() {
		var row registrationRow
		if err := rows.Scan(&row.owner, &row.email, &row.handle, &row.state, &row.createdAt); err != nil {
			return errors.New("invalid registration source row")
		}
		if row.state == "DELETED" {
			if row.email != "" || row.handle != "" {
				return errors.New("deleted source account retains a login")
			}
			continue
		}
		if err := stageAccountRegistration(ctx, catalog, set, row, lookup, receipt, participants, workflows); err != nil {
			return err
		}
	}
	if rows.Err() != nil {
		return errors.New("registration source scan did not complete")
	}
	for _, writer := range []*batchWriter{lookup, receipt, participants, workflows} {
		count, err := writer.finish(ctx)
		if err != nil {
			return err
		}
		counts[writer.table.name] = count
	}
	return nil
}

func stageAccountRegistration(ctx context.Context, catalog *shards.Catalog, set uuid.UUID, row registrationRow,
	lookup, receipt, participants, workflows *batchWriter,
) error {
	const domain = "memoryplanet/identity-legacy-registration/v1"
	normalized, err := identity.NormalizeEmail(row.email)
	if err != nil || normalized != row.email || !identity.ValidHandle(row.handle) {
		return errors.New("source account uses an invalid login")
	}
	owner, err := catalog.Owner(row.owner)
	if err != nil {
		return errors.New("invalid owner of a legacy login")
	}
	emailBucket, err := registration.PrincipalBucket("email", row.email)
	if err != nil {
		return errors.New("invalid legacy email routing key")
	}
	handleBucket, err := registration.PrincipalBucket("handle", row.handle)
	if err != nil {
		return errors.New("invalid legacy handle routing key")
	}
	email, _ := catalog.Bucket(emailBucket)
	handle, _ := catalog.Bucket(handleBucket)
	epoch := catalog.Epoch()
	command := uuid.NewSHA1(set, []byte(domain+"\x00"+epoch+"\x00"+row.owner)).String()
	digest := fmt.Sprintf("%x", sha256.Sum256([]byte(domain+"\x00"+command)))
	for _, principal := range []struct {
		kind, login, shard string
	}{{"email", row.email, email.ShardID}, {"handle", row.handle, handle.ShardID}} {
		if err := stageJSON(ctx, lookup, principal.shard, map[string]any{
			"kind": principal.kind, "login": principal.login, "state": "ACTIVE", "owner_id": row.owner, "command_id": command,
		}); err != nil {
			return err
		}
	}
	if err := stageJSON(ctx, receipt, owner.ShardID, map[string]any{
		"owner_id": row.owner, "command_id": command, "payload_hash": digest, "coordinator_bucket": email.Bucket,
	}); err != nil {
		return err
	}
	for _, participant := range []struct {
		role  string
		route shards.Route
	}{{"OWNER", owner}, {"HANDLE", handle}} {
		if err := stageJSON(ctx, participants, participant.route.ShardID, map[string]any{
			"command_id": command, "role": participant.role, "owner_id": row.owner, "recovery_epoch": epoch,
			"payload_hash": digest, "coordinator_bucket": email.Bucket, "bucket": participant.route.Bucket,
			"decision": registration.Commit,
		}); err != nil {
			return err
		}
	}
	return stageJSON(ctx, workflows, email.ShardID, map[string]any{
		"id": command, "owner_id": row.owner, "recovery_epoch": epoch, "payload_hash": digest,
		"coordinator_bucket": email.Bucket, "owner_bucket": owner.Bucket, "handle_bucket": handle.Bucket,
		"decision": registration.Commit, "completed": true, "available_at": row.createdAt,
		"created_at": row.createdAt, "completed_at": row.createdAt,
	})
}

func stageTokenLocators(ctx context.Context, source pgx.Tx, catalog *shards.Catalog, writer *batchWriter) error {
	rows, err := source.Query(ctx, `SELECT 'SESSION',token_hash,user_id::text FROM app.sessions
		UNION ALL SELECT purpose,token_hash,user_id::text FROM app.email_tokens`)
	if err != nil {
		return errors.New("source legacy tokens unavailable")
	}
	defer rows.Close()
	for rows.Next() {
		var owner string
		lookup := identity.TokenLookup{Bucket: -1, Legacy: true}
		if err := rows.Scan(&lookup.Purpose, &lookup.Hash, &owner); err != nil {
			return errors.New("invalid historical token reference")
		}
		bucket, err := lookup.LegacyLocatorBucket()
		if err != nil {
			return errors.New("invalid historical token bucket")
		}
		route, _ := catalog.Bucket(bucket)
		if err := stageJSON(ctx, writer, route.ShardID, map[string]any{
			"purpose": lookup.Purpose, "token_hash": "\\x" + hex.EncodeToString(lookup.Hash), "owner_id": owner,
		}); err != nil {
			return err
		}
	}
	if rows.Err() != nil {
		return errors.New("source historical token scan did not complete")
	}
	return nil
}

func stageJSON(ctx context.Context, writer *batchWriter, id string, value map[string]any) error {
	raw, err := json.Marshal(value)
	if err != nil {
		return fmt.Errorf("cannot encode %s staging row", writer.table.name)
	}
	return writer.add(ctx, id, raw)
}
