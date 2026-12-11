package recoveryset

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"

	"memoryplanet/platform/database"
	"memoryplanet/platform/recovery"
)

// PrimaryTarget is derived from a signed PostgreSQL cut. Preparing it changes
// catalog metadata on the isolated copy and leaves the application disconnected.
type PrimaryTarget struct {
	target      recovery.RestoreTarget
	shard       Shard
	sourceEpoch string
	systemID    string
	replayLSN   string
	proof       string
	host        string
}

func (v Verified) PrimaryTarget(key, restoreID, sourceDatabase string) (PrimaryTarget, error) {
	m := v.manifest
	if v.digest == "" || m.Version != VerifiedPointVersion || !validUUID(restoreID) {
		return PrimaryTarget{}, ErrManifest
	}
	for _, primary := range m.Databases {
		if shardKey(primary.Shard) != key {
			continue
		}
		owner := primary.Shard.Service
		target := recovery.RestoreTarget{
			ID: restoreID, Epoch: m.TargetEpoch, DatabaseID: primary.Shard.DatabaseID,
			Owner: owner, SourceDatabase: sourceDatabase, TargetDatabase: restoredDatabaseName(owner, restoreID),
			Snapshot: recovery.Fence{SetID: m.ID, Epoch: m.BarrierEpoch},
		}
		if !target.Valid() || !strings.HasPrefix(sourceDatabase, "mp_"+owner) {
			return PrimaryTarget{}, recovery.ErrFence
		}
		namespace := RecoveryClusterValues{SetID: m.ID}.Namespace()
		return PrimaryTarget{
			target: target, shard: primary.Shard, sourceEpoch: m.SourceEpoch,
			systemID: primary.SystemID, replayLSN: primary.TargetLSN,
			proof: v.digest + "/" + restoreID,
			host:  restoredDatabaseHost(primary.Shard.ID, namespace, "rw"),
		}, nil
	}
	return PrimaryTarget{}, errors.New("primary is absent from the signed cut")
}

func restoredDatabaseName(owner, restoreID string) string {
	return "mp_" + owner + "_r_" + strings.ReplaceAll(restoreID, "-", "")
}

func restoredDatabaseHost(shard, namespace, serviceSuffix string) string {
	return "pg-" + shard + "-" + serviceSuffix + "." + namespace + ".svc.cluster.local"
}

func (p PrimaryTarget) Target() recovery.RestoreTarget { return p.target }

func (p PrimaryTarget) Prepare(ctx context.Context, dsn string) error {
	config, err := pgx.ParseConfig(dsn)
	if err != nil {
		return errors.New("invalid restore maintenance connection")
	}
	if config.Host != p.host || config.Port != 5432 || config.User != "postgres" || config.Database != "postgres" ||
		config.TLSConfig == nil || config.TLSConfig.ServerName != p.host || config.TLSConfig.RootCAs == nil ||
		config.TLSConfig.InsecureSkipVerify || len(config.Fallbacks) != 0 ||
		(config.TLSConfig.MaxVersion != 0 && config.TLSConfig.MaxVersion < tls.VersionTLS13) {
		return errors.New("maintenance connection requires the isolated primary DNS name and verified TLS")
	}
	config.TLSConfig.MinVersion = tls.VersionTLS13
	config.ChannelBinding = "require"
	config.RequireAuth = "scram-sha-256"
	config.RuntimeParams["search_path"] = "pg_catalog,pg_temp"
	return p.prepare(ctx, config)
}

type restoredDatabase struct {
	name    string
	marked  bool
	runtime bool
}

func (p PrimaryTarget) prepare(ctx context.Context, config *pgx.ConnConfig) error {
	admin, err := pgx.ConnectConfig(ctx, config)
	if err != nil {
		return errors.New("restore maintenance connection unavailable")
	}
	defer admin.Close(context.Background())
	var current bool
	err = admin.QueryRow(ctx, `SELECT NOT pg_is_in_recovery()
   AND (pg_control_system()).system_identifier::text=$1
   AND EXISTS(SELECT 1 FROM pg_roles WHERE rolname=session_user AND rolsuper)`, p.systemID).Scan(&current)
	if err != nil || !current {
		return errors.New("maintenance endpoint is not the expected recovered PostgreSQL system")
	}
	// The lock and catalog mutation use the maintenance database, so rename
	// can run with all sessions disconnected from the application database.
	if _, err := admin.Exec(ctx, "SELECT pg_advisory_lock(hashtextextended('memoryplanet.prepare-restored-primary',0))"); err != nil {
		return err
	}
	local, err := p.findDatabase(ctx, admin)
	if err != nil {
		return errors.New("one source or previously prepared database of the expected owner required")
	}
	if err = p.verifyRestoredCut(ctx, config, local.name, local.marked); err != nil {
		return err
	}
	if local.marked {
		if local.runtime {
			return errors.New("prepared primary did not keep its runtime grant closed")
		}
		return nil
	}
	if local.name != p.target.SourceDatabase {
		return errors.New("destination database lacks this restore marker")
	}

	// Direct catalog changes and the durable proof commit together. A lost
	// acknowledgment can be resolved by re-reading the exact rename and proof.
	target := pgx.Identifier{p.target.TargetDatabase}.Sanitize()
	source := pgx.Identifier{p.target.SourceDatabase}.Sanitize()
	runtime := pgx.Identifier{"mp_" + p.target.Owner + "_runtime"}.Sanitize()
	return database.InTx(ctx, admin, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SET LOCAL lock_timeout='3s'"); err != nil {
			return err
		}
		for _, sql := range []string{
			"ALTER DATABASE " + source + " RENAME TO " + target,
			"REVOKE CONNECT ON DATABASE " + target + " FROM PUBLIC, " + runtime,
			"ALTER DATABASE " + target + " SET memoryplanet.verified_restore TO '" + p.proof + "'",
		} {
			if _, err := tx.Exec(ctx, sql); err != nil {
				return err
			}
		}
		var runtimeCanConnect bool
		err := tx.QueryRow(ctx, "SELECT has_database_privilege($1,$2,'CONNECT')",
			"mp_"+p.target.Owner+"_runtime", p.target.TargetDatabase).Scan(&runtimeCanConnect)
		if err == nil && runtimeCanConnect {
			return errors.New("runtime retains an inherited database grant")
		}
		return err
	})
}

func (p PrimaryTarget) findDatabase(ctx context.Context, admin *pgx.Conn) (restoredDatabase, error) {
	rows, err := admin.Query(ctx, `SELECT d.datname,
    COALESCE($4=ANY(s.setconfig),false) AND d.datname=$3,
    has_database_privilege($5,d.oid,'CONNECT')
FROM pg_database d LEFT JOIN pg_db_role_setting s ON s.setdatabase=d.oid AND s.setrole=0
WHERE d.datname IN ($2,$3) AND pg_get_userbyid(d.datdba)=$1`,
		"mp_"+p.target.Owner+"_owner", p.target.SourceDatabase, p.target.TargetDatabase,
		"memoryplanet.verified_restore="+p.proof, "mp_"+p.target.Owner+"_runtime")
	if err != nil {
		return restoredDatabase{}, err
	}
	return pgx.CollectExactlyOneRow(rows, func(row pgx.CollectableRow) (restoredDatabase, error) {
		var d restoredDatabase
		err := row.Scan(&d.name, &d.marked, &d.runtime)
		return d, err
	})
}

func (p PrimaryTarget) verifyRestoredCut(ctx context.Context, config *pgx.ConnConfig, name string, marked bool) error {
	inspection := config.Copy()
	inspection.Database = name
	conn, err := pgx.ConnectConfig(ctx, inspection)
	if err != nil {
		return errors.New("restored database inspection unavailable")
	}
	defer conn.Close(context.Background())
	t := p.target
	var matches bool
	err = conn.QueryRow(ctx, `SELECT s.service=$1 AND s.shard_id=$2 AND s.recovery_epoch=$3
   AND b.database_id=$4 AND b.recovery_set_id=$5 AND b.epoch=$6
   AND NOT pg_is_in_recovery() AND (pg_control_system()).system_identifier::text=$7
   AND CASE WHEN $9::boolean THEN
       b.phase='FROZEN' OR (b.phase='RESTORING' AND b.restore_id=$10
       AND b.restore_epoch=$11 AND b.restore_database=current_database() AND b.source_database=$12)
       ELSE b.phase='FROZEN' AND pg_last_wal_replay_lsn()=$8::pg_lsn END
FROM runtime.shard_identity s CROSS JOIN runtime.recovery_barrier b
WHERE s.singleton AND b.singleton`,
		t.Owner, p.shard.ID, p.sourceEpoch, t.DatabaseID, t.Snapshot.SetID,
		t.Snapshot.Epoch, p.systemID, p.replayLSN, marked, t.ID, t.Epoch, t.SourceDatabase).Scan(&matches)
	if err != nil || !matches {
		return fmt.Errorf("%s: restored primary does not match the signed WAL cut and closed barrier", shardKey(p.shard))
	}
	return nil
}
