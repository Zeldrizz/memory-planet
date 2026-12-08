package shards

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"sort"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

var ErrPreparedConflict = errors.New("prepared transaction binding or decision conflicts with its receipt")
var ErrPreparedAborted = errors.New("prepared participant has a terminal abort fence")
var ErrPreparedMissing = errors.New("commit decision has neither a prepared participant nor a receipt")

type PreparedState string

const (
	PreparedAbsent    PreparedState = "ABSENT"
	PreparedAborted   PreparedState = "ABORTED"
	PreparedPending   PreparedState = "PREPARED"
	PreparedCommitted PreparedState = "COMMITTED"
)

type PreparedDecision string

const (
	CommitPrepared PreparedDecision = "COMMIT"
	AbortPrepared  PreparedDecision = "ABORT"
)

// Participant is an immutable handle for one physical participant. A service's
// durable coordinator owns the global decision. A terminal local abort fence
// excludes stale preparers. These primitives never choose a decision or replay SQL.
// A missing participant is not evidence that a global command was aborted.
type Participant struct {
	router     *Router
	command    string
	shard      string
	gid        string
	binding    [32]byte
	buckets    []int32
	generation []int64
}

func (p Participant) ShardID() string       { return p.shard }
func (p Participant) TransactionID() string { return p.gid }

// Participant binds a canonical command UUID, the caller's command digest and
// every owner placement. Owners must already be grouped by physical primary.
// The digest is part of the PostgreSQL GID: a different body or owner set cannot
// accidentally commit another prepared transaction with the same command UUID.
func (r *Router) Participant(command string, owners []string, digest [32]byte) (Participant, error) {
	id, err := uuid.Parse(command)
	if r.catalog == nil || err != nil || id == uuid.Nil || id.String() != command || len(owners) == 0 || len(owners) > 200 {
		return Participant{}, ErrRouteUnavailable
	}
	p := Participant{router: r, command: command}
	unique := map[string]bool{}
	routes := map[int]Route{}
	for _, owner := range owners {
		route, err := r.catalog.Owner(owner)
		if err != nil || (p.shard != "" && p.shard != route.ShardID) {
			return Participant{}, ErrRouteUnavailable
		}
		p.shard = route.ShardID
		unique[owner], routes[route.Bucket] = true, route
	}
	canonical := make([]string, 0, len(unique))
	for owner := range unique {
		canonical = append(canonical, owner)
	}
	sort.Strings(canonical)
	for bucket := range routes {
		p.buckets = append(p.buckets, int32(bucket))
	}
	sort.Slice(p.buckets, func(i, j int) bool { return p.buckets[i] < p.buckets[j] })
	for _, bucket := range p.buckets {
		p.generation = append(p.generation, routes[int(bucket)].Generation)
	}
	// Fixed field names and order are part of the v1 commitment format.
	// All values are finite strings, integers or arrays; encoding cannot fail.
	scope, _ := json.Marshal(struct {
		Purpose     string   `json:"purpose"`
		Service     string   `json:"service"`
		Epoch       string   `json:"epoch"`
		Command     string   `json:"command"`
		Shard       string   `json:"shard"`
		Owners      []string `json:"owners"`
		Buckets     []int32  `json:"buckets"`
		Generations []int64  `json:"generations"`
		Digest      [32]byte `json:"digest"`
	}{
		Purpose: "prepared-participant-v1", Service: r.catalog.service,
		Epoch: r.catalog.epoch, Command: command, Shard: p.shard,
		Owners: canonical, Buckets: p.buckets, Generations: p.generation,
		Digest: digest,
	})
	p.binding = sha256.Sum256(scope)
	shardDigest := sha256.Sum256([]byte(p.shard))
	epoch := uuid.MustParse(r.catalog.epoch)
	p.gid = "mp2:" + r.catalog.service + ":" + hex.EncodeToString(epoch[:]) + ":" + hex.EncodeToString(id[:]) + ":" + hex.EncodeToString(shardDigest[:8]) + ":" + hex.EncodeToString(p.binding[:])
	return p, nil
}

// Prepare keeps routing and domain locks until the coordinator resolves this
// participant. The mandatory receipt is inserted before fn, in the same SQL
// transaction. Successful return releases the connection, not those locks.
// An error after sending PREPARE is uncertain; recover the original handle.
func (r *Router) Prepare(ctx context.Context, p Participant, fn func(context.Context, pgx.Tx) error) (state PreparedState, err error) {
	if fn == nil {
		return "", ErrRouteUnavailable
	}
	err = r.withParticipant(ctx, p, "prepare", func(conn *pgx.Conn) error {
		if err := r.openGate(ctx, conn, p); err != nil {
			return err
		}
		tx, err := conn.Begin(ctx)
		if err != nil {
			return err
		}
		defer func() {
			if conn.PgConn().TxStatus() != 'I' {
				cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
				defer cancel()
				_ = tx.Rollback(cleanup)
			}
		}()
		if err = r.guardParticipant(ctx, tx, p); err != nil {
			return err
		}
		if gate, err := r.gateState(ctx, conn, p, true); err != nil {
			return err
		} else if gate == PreparedAborted {
			return ErrPreparedAborted
		}
		tag, err := tx.Exec(ctx, `INSERT INTO runtime.prepared_receipts(command_id,recovery_epoch,shard_id,binding_hash)
            VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING`, p.command, r.catalog.epoch, p.shard, p.binding[:])
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			state, err = r.committedReceipt(ctx, conn, p)
			if err == nil && state != PreparedCommitted {
				return ErrPreparedMissing
			}
			return err
		}
		if err = fn(ctx, tx); err != nil {
			return err
		}
		// Every byte comes from closed service names, UUIDs and hexadecimal
		// digests. PostgreSQL requires a string literal, not a bind parameter.
		if _, err = tx.Exec(ctx, "PREPARE TRANSACTION '"+p.gid+"'"); err != nil {
			return err
		}
		state = PreparedPending
		return nil
	})
	return state, err
}

// InspectPrepared observes one exact participant. ABSENT cannot distinguish a
// not-yet-started transaction from an aborted or lost participant. In particular
// it must never be treated as a successful COMMIT decision.
func (r *Router) InspectPrepared(ctx context.Context, p Participant) (state PreparedState, err error) {
	err = r.withParticipant(ctx, p, "inspect", func(conn *pgx.Conn) error {
		state, err = r.participantState(ctx, conn, p)
		return err
	})
	return state, err
}

// FinishPrepared applies an already durable decision. ABORT is complete only
// after its terminal gate excludes old preparers. COMMIT is idempotent only
// through the immutable receipt; missing both states returns ErrPreparedMissing.
// Finishing may release locks while a bucket or regional freeze is waiting.
func (r *Router) FinishPrepared(ctx context.Context, p Participant, decision PreparedDecision) (state PreparedState, err error) {
	if decision != CommitPrepared && decision != AbortPrepared {
		return "", ErrPreparedConflict
	}
	err = r.withParticipant(ctx, p, string(decision), func(conn *pgx.Conn) error {
		state, err = r.participantState(ctx, conn, p)
		if err != nil {
			return err
		}
		if state == PreparedCommitted {
			if decision == AbortPrepared {
				return ErrPreparedConflict
			}
			return nil
		}
		if state == PreparedPending {
			statement := "COMMIT PREPARED '"
			if decision == AbortPrepared {
				statement = "ROLLBACK PREPARED '"
			}
			if _, err = conn.Exec(ctx, statement+p.gid+"'"); err != nil {
				var databaseError *pgconn.PgError
				if !errors.As(err, &databaseError) || databaseError.Code != "42704" {
					return err
				}
				// A concurrent finisher may have consumed this exact GID.
			}
			state, err = r.participantState(ctx, conn, p)
			if err != nil {
				return err
			}
		}
		if decision == AbortPrepared {
			state, err = r.abortGate(ctx, conn, p)
			return err
		}
		if state == PreparedAborted {
			return ErrPreparedConflict
		}
		if state != PreparedCommitted {
			return ErrPreparedMissing
		}
		return nil
	})
	return state, err
}

func (r *Router) participantState(ctx context.Context, conn *pgx.Conn, p Participant) (PreparedState, error) {
	state, err := r.committedReceipt(ctx, conn, p)
	if err != nil || state == PreparedCommitted {
		return state, err
	}
	if gate, err := r.gateState(ctx, conn, p, false); err != nil || gate == PreparedAborted {
		return gate, err
	}
	var prepared bool
	if err := conn.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_prepared_xacts
        WHERE gid=$1 AND database=current_database() AND owner=current_user)`, p.gid).Scan(&prepared); err != nil {
		return "", err
	}
	if prepared {
		return PreparedPending, nil
	}
	// Use a fresh statement snapshot. COMMIT may have happened between the
	// first receipt read and pg_prepared_xacts; that must not look like loss.
	if receipt, err := r.committedReceipt(ctx, conn, p); err != nil || receipt == PreparedCommitted {
		return receipt, err
	}
	return r.gateState(ctx, conn, p, false)
}

func (r *Router) committedReceipt(ctx context.Context, conn *pgx.Conn, p Participant) (PreparedState, error) {
	var binding []byte
	var shard string
	err := conn.QueryRow(ctx, `SELECT binding_hash,shard_id FROM runtime.prepared_receipts
        WHERE recovery_epoch=$1 AND command_id=$2`, r.catalog.epoch, p.command).Scan(&binding, &shard)
	if errors.Is(err, pgx.ErrNoRows) {
		return PreparedAbsent, nil
	}
	if err != nil {
		return "", err
	}
	if len(binding) != len(p.binding) || [32]byte(binding) != p.binding || shard != p.shard {
		return "", ErrPreparedConflict
	}
	return PreparedCommitted, nil
}

func (r *Router) withParticipant(ctx context.Context, p Participant, phase string, fn func(*pgx.Conn) error) (err error) {
	if p.router != r || r.closed.Load() || r.shards[p.shard] == nil {
		return ErrRouteUnavailable
	}
	started := time.Now()
	completed := false
	defer func() {
		observed := err
		if observed == nil && !completed {
			observed = errors.New("prepared operation did not finish")
		}
		r.metrics.observePrepared(p.shard, phase, started, observed)
	}()
	target := r.shards[p.shard]
	release, err := r.acquire(ctx, target)
	if err != nil {
		return err
	}
	defer release()
	pooled, err := target.pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer pooled.Release()
	conn := pooled.Conn()
	// No locks here: the prepared transaction already pins its lineage. A
	// normal require_bucket would deadlock behind the freeze it must unblock.
	if _, err := conn.Exec(ctx, `SELECT runtime.require_prepared_identity($1,$2,$3)`, r.catalog.service, p.shard, r.catalog.epoch); err != nil {
		return routeError(err)
	}
	err = fn(conn)
	completed = true
	return err
}

func routeError(err error) error {
	var databaseError *pgconn.PgError
	if errors.As(err, &databaseError) && databaseError.Code == "55000" {
		return ErrRouteUnavailable
	}
	return err
}
