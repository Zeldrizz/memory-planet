package restorecli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"reflect"
	"time"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/privacy"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/privacysink"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/securetoken"
)

// PendingIntent is an owner's persisted, encrypted journal delivery. Plaintext
// is used only for binding checks and never crosses the executable's stdout.
type PendingIntent struct {
	ID, OwnerID, Action, PayloadDigest, EnvelopeHash string
	Targets                                          json.RawMessage
	Envelope                                         []byte
}

type PendingRead func(context.Context, pgx.Tx, recovery.RestoreTarget) (*PendingIntent, error)
type PendingAck func(context.Context, pgx.Tx, PendingIntent, wire.Receipt) error

type PendingResult struct {
	RestoreID         string `json:"restore_id"`
	Epoch             string `json:"epoch"`
	Owner             string `json:"owner"`
	Acknowledged      int64  `json:"acknowledged"`
	ReplayRequired    bool   `json:"replay_required"`
	ApplicationOpened bool   `json:"application_opened"`
}

func (p PendingIntent) validate(owner string, keys securetoken.Keyring) error {
	var envelope wire.Envelope
	if len(p.Envelope) > 2<<20 || json.Unmarshal(p.Envelope, &envelope) != nil ||
		envelope.SchemaVersion != 2 || envelope.Producer != owner || envelope.ID != p.ID ||
		envelope.Digest != p.PayloadDigest || wire.HexHash(p.Envelope) != p.EnvelopeHash {
		return errors.New("pending privacy envelope binding mismatch")
	}
	canonical, err := envelope.Encode()
	if err != nil || !bytes.Equal(canonical, p.Envelope) {
		return errors.New("pending privacy envelope is not canonical")
	}
	intent, err := privacysink.Decrypt(keys, envelope)
	if err != nil {
		return errors.New("pending privacy envelope cannot be verified")
	}
	if intent.OwnerID != p.OwnerID || intent.Action != p.Action {
		return errors.New("pending privacy owner or action mismatch")
	}
	if _, err = intent.Restriction(envelope.SchemaVersion); err != nil {
		return err
	}
	// PostgreSQL jsonb changes key order and spacing. Compare JSON values while
	// preserving integral precision, rather than comparing their encoding.
	decode := func(raw []byte) (any, error) {
		var value any
		d := json.NewDecoder(bytes.NewReader(raw))
		d.UseNumber()
		err := d.Decode(&value)
		if err == nil && !json.Valid(raw) {
			err = errors.New("invalid privacy targets")
		}
		return value, err
	}
	actual, err := decode(p.Targets)
	expected, e := decode(intent.Targets)
	if err != nil || e != nil || !reflect.DeepEqual(actual, expected) {
		return errors.New("pending privacy targets mismatch")
	}
	return nil
}

// DrainPending sends exactly the envelopes already committed by the original
// owner. It is not a new privacy command. The read callback must reject any
// later reconciliation step for this restore ID. No transaction spans network
// I/O. A crash after Append is safe: the same immutable bytes are sent again.
func DrainPending(
	ctx context.Context,
	path, owner string,
	read PendingRead,
	ack PendingAck,
) (out PendingResult, err error) {
	stage := "configuration"
	defer func() {
		if err != nil {
			err = &Failure{Stage: stage, Err: err}
		}
	}()
	cfg, err := load(path, owner)
	if err != nil {
		return out, err
	}
	if read == nil || ack == nil || cfg.ProducerTLS == nil {
		return out, errors.New("pending privacy delivery requires owner callbacks and producer TLS")
	}
	keys, ok := cfg.Keys[owner]
	if !ok {
		return out, errors.New("pending privacy producer keyring missing")
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Minute)
	defer cancel()
	tls, err := identitytls.Client(*cfg.ProducerTLS, "privacy-journal")
	if err != nil {
		return out, err
	}
	transport := &http.Transport{TLSClientConfig: tls, ResponseHeaderTimeout: 10 * time.Second}
	defer transport.CloseIdleConnections()
	client := privacysink.Client{Endpoint: cfg.JournalURL, HTTP: &http.Client{
		Transport:     transport,
		CheckRedirect: func(*http.Request, []*http.Request) error { return errors.New("journal redirect denied") },
	}}
	stage = "database_connection"
	conn, err := pgx.Connect(ctx, cfg.DSN)
	if err != nil {
		return out, errors.New("restore database unavailable")
	}
	defer conn.Close(context.Background())
	if _, err = conn.Exec(ctx, "SET ROLE "+pgx.Identifier{"mp_" + owner + "_owner"}.Sanitize()); err != nil {
		return out, err
	}
	stage = "restore_fence"
	if err = recovery.PrepareRestore(ctx, conn, cfg.Target); err != nil {
		return out, err
	}
	out = PendingResult{RestoreID: cfg.Target.ID, Epoch: cfg.Target.Epoch, Owner: owner, ReplayRequired: true}
	for {
		var pending *PendingIntent
		stage = "pending_privacy_inventory"
		err = recovery.InRestoreTx(ctx, conn, cfg.Target, func(tx pgx.Tx) error {
			var e error
			pending, e = read(ctx, tx, cfg.Target)
			if e != nil || pending == nil {
				return e
			}
			if e = pending.validate(owner, keys); e != nil {
				return e
			}
			_, e = tx.Exec(ctx, `UPDATE runtime.recovery_barrier SET replay_verified_at=NULL WHERE singleton`)
			return e
		})
		if err != nil {
			return out, err
		}
		if pending == nil {
			return out, nil
		}
		stage = "pending_privacy_append"
		var receipt wire.Receipt
		receipt, err = client.Append(ctx, pending.Envelope)
		if err != nil {
			return out, err
		}
		stage = "pending_privacy_acknowledgment"
		err = recovery.InRestoreTx(
			ctx,
			conn,
			cfg.Target,
			func(tx pgx.Tx) error { return ack(ctx, tx, *pending, receipt) },
		)
		if err != nil {
			return out, err
		}
		out.Acknowledged++
	}
}
