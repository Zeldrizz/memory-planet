//go:build integration

package postgres_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
	"memoryplanet/media/internal/postgres"
	"memoryplanet/platform/recovery"
)

// Owner-protocol coverage only: the storage-specific fence and physical DELETE
// are separate integration gates. This fixture supplies an operator receipt.
func assertAbandonedCopyCleanup(
	t *testing.T,
	ctx context.Context,
	conn *pgx.Conn,
	target recovery.RestoreTarget,
	storage wire.StorageTarget,
	first, replacement wire.Object,
) {
	t.Helper()
	inTx := func(fn func(pgx.Tx) error) error { return recovery.InRestoreTx(ctx, conn, target, fn) }
	var cut wire.WriteCut
	for range 2 {
		if err := inTx(func(tx pgx.Tx) error {
			next, err := postgres.CloseRestoreWrites(ctx, tx, storage)
			if err == nil {
				if cut.Valid() && next != cut {
					t.Fatal("write cut changed")
				}
				cut = next
			}
			return err
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := inTx(
		func(tx pgx.Tx) error { _, err := postgres.ClaimRestoreWrite(ctx, tx, storage, replacement); return err },
	); err == nil {
		t.Fatal("write accepted after permanent cut")
	}
	if err := inTx(
		func(tx pgx.Tx) error { _, err := postgres.RestoreAbandonedPage(ctx, tx, storage, ""); return err },
	); err == nil {
		t.Fatal("deletion before storage quiescence")
	}
	var restarted time.Time
	if err := conn.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&restarted); err != nil {
		t.Fatal(err)
	}
	q := wire.WriteQuiescence{
		Cut:                  cut,
		BackendID:            strings.Repeat("a", 64),
		RevokedWritersSHA256: strings.Repeat("b", 64),
		StoppedAt:            cut.ClosedAt,
		RestartedAt:          restarted.UTC(),
	}
	wrong := q
	wrong.Cut.ID = target.Epoch
	if err := inTx(
		func(tx pgx.Tx) error { return postgres.AcknowledgeRestoreQuiescence(ctx, tx, storage, wrong) },
	); err == nil {
		t.Fatal("wrong copy cut accepted")
	}
	for range 2 {
		if err := inTx(
			func(tx pgx.Tx) error { return postgres.AcknowledgeRestoreQuiescence(ctx, tx, storage, q) },
		); err != nil {
			t.Fatal("quiescence", err)
		}
	}
	var page wire.ObjectPage
	if err := inTx(func(tx pgx.Tx) error {
		var err error
		page, err = postgres.RestoreAbandonedPage(ctx, tx, storage, "")
		return err
	}); err != nil || len(page.Items) != 1 || page.Items[0] != first {
		t.Fatal("abandoned inventory", err)
	}
	if err := inTx(
		func(tx pgx.Tx) error { return postgres.CompleteRestoreAbandoned(ctx, tx, storage) },
	); err == nil {
		t.Fatal("unremoved attempt accepted")
	}
	if err := inTx(func(tx pgx.Tx) error {
		_, err := postgres.ClaimRestoreAbandoned(ctx, tx, storage, replacement)
		return err
	}); err == nil {
		t.Fatal("verified replacement selected for deletion")
	}
	var receipt wire.ObjectDeletion
	for range 2 {
		if err := inTx(func(tx pgx.Tx) error {
			next, err := postgres.ClaimRestoreAbandoned(ctx, tx, storage, first)
			if err == nil {
				if receipt.Token != "" && receipt != next {
					t.Fatal("deletion token changed")
				}
				receipt = next
			}
			return err
		}); err != nil {
			t.Fatal(err)
		}
	}
	bad := receipt
	bad.TargetKey = replacement.TargetKey
	if err := inTx(
		func(tx pgx.Tx) error { return postgres.AcknowledgeRestoreAbandoned(ctx, tx, storage, bad) },
	); err == nil {
		t.Fatal("replacement absence acknowledged")
	}
	var before, after int64
	if err := conn.QueryRow(ctx, `SELECT coalesce(sum(committed_bytes),0) FROM app.storage_accounts`).
		Scan(&before); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := inTx(
			func(tx pgx.Tx) error { return postgres.AcknowledgeRestoreAbandoned(ctx, tx, storage, receipt) },
		); err != nil {
			t.Fatal(err)
		}
		if err := inTx(
			func(tx pgx.Tx) error { return postgres.CompleteRestoreAbandoned(ctx, tx, storage) },
		); err != nil {
			t.Fatal(err)
		}
	}
	if err := conn.QueryRow(ctx, `SELECT coalesce(sum(committed_bytes),0) FROM app.storage_accounts`).
		Scan(&after); err != nil ||
		after != before {
		t.Fatal("abandoned bytes changed user quota", err)
	}
	if err := inTx(func(tx pgx.Tx) error {
		var err error
		page, err = postgres.RestoreAbandonedPage(ctx, tx, storage, "")
		return err
	}); err != nil || len(page.Items) != 0 {
		t.Fatal("cleaned attempt still pending", err)
	}
}
