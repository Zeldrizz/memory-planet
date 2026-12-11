// Package shardstage copies fixed-schema rows between closed PostgreSQL primaries.
package shardstage

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
)

const maxBatchRows = 128
const maxBatchBytes = 512 << 10

// Table describes a service-owned projection. Identifiers come from checked-in
// table definitions; snapshots can supply values only.
type Table struct {
	Schema, Name     string
	Key, Columns     []string
	OverrideIdentity bool
}

func (t Table) Qualified() string {
	return pgx.Identifier{t.Schema, t.Name}.Sanitize()
}

func (t Table) statements() (insert, compare string) {
	names := strings.Join(t.Columns, ",")
	input := "jsonb_populate_recordset(NULL::" + t.Qualified() + ",$1::jsonb) AS source"
	overriding := ""
	if t.OverrideIdentity {
		overriding = " OVERRIDING SYSTEM VALUE"
	}
	insert = fmt.Sprintf("INSERT INTO %s (%s)%s SELECT %s FROM %s ON CONFLICT DO NOTHING",
		t.Qualified(), names, overriding, names, input)
	keys := make([]string, len(t.Key))
	for i, key := range t.Key {
		keys[i] = "target." + key + "=source." + key
	}
	actual, expected := make([]string, len(t.Columns)), make([]string, len(t.Columns))
	for i, name := range t.Columns {
		actual[i], expected[i] = "target."+name, "source."+name
	}
	compare = fmt.Sprintf("SELECT count(*) FROM %s JOIN %s AS target ON %s WHERE (%s) IS NOT DISTINCT FROM (%s)",
		input, t.Qualified(), strings.Join(keys, " AND "), strings.Join(actual, ","), strings.Join(expected, ","))
	return insert, compare
}

// Mismatch identifies a difference without including source values or SQL errors.
type Mismatch struct {
	primary, table, problem string
}

func (m *Mismatch) Error() string {
	return fmt.Sprintf("target %s %s %s rows", m.primary, m.problem, m.table)
}

type batch struct {
	rows     []json.RawMessage
	bytes    int
	expected uint64
}

type Writer struct {
	table           Table
	primaries       map[string]pgx.Tx
	batches         map[string]*batch
	insert, compare string
}

func NewWriter(table Table, primaries map[string]pgx.Tx) *Writer {
	return newWriter(table, primaries, false)
}

func newWriter(table Table, primaries map[string]pgx.Tx, readOnly bool) *Writer {
	insert, compare := table.statements()
	if readOnly {
		insert = ""
	}
	return &Writer{table: table, primaries: primaries, batches: make(map[string]*batch, len(primaries)), insert: insert, compare: compare}
}

func (w *Writer) Add(ctx context.Context, id string, row json.RawMessage) error {
	if _, ok := w.primaries[id]; !ok {
		return fmt.Errorf("unknown primary for %s staging row", w.table.Name)
	}
	piece := w.batches[id]
	if piece == nil {
		piece = &batch{}
		w.batches[id] = piece
	}
	piece.rows = append(piece.rows, row)
	piece.expected++
	piece.bytes += len(row)
	if len(piece.rows) >= maxBatchRows || piece.bytes >= maxBatchBytes {
		return w.flush(ctx, id, piece)
	}
	return nil
}

func (w *Writer) flush(ctx context.Context, id string, piece *batch) error {
	if piece == nil || len(piece.rows) == 0 {
		return nil
	}
	tx := w.primaries[id]
	if w.insert != "" {
		if _, err := tx.Exec(ctx, w.insert, piece.rows); err != nil {
			return fmt.Errorf("target %s rejected %s staging rows", id, w.table.Name)
		}
	}
	var count int
	if err := tx.QueryRow(ctx, w.compare, piece.rows).Scan(&count); err != nil {
		return fmt.Errorf("target %s cannot compare %s rows", id, w.table.Name)
	}
	if count != len(piece.rows) {
		return &Mismatch{primary: id, table: w.table.Name, problem: "changed historical"}
	}
	piece.rows = nil
	piece.bytes = 0
	return nil
}

// Finish checks for extra rows in each primary after verifying each batch.
// The caller owns the transactions and may commit only after every table passes.
func (w *Writer) Finish(ctx context.Context) (uint64, error) {
	var count uint64
	for id, tx := range w.primaries {
		piece := w.batches[id]
		var expected uint64
		if piece != nil {
			if err := w.flush(ctx, id, piece); err != nil {
				return 0, err
			}
			expected = piece.expected
		}
		var actual uint64
		if err := tx.QueryRow(ctx, "SELECT count(*) FROM "+w.table.Qualified()).Scan(&actual); err != nil {
			return 0, fmt.Errorf("target %s cannot count %s rows", id, w.table.Name)
		}
		if actual != expected {
			return 0, &Mismatch{primary: id, table: w.table.Name, problem: "has unmatched"}
		}
		count += actual
	}
	return count, nil
}
