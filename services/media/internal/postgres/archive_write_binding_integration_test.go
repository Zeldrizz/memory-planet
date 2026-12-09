//go:build integration

package postgres_test

import (
	"testing"

	"github.com/google/uuid"
	"memoryplanet/media/internal/archiveio"
	"memoryplanet/media/internal/postgres"
	"memoryplanet/platform/fault"
)

// Both tables use the same receipt invariants. Each altered receipt must leave
// the real external attempt IN_FLIGHT, so garbage collection stays fenced.
func assertArchiveWriteBinding(t *testing.T, store *postgres.Store, write archiveio.Write, table string, finish func(archiveio.Write) error) {
	t.Helper()
	for _, test := range []struct {
		name   string
		change func(*archiveio.Write)
	}{
		{"owner", func(w *archiveio.Write) { w.Workflow.OwnerID = uuid.NewString() }},
		{"workflow", func(w *archiveio.Write) { w.Workflow.ID = uuid.NewString() }},
		{"generation", func(w *archiveio.Write) { w.Workflow.Generation++ }},
		{"owner-generation", func(w *archiveio.Write) { w.Workflow.OwnerGeneration++ }},
		{"epoch", func(w *archiveio.Write) { w.Workflow.RecoveryEpoch = uuid.NewString() }},
		{"kind", func(w *archiveio.Write) {
			if w.Workflow.Kind == "IMPORT" {
				w.Workflow.Kind = "EXPORT"
			} else {
				w.Workflow.Kind = "IMPORT"
			}
		}},
		{"attempt", func(w *archiveio.Write) { w.ID = uuid.NewString() }},
		{"blob", func(w *archiveio.Write) { w.Output.ID = uuid.NewString() }},
		{"key", func(w *archiveio.Write) { w.Key += "/substituted" }},
		{"size", func(w *archiveio.Write) { w.Output.Bytes++ }},
		{"checksum", func(w *archiveio.Write) { w.Output.SHA256 = "cd" + w.Output.SHA256[2:] }},
	} {
		t.Run("write-receipt-"+test.name, func(t *testing.T) {
			altered := write
			test.change(&altered)
			if err := finish(altered); fault.Code(err) != "state_conflict" {
				t.Fatal("altered external completion accepted", err)
			}
			var state string
			// These are closed fixture table names, never request input.
			if err := store.Pool.QueryRow(t.Context(), "SELECT state FROM "+table+" WHERE id=$1", write.ID).Scan(&state); err != nil || state != "IN_FLIGHT" {
				t.Fatal("forged receipt removed the live write fence", state, err)
			}
		})
	}
	if _, err := store.Pool.Exec(t.Context(), "UPDATE "+table+" SET generation=generation+1 WHERE id=$1", write.ID); err == nil {
		t.Fatal("runtime could rebind the durable write receipt")
	}
}
