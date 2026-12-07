-- A completed byte copy is not authorization to run old transfer generations.
ALTER TABLE app.restore_storage ADD COLUMN transfers_reconciled_at timestamptz;
