CREATE TABLE runtime.legacy_stage_source (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    source_database_id uuid NOT NULL,
    source_set_id uuid NOT NULL,
    source_barrier_epoch bigint NOT NULL CHECK (source_barrier_epoch > 0)
);
