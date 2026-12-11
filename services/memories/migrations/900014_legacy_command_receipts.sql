-- These rows come only from the frozen source. They stop an already accepted
-- public key from entering the new command workflow a second time.
CREATE TABLE app.legacy_command_receipts (
    actor_id uuid NOT NULL REFERENCES app.subjects(id),
    route_scope text NOT NULL CHECK (length(route_scope) BETWEEN 1 AND 1024),
    key_hash bytea NOT NULL CHECK (octet_length(key_hash)=32),
    request_hash bytea NOT NULL CHECK (octet_length(request_hash)=32),
    target_id uuid,
    resource_id uuid NOT NULL,
    result_status integer NOT NULL CHECK (result_status IN (200,201,202,204)),
    operation_id uuid,
    privacy_owner_id uuid,
    replayable boolean NOT NULL,
    PRIMARY KEY (actor_id,route_scope,key_hash),
    CHECK (operation_id IS NOT NULL OR privacy_owner_id IS NULL),
    CHECK (NOT replayable OR (
        target_id IS NOT NULL AND (operation_id IS NULL OR privacy_owner_id IS NOT NULL)
    ))
);
CREATE INDEX legacy_command_receipt_operation
    ON app.legacy_command_receipts(actor_id,operation_id,privacy_owner_id)
    WHERE privacy_owner_id IS NOT NULL;
