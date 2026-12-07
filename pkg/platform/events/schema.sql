CREATE SCHEMA IF NOT EXISTS runtime;

CREATE TABLE IF NOT EXISTS runtime.outbox (
    event_id uuid PRIMARY KEY,
    producer text NOT NULL,
    recovery_epoch uuid NOT NULL,
    subject text NOT NULL,
    envelope bytea NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    available_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    lease_token uuid,
    lease_until timestamptz,
    attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    dispatched_at timestamptz,
    CHECK ((lease_token IS NULL) = (lease_until IS NULL))
);
CREATE INDEX IF NOT EXISTS outbox_pending
    ON runtime.outbox(available_at, created_at, event_id)
    WHERE dispatched_at IS NULL;

CREATE TABLE IF NOT EXISTS runtime.inbox (
    producer text NOT NULL,
    event_id uuid NOT NULL,
    envelope_sha256 bytea NOT NULL CHECK (octet_length(envelope_sha256) = 32),
    applied_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (producer, event_id)
);

CREATE TABLE IF NOT EXISTS runtime.quarantine (
    producer text NOT NULL,
    event_id uuid NOT NULL,
    envelope bytea NOT NULL,
    envelope_sha256 bytea NOT NULL CHECK (octet_length(envelope_sha256) = 32),
    reason_code text NOT NULL,
    attempts integer NOT NULL CHECK (attempts > 0),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    replay_requested_at timestamptz,
    resolved_at timestamptz,
    PRIMARY KEY (producer, event_id)
);

-- Malformed/unsupported wire messages cannot safely supply a producer/event ID.
-- Their immutable bytes are retained by a transport hash for operator diagnosis.
CREATE TABLE IF NOT EXISTS runtime.rejected_messages (
    message_sha256 bytea PRIMARY KEY CHECK (octet_length(message_sha256) = 32),
    subject text NOT NULL,
    body bytea NOT NULL,
    reason_code text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
