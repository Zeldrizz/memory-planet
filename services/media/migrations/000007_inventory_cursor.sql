CREATE TABLE app.inventory_cursors (
    kind text PRIMARY KEY CHECK(kind IN ('OBJECTS','MULTIPARTS')),
    cursor text NOT NULL DEFAULT '',
    recovery_epoch uuid NOT NULL,
    lease_token uuid,
    lease_until timestamptz,
    available_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CHECK((lease_token IS NULL)=(lease_until IS NULL))
);
