CREATE TABLE app.runtime_control (
    singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
    recovery_epoch uuid,
    restore_required boolean NOT NULL DEFAULT false,
    updated_at timestamptz NOT NULL DEFAULT now()
);
INSERT INTO app.runtime_control(singleton) VALUES(true);
