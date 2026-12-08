-- A caller resolves only its own operation route, without a catalogue-wide scan.
-- Distinct commands may refer to the same operation; its target must agree.
CREATE INDEX owner_commands_actor_operation ON app.owner_commands
    (actor_id, (outcome #>> '{result,operation_id}'), target_id, id)
    WHERE state='SUCCEEDED' AND outcome #>> '{result,operation_id}' IS NOT NULL;
